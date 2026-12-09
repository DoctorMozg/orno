//! `Bash` tool — run a shell command. Requires both
//! `allow_mutations` and `allow_network`.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command;
use tracing::subscriber::{NoSubscriber, with_default};
use tracing::{debug, instrument, warn};

use super::path_guard::jail_path;
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{RecoverableKind, SandboxError, ToolError};
use crate::events::{Redactor, ToolDenialCode, truncate_excerpt};
use crate::middleware::command::{self, CapturedOutput, CommandIdentity, Termination};
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::sandbox::Bwrap;
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, StreamCapture, StreamTees,
};
use crate::util::spill::{
    Fit, Parts, SpilledStream, StreamTee, create_private, create_unique, head_tail, head_tail_of,
    safe_component,
};

/// Default `timeout_secs` when the caller omits the field.
const DEFAULT_TIMEOUT_SECS: u64 = 60;

/// Lower bound on `timeout_secs`. Anything below would round to zero in
/// practice and let a runaway command never get cancelled.
const MIN_TIMEOUT_SECS: u64 = 1;

/// Upper bound on `timeout_secs`. Ten minutes is the longest the loop
/// will wait for a single shell invocation; longer running work belongs
/// in a dedicated shell calls where the universal node-level
/// `timeout:` attribute applies.
const MAX_TIMEOUT_SECS: u64 = 600;

/// Per-stream cap on captured Bash output. Mirrors the agent loop's
/// default `max_tool_output_bytes` so a runaway shell command cannot
/// drag the next LLM request past the provider's prompt-size ceiling.
/// The agent loop applies its own (potentially smaller) cap when the
/// pipeline configures `max_tool_output_bytes`; this constant only
/// bounds the bytes the handler holds in memory.
const MAX_OUTPUT_BYTES_PER_STREAM: usize = 256 * 1024;

/// Bytes kept from the end of each stream beside the prefix, so the model sees
/// how a command finished (a stack trace, a summary line) however much it printed.
const TAIL_BYTES_PER_STREAM: usize = 32 * 1024;

/// Bytes of one stream saved to its file. Past it the pipe is still drained,
/// the file ends with a truncation line, and the model is told.
const STREAM_FILE_CAP_BYTES: u64 = 64 * 1024 * 1024;

/// Share of the model cap stderr is guaranteed when both streams are long,
/// so a build log on stdout cannot crowd out the error.
const STDERR_SHARE_PCT: usize = 40;

/// Room kept free in a timeout message for the loop's `error: ` prefix.
const TIMEOUT_PREFIX_RESERVE: usize = 64;

/// Allowlist of environment variables the spawned shell inherits.
/// Everything outside this list is dropped via `Command::env_clear`
/// so the agent cannot leak provider API keys or other host secrets
/// into a child process. Each entry is a name the host process may
/// or may not have set; missing entries are silently skipped.
const SAFE_ENV_VARS: &[&str] = &["PATH", "HOME", "USER", "TMPDIR", "LANG", "LC_ALL", "TERM"];

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct BashArgs {
    #[schemars(description = "Shell command to execute.")]
    command: String,
    #[schemars(description = "Max seconds to wait. Must be between 1 and 600. Defaults to 60.")]
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[schemars(
        description = "Working directory override. A relative path resolves against the first root; an absolute path must be inside a root."
    )]
    #[serde(default)]
    cwd: Option<String>,
}

/// The `Bash` builtin. Calls run in the agent's `sandbox` when its policy
/// sets one, which needs the `bwrap` this handler was built with.
#[derive(Debug, Default, Clone)]
pub struct BashHandler {
    bwrap: Option<Arc<Bwrap>>,
}

impl BashHandler {
    /// A handler whose sandboxed calls run through `bwrap`.
    #[must_use]
    pub fn with_sandbox(bwrap: Option<Arc<Bwrap>>) -> Self {
        Self { bwrap }
    }

    /// The command for one call: `/bin/sh -c`, wrapped in bubblewrap when the
    /// agent's policy sets a sandbox. A sandbox without `bwrap` is denied
    /// rather than run unconfined.
    fn command(
        &self,
        inv: &ToolInvocation<'_>,
        script: &str,
        workdir: Option<&Path>,
    ) -> Result<Command, ToolError> {
        let Some(spec) = inv.sandbox else {
            let mut cmd = Command::new("/bin/sh");
            cmd.arg("-c").arg(script);
            if let Some(dir) = workdir {
                cmd.current_dir(dir);
            }
            return Ok(cmd);
        };
        let denied = |e: SandboxError| ToolError::Denied {
            code: ToolDenialCode::SandboxUnavailable,
            reason: format!("sandboxed Bash cannot start: {e}"),
        };
        let bwrap = self
            .bwrap
            .as_ref()
            .ok_or_else(|| denied(SandboxError::NotPrepared))?;
        // A sandbox must start somewhere it mounts: the agent's first root
        // is the one place its policy already points at.
        let start = match workdir.or_else(|| inv.roots.first().map(PathBuf::as_path)) {
            Some(dir) => dir.to_path_buf(),
            None => std::env::current_dir().map_err(|e| ToolError::from_io("Bash", "cwd", e))?,
        };
        // The wrapper logs its resolved cwd. Keep that trace out of Bash
        // diagnostics, including legacy calls that can use a credential as cwd.
        with_default(NoSubscriber::default(), || {
            bwrap.wrap(
                spec,
                &start,
                "/bin/sh",
                &["-c".to_string(), script.to_string()],
            )
        })
        .map_err(denied)
    }
}

#[async_trait]
impl ToolHandler for BashHandler {
    fn name(&self) -> &str {
        "Bash"
    }
    fn description(&self) -> &str {
        "Run a shell command with /bin/sh -c. The result starts with `exit_code` and holds stdout and stderr. \
         Output over the size limit keeps its start and its end, and when the full streams were \
         saved their file paths follow: page a file with Read offset/limit or search it with Grep. \
         A command is killed after `timeout_secs` (1 to 600, default 60). It runs with a minimal \
         environment: only PATH, HOME, USER, TMPDIR, LANG, LC_ALL and TERM are passed, so API keys \
         and other host secrets are not visible. Prefer Read, Grep and Edit over cat, grep and sed."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(BashArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        // Stream files only serve a model that sees the capped rendering.
        let inv = ToolInvocation {
            spill_dir: None,
            ..inv
        };
        self.invoke_captured(inv, args, Evidence::default())
            .await?
            .render_fallback()
    }

    async fn invoke_bounded(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<String, ToolError> {
        let projection = inv
            .middleware
            .is_some_and(|policy| policy.command_filter.is_some());
        let capture = self
            .invoke_captured(
                inv,
                args,
                Evidence {
                    projection,
                    tail: true,
                },
            )
            .await?;
        let rendered = capture.render_for_model(model_cap);
        capture.discard_unmentioned_files(&rendered).await;
        rendered
    }
}

/// What a call keeps of its streams beyond the prefix.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Evidence {
    /// Identify the command so a known one gets a diagnostic projection.
    pub projection: bool,
    /// Keep the end of each stream, for the model-facing excerpt.
    pub tail: bool,
}

impl BashHandler {
    /// Capture both streams before any model-facing formatting. Runtime
    /// policy may inspect or suppress incomplete streams at this boundary.
    #[instrument(skip(self, inv, args), fields(tool.name = "Bash", tool.call_id = %inv.call_id))]
    pub(crate) async fn invoke_captured(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        evidence: Evidence,
    ) -> Result<BashCapture, ToolError> {
        #[cfg(not(unix))]
        {
            let _ = (inv, args, evidence);
            return Err(ToolError::NotImplemented {
                name: "Bash".to_string(),
                feature: "requires Unix /bin/sh — not available on Windows".to_string(),
            });
        }
        let BashArgs {
            command,
            timeout_secs,
            cwd,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Bash".to_string(),
            message: e.to_string(),
        })?;

        if let Some(secs) = timeout_secs
            && !(MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&secs)
        {
            return Err(ToolError::invalid_input(
                "Bash",
                format!(
                    "timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}, got {secs}",
                ),
            ));
        }
        let timeout_secs = timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS);

        check_bash_identity(&inv, &command)?;
        if let Some(cwd) = &cwd {
            check_bash_identity(&inv, cwd)?;
        }
        let workdir = bash_workdir(&inv, cwd.as_deref()).await?;
        if let Some(path) = &workdir {
            check_bash_identity(&inv, &path.to_string_lossy())?;
        }
        let mut cmd = self.command(&inv, &command, workdir.as_deref())?;
        scrub_env(&mut cmd);

        debug!(
            timeout_secs,
            sandboxed = inv.sandbox.is_some(),
            "invoking shell command",
        );

        let identity = evidence
            .projection
            .then(|| CommandIdentity::identify(&command))
            .flatten();
        let spec = CaptureSpec {
            timeout_secs,
            identity,
            require_natural_eof: inv.pii_policy().is_some(),
            keep_tail: evidence.tail,
            tees: StreamTees::default(),
        };
        let mut captured = capture_with_files(&mut cmd, &inv, spec).await?;
        captured.protect_streams(&inv)?;
        captured.trace_completion();
        Ok(captured)
    }
}

/// Drop every host environment variable, then re-export only the entries on
/// the safe allowlist. Without this the spawned shell would inherit provider
/// API keys (`OPENAI_API_KEY`, etc.) and any other secrets the orno process
/// was launched with — a prompt-injected command could exfiltrate them with a
/// single `env` or `curl`.
fn scrub_env(cmd: &mut Command) {
    cmd.env_clear();
    for name in SAFE_ENV_VARS {
        if let Ok(val) = std::env::var(name) {
            cmd.env(name, val);
        }
    }
}

/// [`capture_command`] with stream files when the node can spill; the files
/// of a command that never ran are removed.
async fn capture_with_files(
    cmd: &mut Command,
    inv: &ToolInvocation<'_>,
    mut spec: CaptureSpec,
) -> Result<BashCapture, ToolError> {
    spec.tees = open_stream_tees(inv).await;
    let paths: Vec<PathBuf> = [&spec.tees.stdout, &spec.tees.stderr]
        .into_iter()
        .flatten()
        .map(|tee| tee.path().to_path_buf())
        .collect();
    let captured = capture_command(cmd, spec).await;
    if captured.is_err() {
        remove_files(&paths).await;
    }
    captured
}

fn check_bash_identity(inv: &ToolInvocation<'_>, value: &str) -> Result<(), ToolError> {
    if inv.pii_policy().is_some() {
        inv.check_effect_identity(value)?;
    }
    Ok(())
}

async fn bash_workdir(
    inv: &ToolInvocation<'_>,
    cwd: Option<&str>,
) -> Result<Option<PathBuf>, ToolError> {
    // A worktree-bound call starts in the first root by default. Explicit
    // overrides must stay within that root, which serves as the path jail.
    let root = inv.roots.first();
    let Some(dir) = cwd else {
        if inv.pii_policy().is_some() {
            // Check the same resolved directory the child will receive.
            let resolved = match root {
                Some(root) => tokio::fs::canonicalize(root).await,
                None => std::env::current_dir(),
            };
            return resolved
                .map(Some)
                .map_err(|e| ToolError::from_io("Bash", "cwd", e));
        }
        return Ok(root.cloned());
    };
    let root = root.ok_or_else(|| ToolError::Denied {
        code: ToolDenialCode::NoRoots,
        reason: "Bash `cwd` requires a non-empty `roots` list; \
                 no jail boundary is configured for this agent"
            .to_string(),
    })?;
    let resolved = jail_path(std::slice::from_ref(root), dir).await?;
    // Checked before spawn so a typo is a fixable error, not a spawn failure.
    match tokio::fs::metadata(&resolved).await {
        Ok(meta) if meta.is_dir() => Ok(Some(resolved)),
        Ok(_) => Err(ToolError::Recoverable {
            name: "Bash".to_string(),
            kind: RecoverableKind::NotFound,
            message: format!("cwd {} is not a directory", resolved.display()),
        }),
        Err(e) => Err(ToolError::from_io("Bash", &format!("cwd {dir}"), e)),
    }
}

pub(crate) struct BashCapture {
    pub(crate) finished: Finished<StreamCapture>,
    pub(crate) identity: Option<CommandIdentity>,
    timeout_secs: u64,
    stdout_omitted: bool,
    stderr_omitted: bool,
}

/// How one command run is captured.
struct CaptureSpec {
    timeout_secs: u64,
    identity: Option<CommandIdentity>,
    require_natural_eof: bool,
    keep_tail: bool,
    tees: StreamTees,
}

impl CaptureSpec {
    #[cfg(test)]
    fn new(
        timeout_secs: u64,
        identity: Option<CommandIdentity>,
        require_natural_eof: bool,
    ) -> Self {
        Self {
            timeout_secs,
            identity,
            require_natural_eof,
            keep_tail: false,
            tees: StreamTees::default(),
        }
    }
}

/// Files that receive a redacted copy of each stream, when the node can spill.
/// A privacy policy must see each stream whole before anything is written, so
/// it gets no files; neither does a call whose files cannot be created.
async fn open_stream_tees(inv: &ToolInvocation<'_>) -> StreamTees {
    let Some(dir) = inv.spill_dir else {
        return StreamTees::default();
    };
    if inv.pii_policy().is_some() {
        debug!("stream files are off under a privacy policy");
        return StreamTees::default();
    }
    let stem = safe_component(inv.call_id);
    let (stdout, stdout_path, stem) = match create_unique(dir, &stem, "stdout").await {
        Ok(created) => created,
        Err(e) => {
            warn!(error = %e, "cannot create the stdout file; output is kept in memory only");
            return StreamTees::default();
        },
    };
    let (stderr, stderr_path) = match create_private(dir, &format!("{stem}.stderr")).await {
        Ok(created) => created,
        Err(e) => {
            warn!(error = %e, "cannot create the stderr file; output is kept in memory only");
            remove_files(&[stdout_path]).await;
            return StreamTees::default();
        },
    };
    StreamTees {
        stdout: Some(StreamTee::new(
            stdout,
            stdout_path,
            STREAM_FILE_CAP_BYTES,
            inv.redactor,
        )),
        stderr: Some(StreamTee::new(
            stderr,
            stderr_path,
            STREAM_FILE_CAP_BYTES,
            inv.redactor,
        )),
    }
}

async fn remove_files(paths: &[PathBuf]) {
    for path in paths {
        if let Err(e) = tokio::fs::remove_file(path).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            debug!(file.path = %path.display(), error = %e, "could not remove an unused stream file");
        }
    }
}

async fn capture_command(cmd: &mut Command, spec: CaptureSpec) -> Result<BashCapture, ToolError> {
    let CaptureSpec {
        timeout_secs,
        identity,
        require_natural_eof,
        keep_tail,
        tees,
    } = spec;
    let run = async {
        let tail_cap = if identity.is_some() || keep_tail {
            TAIL_BYTES_PER_STREAM
        } else {
            0
        };
        let stderr_line_classifier = (identity == Some(CommandIdentity::CargoTest))
            .then_some(command::is_compile_progress as fn(&str) -> bool);
        ChildGuard::spawn(cmd, None)?
            .run_with_tees(
                MAX_OUTPUT_BYTES_PER_STREAM,
                Some(Duration::from_secs(timeout_secs)),
                CaptureOptions {
                    tail_cap,
                    stderr_line_classifier,
                    require_natural_eof,
                },
                tees,
            )
            .await
    };
    let finished = run.await.map_err(|e| ToolError::Invocation {
        name: "Bash".to_string(),
        source: Box::new(e),
    })?;
    Ok(BashCapture {
        finished,
        identity,
        timeout_secs,
        stdout_omitted: false,
        stderr_omitted: false,
    })
}

impl BashCapture {
    fn protect_streams(&mut self, inv: &ToolInvocation<'_>) -> Result<(), ToolError> {
        let (stdout, stderr) = match &mut self.finished {
            Finished::Exited(done) => (&mut done.stdout, &mut done.stderr),
            Finished::TimedOut { stdout, stderr } => (stdout, stderr),
        };
        self.stdout_omitted = protect_stream(stdout, inv)?;
        self.stderr_omitted = protect_stream(stderr, inv)?;
        Ok(())
    }

    fn trace_completion(&self) {
        if let Finished::Exited(done) = &self.finished {
            let (exit_code, signal) = format_status(done.status);
            debug!(
                exit_code = exit_code.as_str(),
                signal_suffix = signal.as_str(),
                stdout_complete = done.stdout.is_complete(),
                stderr_complete = done.stderr.is_complete(),
                "shell command finished",
            );
        }
    }

    fn render_for_model(&self, model_cap: usize) -> Result<String, ToolError> {
        if matches!(self.finished, Finished::TimedOut { .. }) {
            return Err(self.timeout_error(Some(model_cap)));
        }
        let bounded_fallback = match self.projection(usize::MAX) {
            Some(projected) if projected.len() <= model_cap => return Ok(projected),
            Some(_) => None,
            None => {
                let fallback = self.render_fallback()?;
                if self.stdout_omitted || self.stderr_omitted {
                    return Ok(fallback);
                }
                if self.identity.is_none() {
                    if fallback.len() <= model_cap && !self.has_unshown_saved_output() {
                        return Ok(fallback);
                    }
                    return Ok(self.render_excerpted(&self.status_line(), model_cap));
                }
                if fallback.len() <= model_cap {
                    return Ok(fallback);
                }
                Some(truncate_excerpt(&fallback, model_cap))
            },
        };
        let Finished::Exited(done) = &self.finished else {
            return self.render_fallback();
        };
        let (exit_code, signal) = format_status(done.status);
        let status = format!("exit_code: {exit_code}{signal}");
        if let Some(prefix) = bounded_fallback
            && prefix.ends_with('…')
            && prefix.lines().any(|line| line == status)
        {
            return Ok(prefix);
        }
        let summary = format!("{status}\n[evidence omitted: insufficient output cap]");
        if summary.len() > model_cap {
            // Keep the diagnostic intact without exceeding the model cap.
            return Err(ToolError::Invocation {
                name: "Bash".to_owned(),
                source: Box::new(std::io::Error::other(summary)),
            });
        }
        Ok(summary)
    }

    fn streams(&self) -> (&StreamCapture, &StreamCapture) {
        match &self.finished {
            Finished::Exited(done) => (&done.stdout, &done.stderr),
            Finished::TimedOut { stdout, stderr } => (stdout, stderr),
        }
    }

    /// Whether a stream saved to a file is longer than what memory kept, so the
    /// plain rendering would hide output the model can only reach through the file.
    fn has_unshown_saved_output(&self) -> bool {
        let (stdout, stderr) = self.streams();
        [stdout, stderr]
            .into_iter()
            .any(|stream| stream.spilled.is_some() && !stream.gap().is_empty())
    }

    fn status_line(&self) -> String {
        match &self.finished {
            Finished::Exited(done) => {
                let (exit_code, signal) = format_status(done.status);
                format!("exit_code: {exit_code}{signal}")
            },
            Finished::TimedOut { .. } => format!("command timed out after {}s", self.timeout_secs),
        }
    }

    /// `header`, then stderr, then stdout, each cut to its head and tail, then
    /// the saved files. Stderr is guaranteed a share of `cap` so a long stdout
    /// cannot push the error out.
    fn render_excerpted(&self, header: &str, cap: usize) -> String {
        let (stdout, stderr) = self.streams();
        let stdout = StreamView::new(stdout, self.stdout_omitted, "stdout");
        let stderr = StreamView::new(stderr, self.stderr_omitted, "stderr");
        let files: String = [stdout.saved_line("stdout"), stderr.saved_line("stderr")]
            .into_iter()
            .flatten()
            .collect();

        let frame = header.len() + "\nstderr:\n\nstdout:\n\n".len() + files.len();
        let room = cap.saturating_sub(frame);
        let guaranteed = room * STDERR_SHARE_PCT / 100;
        let (stderr_budget, stdout_budget) = if stderr.total() <= guaranteed {
            (stderr.total(), room - stderr.total())
        } else if stdout.total() <= room - guaranteed {
            (room - stdout.total(), stdout.total())
        } else {
            (guaranteed, room - guaranteed)
        };
        // The end of stderr holds the error; stdout is read from both ends.
        let stderr_text = stderr.excerpt(stderr_budget, 30);
        let stdout_text = stdout.excerpt(stdout_budget, 50);
        format!(
            "{header}\nstderr:\n{}\nstdout:\n{}\n{files}",
            stderr_text.trim_end_matches('\n'),
            stdout_text.trim_end_matches('\n'),
        )
    }

    /// A timeout is recoverable: the model learns what the command printed
    /// before it was killed. With a `cap` the streams are excerpted to fit it.
    fn timeout_error(&self, cap: Option<usize>) -> ToolError {
        let timeout_secs = self.timeout_secs;
        warn!(timeout_secs, "shell command timed out");
        let (stdout, stderr) = self.streams();
        let plain = format!(
            "command timed out after {timeout_secs}s\nstdout:\n{}\nstderr:\n{}",
            render_stream(stdout, self.stdout_omitted, "stdout"),
            render_stream(stderr, self.stderr_omitted, "stderr"),
        );
        let room = cap.map(|cap| cap.saturating_sub(TIMEOUT_PREFIX_RESERVE));
        let message = match room {
            Some(room) if plain.len() > room || self.has_unshown_saved_output() => {
                self.render_excerpted(&self.status_line(), room)
            },
            _ => plain,
        };
        ToolError::Recoverable {
            name: "Bash".to_string(),
            kind: RecoverableKind::Timeout,
            message,
        }
    }

    /// Delete the stream files the rendered result does not point to, so a
    /// run of small commands leaves nothing behind.
    async fn discard_unmentioned_files(&self, rendered: &Result<String, ToolError>) {
        let text = match rendered {
            Ok(text) => text.as_str(),
            Err(ToolError::Recoverable { message, .. }) => message.as_str(),
            Err(_) => "",
        };
        let (stdout, stderr) = self.streams();
        let unused: Vec<PathBuf> = [stdout, stderr]
            .into_iter()
            .filter_map(|stream| stream.spilled.as_ref())
            .filter(|spilled| !text.contains(&spilled.path.display().to_string()))
            .map(|spilled| spilled.path.clone())
            .collect();
        remove_files(&unused).await;
    }

    #[cfg(test)]
    pub(crate) fn render(&self, model_projection_cap: Option<usize>) -> Result<String, ToolError> {
        match model_projection_cap.and_then(|cap| self.projection(cap)) {
            Some(projected) => Ok(projected),
            None => self.render_fallback(),
        }
    }

    pub(crate) fn projection(&self, model_cap: usize) -> Option<String> {
        if self.stdout_omitted || self.stderr_omitted {
            return None;
        }
        let identity = self.identity?;
        let Finished::Exited(done) = &self.finished else {
            return None;
        };
        let termination = done
            .status
            .code()
            .map(Termination::Exit)
            .or_else(|| signal_from_status(done.status).map(Termination::Signal))
            .unwrap_or(Termination::Unknown);
        command::project_with_stderr_progress(
            identity,
            &captured_output(&done.stdout),
            command::ProjectionStderr {
                capture: &captured_output(&done.stderr),
                progress_end: done.stderr.verified_line_prefix_end,
            },
            termination,
            model_cap,
        )
    }

    pub(crate) fn render_fallback(&self) -> Result<String, ToolError> {
        let Collected {
            status,
            stdout,
            stderr,
            ..
        } = match &self.finished {
            Finished::Exited(collected) => collected,
            Finished::TimedOut { .. } => return Err(self.timeout_error(None)),
        };
        let stdout_truncated = !stdout.gap().is_empty();
        let stderr_truncated = !stderr.gap().is_empty();
        let stdout = render_stream(stdout, self.stdout_omitted, "stdout");
        let stderr = render_stream(stderr, self.stderr_omitted, "stderr");

        let (exit_code_label, signal_suffix) = format_status(*status);

        let mut out = String::new();
        if stdout_truncated && !self.stdout_omitted {
            let _ = writeln!(
                out,
                "[stdout truncated at {MAX_OUTPUT_BYTES_PER_STREAM} bytes]",
            );
        }
        if stderr_truncated && !self.stderr_omitted {
            let _ = writeln!(
                out,
                "[stderr truncated at {MAX_OUTPUT_BYTES_PER_STREAM} bytes]",
            );
        }
        let _ = write!(
            out,
            "exit_code: {exit_code_label}{signal_suffix}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        );
        Ok(out)
    }
}

/// The stream as one text: whole when memory holds all of it, otherwise its prefix.
fn render_stream<'a>(stream: &'a StreamCapture, omitted: bool, name: &str) -> Cow<'a, str> {
    if omitted {
        Cow::Owned(omitted_placeholder(stream, name))
    } else if stream.gap().is_empty() && !stream.tail.is_empty() {
        let bytes = [stream.prefix.bytes.as_slice(), &stream.tail].concat();
        Cow::Owned(String::from_utf8_lossy(&bytes).into_owned())
    } else {
        String::from_utf8_lossy(&stream.prefix.bytes)
    }
}

fn omitted_placeholder(stream: &StreamCapture, name: &str) -> String {
    format!(
        "[{name} omitted: incomplete stream ({} bytes observed)]",
        stream.prefix.total
    )
}

/// One stream as the excerpt renderer sees it: either whole in `head`, or a
/// prefix and a suffix with `hidden` bytes between them.
struct StreamView<'a> {
    head: Cow<'a, str>,
    tail: Cow<'a, str>,
    hidden: usize,
    spilled: Option<&'a SpilledStream>,
    observed: usize,
}

impl<'a> StreamView<'a> {
    fn new(stream: &'a StreamCapture, omitted: bool, name: &str) -> Self {
        if omitted {
            return Self {
                head: Cow::Owned(omitted_placeholder(stream, name)),
                tail: Cow::Borrowed(""),
                hidden: 0,
                spilled: None,
                observed: stream.prefix.total,
            };
        }
        let (head, tail) = if stream.gap().is_empty() {
            // Nothing is missing, so the end of the stream is inside `head`.
            (render_stream(stream, false, name), Cow::Borrowed(""))
        } else {
            (
                String::from_utf8_lossy(&stream.prefix.bytes),
                String::from_utf8_lossy(&stream.tail),
            )
        };
        Self {
            head,
            tail,
            hidden: stream.gap().len(),
            spilled: stream.spilled.as_ref(),
            observed: stream.prefix.total,
        }
    }

    /// The stream cut to `budget`, keeping `head_pct` percent of it from the start.
    fn excerpt(&self, budget: usize, head_pct: usize) -> String {
        let fit = Fit {
            budget,
            head_pct,
            counted: true,
        };
        if self.hidden == 0 && self.tail.is_empty() {
            head_tail_of(&self.head, fit)
        } else {
            let parts = Parts {
                head: &self.head,
                tail: &self.tail,
                hidden: self.hidden,
            };
            head_tail(parts, fit)
        }
    }

    fn total(&self) -> usize {
        self.head.len() + self.hidden + self.tail.len()
    }

    /// Where the full stream was saved, for the model to open.
    fn saved_line(&self, name: &str) -> Option<String> {
        let spilled = self.spilled?;
        let mut line = format!(
            "{name} saved in full at {} ({} bytes",
            spilled.path.display(),
            self.observed,
        );
        if spilled.dropped > 0 {
            let _ = write!(line, "; the file stops after {} bytes", spilled.saved);
        }
        line.push_str(")\n");
        Some(line)
    }
}

fn protect_stream(stream: &mut StreamCapture, inv: &ToolInvocation<'_>) -> Result<bool, ToolError> {
    let pii = inv.middleware.filter(|policy| policy.pii.is_some());
    if !stream.is_complete() {
        if pii.is_some() {
            stream.prefix.bytes.clear();
            stream.tail.clear();
            stream.verified_line_prefix_end = None;
            return Ok(true);
        }
        if let Some(redactor) = inv.redactor.filter(|redactor| !redactor.is_noop()) {
            redact_partial_stream(stream, redactor);
        }
        return Ok(false);
    }

    let redactor = inv.redactor.filter(|redactor| !redactor.is_noop());
    if pii.is_none() && redactor.is_none() {
        return Ok(false);
    }
    let bytes = if stream.tail.is_empty() {
        Cow::Borrowed(stream.prefix.bytes.as_slice())
    } else {
        Cow::Owned([stream.prefix.bytes.as_slice(), &stream.tail].concat())
    };
    let decoded = String::from_utf8_lossy(&bytes);
    let mut text = decoded.to_string();
    if let Some(policy) = pii {
        let decision = privacy::apply(
            Payload::Text(&mut text),
            Boundary::Content,
            policy,
            redactor,
        );
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }
    } else if let Some(redactor) = redactor {
        text = redactor.redact(&text).into_owned();
    }
    if text != decoded {
        stream.prefix.bytes = text.into_bytes();
        stream.prefix.total = stream.prefix.bytes.len();
        stream.tail.clear();
        stream.verified_line_prefix_end = None;
    }
    Ok(false)
}

fn redact_partial_stream(stream: &mut StreamCapture, redactor: &Redactor) {
    let gap = stream.gap().len();
    let mut rewritten = false;
    for bytes in [&mut stream.prefix.bytes, &mut stream.tail] {
        if let Cow::Owned(text) = redactor.redact(&String::from_utf8_lossy(bytes)) {
            *bytes = text.into_bytes();
            rewritten = true;
        }
    }
    if rewritten {
        stream.prefix.total = stream.prefix.bytes.len() + gap + stream.tail.len();
        // The reader's proof refers to byte offsets in the original stream.
        stream.verified_line_prefix_end = None;
    }
}

fn captured_output(stream: &StreamCapture) -> CapturedOutput<'_> {
    CapturedOutput {
        head: &stream.prefix.bytes,
        tail: &stream.tail,
        omitted: stream.gap(),
        observed_bytes: stream.prefix.total,
        reached_eof: stream.reached_eof,
    }
}

/// Render a child process exit status into the two header pieces used
/// by the model-facing tool output. `exit_code_label` is the numeric
/// exit code on a normal exit, or the literal `"signal"` when the
/// child was killed (in which case `signal_suffix` carries
/// ` (signal: N)`). Keeping signal information visible to the model
/// matches the wire-format `NodePayloadFailure { signal }` addition
/// in `schema_version: 2` so the agent reasons over the same data.
fn format_status(status: std::process::ExitStatus) -> (String, String) {
    if let Some(code) = status.code() {
        (code.to_string(), String::new())
    } else if let Some(sig) = signal_from_status(status) {
        ("signal".to_string(), format!(" (signal: {sig})"))
    } else {
        ("unknown".to_string(), String::new())
    }
}

#[cfg(unix)]
fn signal_from_status(status: std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal()
}

#[cfg(not(unix))]
fn signal_from_status(_status: std::process::ExitStatus) -> Option<i32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;
    use tempfile::TempDir;

    #[tokio::test]
    async fn runs_simple_command_and_captures_stdout() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo hello" }),
            )
            .await
            .expect("echo should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("hello"),
            "stdout should contain 'hello': {out}"
        );
    }

    #[tokio::test]
    async fn captures_stderr_output() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo err 1>&2" }),
            )
            .await
            .expect("stderr redirect should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(out.contains("err"), "stderr should contain 'err': {out}");
    }

    #[tokio::test]
    async fn returns_nonzero_exit_code_in_output_not_as_error() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "exit 42" }),
            )
            .await
            .expect("non-zero exit must not be an error");

        assert!(
            out.contains("exit_code: 42"),
            "output should contain exit_code 42: {out}"
        );
    }

    #[tokio::test]
    async fn missing_command_arg_returns_invalid_args() {
        let handler = BashHandler::default();
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({}))
            .await
            .expect_err("missing command must fail");

        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Bash");
                assert!(message.contains("command"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = BashHandler::default().schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["command", "timeout_secs", "cwd"] {
            assert!(
                properties.contains_key(field),
                "properties missing {field}: {schema}"
            );
        }

        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("schema must expose a required array")
            .iter()
            .map(|v| v.as_str().expect("required entries are strings"))
            .collect();
        assert!(
            required.contains(&"command"),
            "`command` must be required: {required:?}"
        );
        assert!(
            !required.contains(&"timeout_secs"),
            "`timeout_secs` must remain optional: {required:?}"
        );
        assert!(
            !required.contains(&"cwd"),
            "`cwd` must remain optional: {required:?}"
        );
    }

    #[tokio::test]
    async fn cwd_denied_when_roots_is_empty() {
        let tmp = TempDir::new().expect("create tempdir");
        let handler = BashHandler::default();
        let result = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "pwd", "cwd": tmp.path().to_str().unwrap() }),
            )
            .await;

        assert!(
            matches!(result, Err(ToolError::Denied { .. })),
            "cwd without a jail boundary must be denied, got {result:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn no_cwd_with_empty_roots_is_allowed() {
        // Regression guard for the deny scope: the empty-roots
        // deny path must fire ONLY when the LLM passes an explicit `cwd`.
        // A bash call without `cwd` has no chdir to jail, so it must
        // continue to succeed even when the agent has no roots
        // configured. Without this test, a future refactor could move
        // the deny check outside the `if let Some(dir) = &cwd` branch
        // and silently break every agent that runs Bash in its default
        // working directory.
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo no-cwd-needed" }),
            )
            .await
            .expect("Bash without cwd must succeed regardless of roots");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("no-cwd-needed"),
            "stdout payload missing: {out}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_outside_root_is_denied_when_root_is_set() {
        // F3 regression: BashHandler must jail the `cwd` field when policy.roots
        // is non-empty. An LLM trying to cd outside the root must get Denied.
        let root = TempDir::new().expect("create root");
        let outside = TempDir::new().expect("create outside");
        let roots = vec![root.path().to_path_buf()];

        let handler = BashHandler::default();
        let err = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "command": "pwd",
                    "cwd": outside.path().to_str().unwrap()
                }),
            )
            .await
            .expect_err("cwd outside root must be denied");

        assert!(
            matches!(err, ToolError::Denied { .. }),
            "expected Denied, got {err:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_escape_is_denied_not_invocation() {
        let root = TempDir::new().expect("create root");
        let roots = vec![root.path().to_path_buf()];

        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "command": "pwd", "cwd": "../" }),
            )
            .await
            .expect_err("cwd escaping the root must be refused");

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[rstest::rstest]
    #[case::zero(0)]
    #[case::over_max(601)]
    #[tokio::test]
    async fn timeout_secs_out_of_range_is_recoverable_invalid_input(#[case] secs: u64) {
        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "true", "timeout_secs": secs }),
            )
            .await
            .expect_err("out-of-range timeout must be rejected");

        match err {
            ToolError::Recoverable { kind, message, .. } => {
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(message.contains(&secs.to_string()), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[rstest::rstest]
    #[case::missing_dir("no-such-dir")]
    #[case::regular_file("a-file.txt")]
    #[tokio::test]
    async fn unusable_cwd_is_recoverable_not_found(#[case] cwd: &str) {
        let root = TempDir::new().expect("create root");
        std::fs::write(root.path().join("a-file.txt"), "x").expect("seed file");
        let roots = vec![root.path().to_path_buf()];

        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "command": "pwd", "cwd": cwd }),
            )
            .await
            .expect_err("cwd must be checked before spawn");

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::NotFound,
                    ..
                }
            ),
            "got {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_inside_root_is_allowed_when_root_is_set() {
        // Companion: cwd inside the declared root must work normally.
        let root = TempDir::new().expect("create root");
        let canonical = root.path().canonicalize().expect("canonicalize");
        let roots = vec![root.path().to_path_buf()];

        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "command": "pwd -P",
                    "cwd": root.path().to_str().unwrap()
                }),
            )
            .await
            .expect("cwd inside root must succeed");

        let expected = canonical.to_str().expect("utf8");
        assert!(
            out.contains(expected),
            "output should contain root path {expected}: {out}",
        );
    }

    /// F16 regression: switching from `try_join!` to `join!` must still
    /// drain both pipes to EOF when the child writes to stdout *and*
    /// stderr in the same invocation. Both payloads must reach the
    /// captured output verbatim.
    #[tokio::test]
    async fn bash_join_drains_both_pipes_on_eof() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({
                    "command": "echo out_marker; echo err_marker 1>&2",
                }),
            )
            .await
            .expect("dual-stream write should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("out_marker"),
            "stdout payload missing from captured output: {out}",
        );
        assert!(
            out.contains("err_marker"),
            "stderr payload missing from captured output: {out}",
        );
    }

    /// F6 regression: on Unix the child must run in its own process
    /// group. The handler spawns `/bin/sh -c <command>`, so `$$` inside
    /// the command is the *direct* child's PID. With `process_group(0)`
    /// set, that child became its own group leader, so its PGID equals
    /// its PID. Without the fix, the child would inherit the test
    /// runner's process group and the two would differ.
    #[cfg(unix)]
    #[tokio::test]
    async fn bash_process_group_is_set() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({
                    "command": "echo $$; ps -o pgid= -p $$",
                }),
            )
            .await
            .expect("pgid query should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");

        // Pull the two whitespace-separated numbers out of stdout: the
        // first is the child shell's PID (`$$`), the second is the PGID
        // reported by `ps`. The handler's output format places stdout
        // after the `stdout:\n` line and before `stderr:`.
        let stdout_section = out
            .split("stdout:\n")
            .nth(1)
            .and_then(|s| s.split("\nstderr:").next())
            .expect("stdout section present");
        let nums: Vec<u32> = stdout_section
            .split_whitespace()
            .filter_map(|s| s.parse::<u32>().ok())
            .collect();
        assert_eq!(
            nums.len(),
            2,
            "expected two numeric tokens (PID, PGID) in {stdout_section:?}",
        );
        assert_eq!(
            nums[0], nums[1],
            "child must be its own process group leader: PID={} PGID={}",
            nums[0], nums[1],
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_grandchild_does_not_hang_the_tool() {
        let handler = BashHandler::default();
        let call = handler.invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "sleep 100 & echo hi" }),
        );
        let out = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("Bash must not wait for the grandchild")
            .unwrap();
        assert!(out.contains("exit_code: 0") && out.contains("hi"), "{out}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn private_bash_omits_a_pipe_closed_by_group_cleanup() {
        let middleware = crate::middleware::ResolvedMiddleware {
            pii: Some(Default::default()),
            ..Default::default()
        };
        let handler = BashHandler::default();
        let command = "printf complete; exec 1>&-; printf partial >&2; sleep 30 &";
        for policy in [None, Some(&middleware)] {
            let mut invocation = ToolInvocation::for_test("call-1");
            invocation.middleware = policy;
            let out = handler
                .invoke(invocation, json!({ "command": command }))
                .await
                .unwrap();
            assert!(out.contains("complete"), "{out}");
            assert_eq!(out.contains("partial"), policy.is_none(), "{out}");
            assert_eq!(out.contains("stderr omitted"), policy.is_some(), "{out}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bash_with_controls_off_does_not_wait_for_late_background_output() {
        let out = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "printf leader; (sleep 0.35; printf late) &" }),
            )
            .await
            .unwrap();
        assert!(out.contains("leader"), "{out}");
        assert!(!out.contains("late"), "{out}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_is_recoverable_and_keeps_partial_output() {
        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo started; sleep 100", "timeout_secs": 1 }),
            )
            .await
            .expect_err("command must time out");
        assert!(
            matches!(
                &err,
                ToolError::Recoverable { kind: RecoverableKind::Timeout, message, .. }
                    if message.contains("started")
            ),
            "{err:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_command_leaves_no_grandchild() {
        use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
        let tmp = TempDir::new().expect("create tempdir");
        let pid_file = tmp.path().join("pid");
        let command = format!("sleep 100 & echo $! > {}; wait", pid_file.display());

        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": command, "timeout_secs": 1 }),
            )
            .await
            .expect_err("command must time out");
        assert!(format!("{err:?}").contains("timed out"), "{err:?}");

        let pid = read_pid_file(&pid_file).await;
        assert!(
            wait_until_gone(pid).await,
            "grandchild {pid} survived the timeout"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn without_a_cwd_the_shell_starts_in_the_first_root() {
        let root = TempDir::new().expect("tempdir");
        let roots = [root.path().to_path_buf()];

        let out = BashHandler::default()
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "command": "pwd -P" }),
            )
            .await
            .expect("pwd runs");

        let want = root.path().canonicalize().expect("canonical");
        assert!(out.contains(&want.to_string_lossy().to_string()), "{out}");
    }

    #[cfg(unix)]
    async fn capture_large_cargo_failure(stderr_variant: &str, status_width: &str) -> BashCapture {
        let script = r#"
            printf 'running 20001 tests\n'
            i=0
            while [ "$i" -lt 20000 ]; do
                printf 'test fixture::passing_case_%s ... ok\n' "$i"
                if [ "$i" -eq 10000 ]; then
                    row='   Compiling synthetic_fixture_with_a_name_long_enough_to_pad_a_warning v0.1.0'
                    if [ "$1" = warning ]; then
                        diagnostic='warning: gap fixture'
                        printf '%s\n%-*s\n' "$diagnostic" "$((${#row} - ${#diagnostic} - 1))" ' --> tests/gap.rs:19:7' >&2
                    else
                        printf '%s\n' "$row" >&2
                    fi
                fi
                printf '   Compiling synthetic_fixture_%s v0.1.0\n' "$i" >&2
                i=$((i + 1))
            done
            printf '%s\n' 'test fixture::stdout_assertion ... FAILED' 'failures:' '---- fixture::stdout_assertion stdout ----' \
                "thread 'fixture::stdout_assertion' panicked at tests/stdout_fixture.rs:41:9:" 'assertion `left == right` failed: stdout marker' \
                'failures:' '    fixture::stdout_assertion' \
                'test result: FAILED. 20000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s'
            printf '    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s\n' >&2
            printf '     Running unittests src/lib.rs (target/debug/deps/%0*d)\n' "$2" 0 >&2
            printf '%s\n' "thread 'fixture::stderr_assertion' panicked at tests/stderr_fixture.rs:73:5:" \
                'assertion failed: stderr marker' 'error: test failed, to rerun pass `--lib`' >&2
            exit 101
        "#;
        let mut child = Command::new("/bin/sh");
        child.args(["-c", script, "fixture", stderr_variant, status_width]);
        capture_command(
            &mut child,
            CaptureSpec::new(5, CommandIdentity::identify("cargo test"), false),
        )
        .await
        .unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn projects_failure_evidence_beyond_the_prefix_on_both_streams() {
        let captured = capture_large_cargo_failure("progress", "16").await;
        let Finished::Exited(done) = &captured.finished else {
            panic!("fixture timed out")
        };
        assert!(!done.stdout.is_complete() && !done.stderr.is_complete());
        assert_eq!(done.status.code(), Some(101));
        let baseline = captured.render_fallback().unwrap();
        assert!(!baseline.contains("stdout_assertion") && !baseline.contains("stderr_assertion"));
        let expanded = captured.projection(2_000).expect("full diagnostics fit");
        assert!(
            expanded.len() <= 1_000,
            "{} bytes: {expanded}",
            expanded.len()
        );
        let projected = captured.render(Some(1_000)).unwrap();
        assert_eq!(projected, expanded);
        let (header, streams) = projected.split_once("\nstdout:\n").unwrap();
        let (stdout, stderr) = streams.split_once("\nstderr:\n").unwrap();
        assert!(header.starts_with("exit_code: 101\n"), "{header}");
        assert!(header.contains("stdout omitted") && header.contains("stderr omitted"));
        for expected in [
            "fixture::stdout_assertion",
            "tests/stdout_fixture.rs:41:9",
            "assertion `left == right` failed: stdout marker",
            "20000 passed; 1 failed",
        ] {
            assert!(
                stdout.contains(expected),
                "missing {expected:?} in {stdout:?}"
            );
        }
        for expected in [
            "fixture::stderr_assertion",
            "tests/stderr_fixture.rs:73:5",
            "assertion failed: stderr marker",
            "    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s",
            "     Running unittests src/lib.rs (target/debug/deps/0000000000000000)",
        ] {
            assert!(
                stderr.contains(expected),
                "missing {expected:?} in {stderr:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn falls_back_when_ambiguous_cargo_status_rows_exceed_cap() {
        let captured = capture_large_cargo_failure("progress", "460").await;
        let expanded = captured.projection(2_000).expect("full diagnostics fit");
        assert!(expanded.len() > 1_000);
        assert!(expanded.contains("Running unittests"), "{expanded}");
        assert!(captured.projection(1_000).is_none());
        assert_eq!(
            captured.render(Some(1_000)).unwrap(),
            captured.render_fallback().unwrap()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_stderr_gap_with_warning_inside_identical_windows() {
        let progress = capture_large_cargo_failure("progress", "16").await;
        let warning = capture_large_cargo_failure("warning", "16").await;
        let Finished::Exited(done) = &progress.finished else {
            panic!("fixture timed out")
        };
        let Finished::Exited(with_warning) = &warning.finished else {
            panic!("fixture timed out")
        };
        assert_eq!(with_warning.status.code(), done.status.code());
        assert_eq!(with_warning.stderr.prefix.bytes, done.stderr.prefix.bytes);
        assert_eq!(with_warning.stderr.tail, done.stderr.tail);
        assert_eq!(with_warning.stderr.prefix.total, done.stderr.prefix.total);
        assert_eq!(with_warning.stderr.gap(), done.stderr.gap());
        assert_eq!(with_warning.stderr.reached_eof, done.stderr.reached_eof);
        assert!(progress.projection(1_000).is_some());
        assert!(
            warning.projection(1_000).is_none(),
            "stderr gap hid a diagnostic"
        );
        assert_eq!(
            warning.render(Some(1_000)).unwrap(),
            progress.render_fallback().unwrap()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_regression_reports_insufficient_evidence_at_tiny_cap() {
        let captured = capture_large_cargo_failure("progress", "16").await;
        assert!(captured.projection(usize::MAX).is_some());
        for cap in [0, 1, 16] {
            let error = captured
                .render_for_model(cap)
                .expect_err("a cap too small for the omission marker must report failure");
            assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
            let detail = std::error::Error::source(&error).unwrap().to_string();
            assert!(detail.contains("insufficient output cap"), "{detail}");
            assert!(detail.contains("exit_code: 101"), "{detail}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_regression_declined_projection_keeps_bounded_error_prefix() {
        let mut child = Command::new("/bin/sh");
        child.args([
            "-c",
            "printf 'fixture diagnostic: compilation stopped\\n'; printf '%0256d\\n' 0; exit 1",
        ]);
        let captured = capture_command(
            &mut child,
            CaptureSpec::new(5, CommandIdentity::identify("cargo test"), false),
        )
        .await
        .unwrap();
        assert!(captured.projection(usize::MAX).is_none());
        let rendered = captured.render_for_model(128).unwrap();
        assert!(rendered.starts_with("exit_code: 1\nstdout:\n"));
        assert!(rendered.contains("fixture diagnostic: compilation stopped"));
        assert!(rendered.len() <= 128);
        assert!(rendered.ends_with('…'), "{rendered}");
        assert!(matches!(
            captured.render_for_model(2),
            Err(ToolError::Invocation { .. })
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ambiguous_command_keeps_bounded_fallback_and_incomplete_metadata() {
        let captured = BashHandler::default()
            .invoke_captured(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "head -c 262145 /dev/zero | tr '\\000' x", "timeout_secs": 5 }),
                Evidence {
                    projection: true,
                    tail: false,
                },
            )
            .await
            .unwrap();
        let Finished::Exited(done) = &captured.finished else {
            panic!("fixture timed out")
        };
        assert_eq!(
            done.stdout.gap(),
            MAX_OUTPUT_BYTES_PER_STREAM..MAX_OUTPUT_BYTES_PER_STREAM + 1
        );
        assert!(!done.stdout.is_complete());
        assert!(done.stderr.is_complete());
        assert!(done.stdout.tail.is_empty());
        assert!(captured.projection(900).is_none());
        assert!(
            captured
                .render_fallback()
                .unwrap()
                .starts_with("[stdout truncated at 262144 bytes]")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn signaled_result_keeps_numeric_signal_in_fallback() {
        let mut child = Command::new("/bin/sh");
        child.args(["-c", "kill -TERM $$"]);
        let captured = capture_command(
            &mut child,
            CaptureSpec::new(5, CommandIdentity::identify("cargo test"), false),
        )
        .await
        .unwrap();
        assert!(captured.projection(900).is_none());
        assert!(
            captured
                .render(Some(900))
                .unwrap()
                .starts_with("exit_code: signal (signal: 15)\n")
        );
    }

    const CAP: usize = 4_096;
    const PAD_LINE: &str = "stdout line padding padding padding padding\n";

    /// About 1.1 MB on stdout, a final marker line, and an error at the end of stderr.
    const NOISY_COMMAND: &str = "(yes 'stdout line padding padding padding padding' | head -n 25000; \
         echo LAST_STDOUT_LINE); echo 'ERROR: boom' >&2";

    async fn bounded(inv: ToolInvocation<'_>, command: &str) -> Result<String, ToolError> {
        BashHandler::default()
            .invoke_bounded(inv, json!({ "command": command, "timeout_secs": 30 }), CAP)
            .await
    }

    fn stream_section<'a>(rendered: &'a str, name: &str) -> &'a str {
        let marker = format!("\n{name}:\n");
        let start = rendered.find(&marker).expect("section present") + marker.len();
        let end = rendered[start..]
            .find("\nstdout:\n")
            .or_else(|| rendered[start..].find("\nstdout saved"))
            .map_or(rendered.len(), |at| start + at);
        &rendered[start..end]
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn long_stdout_cannot_push_the_stderr_error_out_of_the_result() {
        let out = bounded(ToolInvocation::for_test("call-1"), NOISY_COMMAND)
            .await
            .unwrap();

        assert!(out.len() <= CAP, "{} bytes", out.len());
        assert!(
            out.starts_with("exit_code: 0\nstderr:\nERROR: boom\nstdout:\n"),
            "{out}"
        );
        assert!(out.contains("stdout line padding"), "head kept: {out}");
        assert!(out.contains("bytes omitted"), "{out}");
        assert!(
            out.trim_end().ends_with("LAST_STDOUT_LINE"),
            "tail kept: {out}"
        );
        assert!(
            !out.contains("saved in full"),
            "no files without a spill dir: {out}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stderr_keeps_its_share_when_both_streams_overflow() {
        let command = "yes 'out padding padding padding padding' | head -n 25000; \
             i=0; while [ $i -lt 400 ]; do echo \"err line $i padding padding padding\" >&2; i=$((i+1)); done; \
             echo 'ERROR: final failure' >&2";
        let out = bounded(ToolInvocation::for_test("call-1"), command)
            .await
            .unwrap();

        assert!(out.len() <= CAP, "{} bytes", out.len());
        let stderr = stream_section(&out, "stderr");
        assert!(
            stderr.len() >= CAP * 35 / 100,
            "{} bytes of stderr: {out}",
            stderr.len()
        );
        assert!(
            stderr.trim_end().ends_with("ERROR: final failure"),
            "{stderr}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn streams_are_saved_whole_and_the_result_points_to_them() {
        use std::os::unix::fs::PermissionsExt as _;
        let spill = TempDir::new().unwrap();
        let mut inv = ToolInvocation::for_test("call-1");
        inv.spill_dir = Some(spill.path());

        let out = bounded(inv, NOISY_COMMAND).await.unwrap();

        assert!(out.len() <= CAP, "{} bytes", out.len());
        assert!(
            out.contains("ERROR: boom") && out.contains("LAST_STDOUT_LINE"),
            "{out}"
        );
        let stdout_path = spill.path().join("call-1.stdout");
        let stderr_path = spill.path().join("call-1.stderr");
        assert!(
            out.contains(&format!(
                "stdout saved in full at {}",
                stdout_path.display()
            )),
            "{out}"
        );
        assert!(
            out.contains(&format!(
                "stderr saved in full at {}",
                stderr_path.display()
            )),
            "{out}"
        );

        let expected = format!("{}LAST_STDOUT_LINE\n", PAD_LINE.repeat(25_000));
        assert_eq!(std::fs::read(&stdout_path).unwrap(), expected.as_bytes());
        assert_eq!(
            std::fs::read_to_string(&stderr_path).unwrap(),
            "ERROR: boom\n"
        );
        let mode = std::fs::metadata(&stdout_path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn output_that_fits_leaves_no_files_and_no_paths() {
        let spill = TempDir::new().unwrap();
        let mut inv = ToolInvocation::for_test("call-1");
        inv.spill_dir = Some(spill.path());

        let out = bounded(inv, "echo hello; echo oops >&2").await.unwrap();

        assert_eq!(out, "exit_code: 0\nstdout:\nhello\n\nstderr:\noops\n");
        assert_eq!(std::fs::read_dir(spill.path()).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn saved_streams_are_redacted_like_the_result() {
        let spill = TempDir::new().unwrap();
        let secret = "sk-live-0123456789abcdef";
        let redactor = Redactor::new(&std::collections::BTreeMap::from([(
            "KEY".to_string(),
            secret.to_string(),
        )]));
        let mut inv = ToolInvocation::for_test("call-1");
        inv.spill_dir = Some(spill.path());
        inv.redactor = Some(&redactor);
        let command = format!(
            "echo {secret}; yes 'stdout line padding padding padding padding' | head -n 25000; echo {secret} >&2"
        );

        let out = bounded(inv, &command).await.unwrap();

        assert!(!out.contains("sk-live"), "{out}");
        for name in ["call-1.stdout", "call-1.stderr"] {
            let saved = std::fs::read_to_string(spill.path().join(name)).unwrap();
            assert!(!saved.contains("sk-live"), "{name} holds a secret");
            assert!(saved.contains("***"), "{name}: {saved:.80}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_privacy_policy_gets_no_stream_files() {
        let spill = TempDir::new().unwrap();
        let middleware = crate::middleware::ResolvedMiddleware {
            pii: Some(Default::default()),
            ..Default::default()
        };
        let mut inv = ToolInvocation::for_test("call-1");
        inv.spill_dir = Some(spill.path());
        inv.middleware = Some(&middleware);

        let out = bounded(inv, NOISY_COMMAND).await.unwrap();

        assert!(!out.contains("saved in full"), "{out}");
        assert_eq!(std::fs::read_dir(spill.path()).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_timeout_keeps_the_result_within_the_cap() {
        let spill = TempDir::new().unwrap();
        let mut inv = ToolInvocation::for_test("call-1");
        inv.spill_dir = Some(spill.path());
        let err = BashHandler::default()
            .invoke_bounded(
                inv,
                json!({
                    "command": "yes 'stdout line padding padding padding padding' | head -n 25000; echo ERROR: late >&2; sleep 100",
                    "timeout_secs": 1,
                }),
                CAP,
            )
            .await
            .expect_err("the command is killed");

        let ToolError::Recoverable {
            kind: RecoverableKind::Timeout,
            message,
            ..
        } = err
        else {
            panic!("expected a timeout, got {err:?}");
        };
        assert!(message.len() <= CAP, "{} bytes", message.len());
        assert!(
            message.starts_with("command timed out after 1s\nstderr:\nERROR: late"),
            "{message}"
        );
        assert!(message.contains("stdout saved in full"), "{message}");
    }

    #[test]
    fn description_states_what_the_handler_does() {
        let description = BashHandler::default().description().to_owned();
        let mut facts = vec![
            "exit_code".to_owned(),
            format!("default {DEFAULT_TIMEOUT_SECS}"),
            format!("1 to {MAX_TIMEOUT_SECS}"),
            "Read, Grep and Edit".to_owned(),
        ];
        facts.extend(SAFE_ENV_VARS.iter().map(ToString::to_string));
        for fact in &facts {
            assert!(
                description.contains(fact),
                "missing `{fact}` in: {description}"
            );
        }
    }
}
