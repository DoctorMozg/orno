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

use super::fs_util::run_blocking;
use super::path_guard::{Access, resolve_in_roots};
use super::{ToolEffect, ToolHandler, ToolInvocation, deadline_expired, protect_jail_diagnostic};
use crate::error::{RecoverableKind, SandboxError, ToolError};
use crate::events::{Redactor, ToolDenialCode, truncate_excerpt};
use crate::middleware::command::{self, CapturedOutput, CommandIdentity, Termination};
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::pipeline::{BashEnv, RootMode};
#[cfg(all(
    test,
    any(
        all(unix, not(feature = "sandbox")),
        all(target_os = "linux", feature = "sandbox")
    )
))]
use crate::sandbox::Bwrap;
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxBackend, SandboxSpec, probe_fs, require_prepared};
use crate::util::child_env;
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, StreamCapture, signal_from_status,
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
const PROJECTION_TAIL_BYTES_PER_STREAM: usize = 32 * 1024;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct BashArgs {
    #[schemars(description = "Shell command to execute.")]
    command: String,
    #[schemars(description = "Max seconds to wait. Must be between 1 and 600. Defaults to 60.")]
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[schemars(description = "Working directory override.")]
    #[serde(default)]
    cwd: Option<String>,
}

/// The `Bash` builtin runs sandboxed calls through its configured backend.
#[derive(Debug, Default, Clone)]
pub struct BashHandler {
    backend: Option<Arc<dyn SandboxBackend>>,
}

impl BashHandler {
    /// A handler that uses this backend when the agent requires a sandbox.
    #[must_use]
    pub fn with_sandbox(backend: Option<Arc<dyn SandboxBackend>>) -> Self {
        Self { backend }
    }

    async fn command(
        &self,
        inv: &ToolInvocation<'_>,
        script: &str,
        cwd: Option<&str>,
    ) -> Result<Command, ToolError> {
        let workdir = bash_workdir(inv, cwd).await?;
        if let Some(path) = &workdir {
            check_workdir_identity(inv, cwd, path)?;
        }
        if let Some(spec) = inv.sandbox {
            return self.sandboxed_command(spec, inv, script, workdir).await;
        }
        // Validation already demands a sandbox here; a code-built policy must not bypass it.
        if let Some(ro) = inv.roots.iter().find(|root| root.mode() == RootMode::Ro) {
            warn!("refusing unsandboxed Bash next to a read-only root");
            return Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                reason: format!(
                    "Bash needs a `sandbox` to keep the read-only root `{}` read-only",
                    ro.path().display(),
                ),
            });
        }
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c").arg(script);
        if let Some(dir) = workdir {
            cmd.current_dir(dir);
        }
        Ok(cmd)
    }

    async fn sandboxed_command(
        &self,
        spec: &SandboxSpec,
        inv: &ToolInvocation<'_>,
        script: &str,
        workdir: Option<PathBuf>,
    ) -> Result<Command, ToolError> {
        let backend = require_prepared(self.backend.as_ref()).map_err(|e| sandbox_denied(&e))?;
        let spec = spec.clone();
        let roots = inv.roots.to_vec();
        let bound = read_only_workspace(inv, &spec);
        let check_paths = inv.has_identity_protection();
        let args = ["-c".to_string(), script.to_string()];
        let prepared = run_blocking("Bash", move || {
            with_default(NoSubscriber::default(), || {
                let start = match workdir.or_else(|| roots.first().map(|root| root.path().into())) {
                    Some(dir) => dir,
                    None => {
                        probe_fs!(Probe::BashCwdFallback, in Some(&spec), std::env::current_dir())
                            .map_err(|e| ToolError::from_io("Bash", "cwd", e))?
                    },
                };
                let spec = spec
                    .with_root_binds(&roots, bound.as_deref())
                    .map_err(|e| sandbox_denied(&e))?;
                if !check_paths {
                    return backend
                        .wrap(&spec, &start, "/bin/sh", &args)
                        .map(PreparedBash::Command)
                        .map_err(|e| sandbox_denied(&e));
                }
                let resolved = canonical_mounts(&spec)?;
                Ok(PreparedBash::CheckMounts {
                    spec,
                    start,
                    resolved,
                    backend,
                    args,
                })
            })
        })
        .await?;

        match prepared {
            PreparedBash::Command(cmd) => Ok(cmd),
            PreparedBash::CheckMounts {
                spec,
                start,
                resolved,
                backend,
                args,
            } => {
                for path in spec.ro.iter().chain(&spec.rw).chain(&resolved) {
                    inv.check_effect_identity(&path.to_string_lossy())?;
                }
                // Only the handler borrows the live redactor, so check resolved paths before wrapping.
                run_blocking("Bash", move || {
                    with_default(NoSubscriber::default(), || {
                        backend.wrap(&spec, &start, "/bin/sh", &args)
                    })
                    .map_err(|e| sandbox_denied(&e))
                })
                .await
            },
        }
    }
}

enum PreparedBash {
    Command(Command),
    CheckMounts {
        spec: SandboxSpec,
        start: PathBuf,
        resolved: Vec<PathBuf>,
        backend: Arc<dyn SandboxBackend>,
        args: [String; 2],
    },
}

/// A read-only sandbox keeps the bound worktree read-only wherever it resolves.
fn read_only_workspace(inv: &ToolInvocation<'_>, spec: &SandboxSpec) -> Option<PathBuf> {
    inv.workspace
        .filter(|_| spec.rw.is_empty())
        .map(Path::to_path_buf)
}

fn canonical_mounts(spec: &SandboxSpec) -> Result<Vec<PathBuf>, ToolError> {
    spec.ro
        .iter()
        .chain(&spec.rw)
        .map(|path| {
            path.canonicalize().map_err(|source| {
                sandbox_denied(&SandboxError::InvalidPath {
                    path: path.display().to_string(),
                    field: "mount",
                    reason: format!("cannot be resolved ({source})"),
                })
            })
        })
        .collect()
}

fn sandbox_denied(e: &SandboxError) -> ToolError {
    ToolError::Denied {
        code: ToolDenialCode::SandboxUnavailable,
        reason: format!("sandboxed Bash cannot start: {e}"),
    }
}

#[async_trait]
impl ToolHandler for BashHandler {
    fn name(&self) -> &str {
        "Bash"
    }
    fn description(&self) -> &str {
        "Run a shell command via /bin/sh -c and return stdout and stderr."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(BashArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/command".into(), "/cwd".into()]
    }

    fn preserve_arguments_without_pii(&self) -> bool {
        true
    }

    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        self.invoke_captured(inv, args, false)
            .await?
            .render_fallback()
    }

    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<super::ToolOutput, ToolError> {
        let enable_projection = inv
            .middleware
            .is_some_and(|policy| policy.command_filter.is_some());
        self.invoke_captured(inv, args, enable_projection)
            .await?
            .render_for_model(model_cap)
            .map(super::ToolOutput::from)
    }
}

impl BashHandler {
    /// Capture both streams before any model-facing formatting. Runtime
    /// policy may inspect or suppress incomplete streams at this boundary.
    #[instrument(skip(self, inv, args), fields(tool.name = "Bash", tool.call_id = %inv.call_id))]
    pub(crate) async fn invoke_captured(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        enable_projection: bool,
    ) -> Result<BashCapture, ToolError> {
        #[cfg(not(unix))]
        {
            let _ = (inv, args, enable_projection);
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

        let requested = requested_timeout(timeout_secs)?;
        inv.effective_timeout("Bash", Some(requested))?;

        let private_capture = inv.pii_policy().is_some();
        if private_capture {
            inv.check_effect_identity(&command)?;
        }
        if let Some(cwd) = &cwd
            && (private_capture || inv.sandbox.is_some())
        {
            inv.check_effect_identity(cwd)?;
        }
        let prepare = self.command(&inv, &command, cwd.as_deref());
        let mut cmd = match inv.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), prepare)
                .await
                .map_err(|_| deadline_expired("Bash"))?,
            None => prepare.await,
        }
        .map_err(|error| protect_jail_diagnostic(&inv, error))?;
        apply_child_env(&mut cmd, inv.bash_env, inv.sandbox.is_some())?;

        let identity = enable_projection
            .then(|| CommandIdentity::identify(&command))
            .flatten();
        let timeout = inv
            .effective_timeout("Bash", Some(requested))?
            .expect("Bash always has a timeout");
        debug!(
            timeout_secs = timeout.as_secs_f64(),
            sandboxed = inv.sandbox.is_some(),
            "invoking shell command",
        );
        let mut captured = capture_command_for(&mut cmd, timeout, identity, private_capture)
            .await
            .map_err(|error| protect_jail_diagnostic(&inv, error))?;
        captured.protect_streams(&inv)?;
        captured.trace_completion();
        Ok(captured)
    }
}

fn requested_timeout(timeout_secs: Option<u64>) -> Result<Duration, ToolError> {
    if let Some(secs) = timeout_secs
        && !(MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&secs)
    {
        return Err(ToolError::Invocation {
            name: "Bash".to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}"),
            )),
        });
    }
    Ok(Duration::from_secs(
        timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
    ))
}

/// The child sees the safe allowlist, then `bash_env.pass` copied from the host, then
/// `bash_env.set`, so `set` wins. Nothing else of the host environment reaches it.
fn apply_child_env(cmd: &mut Command, env: &BashEnv, sandboxed: bool) -> Result<(), ToolError> {
    child_env::scrub(cmd, sandboxed);
    child_env::inherit(cmd, env.pass.iter().map(String::as_str));
    for (name, value) in &env.set {
        let value = value.expose().map_err(|e| ToolError::Invocation {
            name: "Bash".to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("`bash_env.set.{name}`: {e}"),
            )),
        })?;
        cmd.env(name, value);
    }
    debug!(
        bash_env.pass = env.pass.len(),
        bash_env.set = env.set.len(),
        "bash child environment prepared"
    );
    Ok(())
}

fn check_workdir_identity(
    inv: &ToolInvocation<'_>,
    requested: Option<&str>,
    resolved: &Path,
) -> Result<(), ToolError> {
    let resolved_text = resolved.to_string_lossy();
    if inv.pii_policy().is_none()
        && inv.sandbox.is_none()
        && let (Some(requested), Some(root), Some(redactor)) =
            (requested, inv.roots.first(), inv.redactor)
    {
        // A literal cwd can carry credentials in legacy unconfined calls. A resolution must
        // keep the supplied path and may not introduce any additional redacted content.
        let redacted = redactor.redact(requested);
        if root.path().join(requested) == resolved
            && root.path().join(redacted.as_ref()).to_string_lossy()
                == redactor.redact(&resolved_text)
        {
            return Ok(());
        }
    }
    inv.check_effect_identity(&resolved_text)
}

async fn bash_workdir(
    inv: &ToolInvocation<'_>,
    cwd: Option<&str>,
) -> Result<Option<PathBuf>, ToolError> {
    // A worktree-bound call starts in the first root by default. Explicit
    // overrides must stay within that root, which serves as the path jail.
    let root = inv.roots.first();
    let Some(dir) = cwd else {
        if inv.has_identity_protection() {
            // Check the same resolved directory the child will receive.
            let resolved = if let Some(root) = root {
                tokio::fs::canonicalize(root.path())
                    .await
                    .map_err(|e| ToolError::from_io("Bash", "cwd", e))?
            } else {
                #[cfg(test)]
                let sandbox = inv.sandbox.cloned();
                run_blocking("Bash", move || {
                    probe_fs!(
                        Probe::BashPrivateCwdFallback,
                        in sandbox.as_ref(),
                        std::env::current_dir(),
                    )
                    .map_err(|e| ToolError::from_io("Bash", "cwd", e))
                })
                .await?
            };
            return Ok(Some(resolved));
        }
        return Ok(root.map(|root| root.path().to_path_buf()));
    };
    let root = root.ok_or_else(|| ToolError::Denied {
        code: ToolDenialCode::NoRoots,
        reason: "Bash `cwd` requires a non-empty `roots` list; \
                 no jail boundary is configured for this agent"
            .to_string(),
    })?;
    let (root, dir) = (root.clone(), dir.to_string());
    run_blocking("path_guard", move || {
        with_default(NoSubscriber::default(), || {
            resolve_in_roots(&[root], &dir, Access::Read).map(Some)
        })
    })
    .await
}

pub(crate) struct BashCapture {
    pub(crate) finished: Finished<StreamCapture>,
    pub(crate) identity: Option<CommandIdentity>,
    timeout: Duration,
    stdout_omitted: bool,
    stderr_omitted: bool,
}

async fn capture_command_for(
    cmd: &mut Command,
    timeout: Duration,
    identity: Option<CommandIdentity>,
    require_natural_eof: bool,
) -> Result<BashCapture, ToolError> {
    let run = async {
        let tail_cap = if identity.is_some() {
            PROJECTION_TAIL_BYTES_PER_STREAM
        } else {
            0
        };
        let stderr_line_classifier = (identity == Some(CommandIdentity::CargoTest))
            .then_some(command::is_compile_progress as fn(&str) -> bool);
        ChildGuard::spawn(cmd, None)?
            .run_with_capture(
                MAX_OUTPUT_BYTES_PER_STREAM,
                Some(timeout),
                CaptureOptions {
                    tail_cap,
                    stderr_line_classifier,
                    require_natural_eof,
                },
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
        timeout,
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
        let bounded_fallback = match self.projection(usize::MAX) {
            Some(projected) if projected.len() <= model_cap => return Ok(projected),
            Some(_) => None,
            None => {
                let fallback = self.render_fallback()?;
                if self.identity.is_none()
                    || self.stdout_omitted
                    || self.stderr_omitted
                    || fallback.len() <= model_cap
                {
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
            Finished::TimedOut { stdout, stderr } => {
                let timeout = self.timeout;
                warn!(
                    timeout_secs = timeout.as_secs_f64(),
                    "shell command timed out"
                );
                return Err(ToolError::Recoverable {
                    name: "Bash".to_string(),
                    kind: RecoverableKind::Timeout,
                    message: format!(
                        "command timed out after {timeout:?}\nstdout:\n{}\nstderr:\n{}",
                        render_stream(stdout, self.stdout_omitted, "stdout"),
                        render_stream(stderr, self.stderr_omitted, "stderr"),
                    ),
                });
            },
        };
        let stdout_truncated = stdout.prefix.total > MAX_OUTPUT_BYTES_PER_STREAM;
        let stderr_truncated = stderr.prefix.total > MAX_OUTPUT_BYTES_PER_STREAM;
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

fn render_stream<'a>(stream: &'a StreamCapture, omitted: bool, name: &str) -> Cow<'a, str> {
    if omitted {
        Cow::Owned(format!(
            "[{name} omitted: incomplete stream ({} bytes observed)]",
            stream.prefix.total
        ))
    } else {
        String::from_utf8_lossy(&stream.prefix.bytes)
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

#[cfg(all(test, unix))]
async fn capture_command(
    cmd: &mut Command,
    timeout_secs: u64,
    identity: Option<CommandIdentity>,
    require_natural_eof: bool,
) -> Result<BashCapture, ToolError> {
    capture_command_for(
        cmd,
        Duration::from_secs(timeout_secs),
        identity,
        require_natural_eof,
    )
    .await
}

#[cfg(test)]
mod tests;
