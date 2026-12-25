//! `Bash` stream capture, privacy protection, command-filter projection, and formatting.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::time::Duration;

use tokio::process::Command;

use crate::error::{RecoverableKind, ToolError};
use crate::events::{Redactor, truncate_excerpt};
use crate::middleware::command::{self, CapturedOutput, CommandIdentity, Termination};
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, StreamCapture, signal_from_status,
};

use super::super::ToolInvocation;
use super::{MAX_OUTPUT_BYTES_PER_STREAM, PROJECTION_TAIL_BYTES_PER_STREAM};

pub(crate) struct BashCapture {
    pub(crate) finished: Finished<StreamCapture>,
    pub(crate) identity: Option<CommandIdentity>,
    timeout: Duration,
    stdout_omitted: bool,
    stderr_omitted: bool,
}

pub(super) async fn capture_command_for(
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
    pub(super) fn protect_streams(&mut self, inv: &ToolInvocation<'_>) -> Result<(), ToolError> {
        let (stdout, stderr) = match &mut self.finished {
            Finished::Exited(done) => (&mut done.stdout, &mut done.stderr),
            Finished::TimedOut { stdout, stderr } => (stdout, stderr),
        };
        self.stdout_omitted = protect_stream(stdout, inv)?;
        self.stderr_omitted = protect_stream(stderr, inv)?;
        Ok(())
    }

    pub(super) fn trace_completion(&self) {
        if let Finished::Exited(done) = &self.finished {
            let (exit_code, signal) = format_status(done.status);
            tracing::debug!(
                target: "orno_core::tool::bash",
                exit_code = exit_code.as_str(),
                signal_suffix = signal.as_str(),
                stdout_complete = done.stdout.is_complete(),
                stderr_complete = done.stderr.is_complete(),
                "shell command finished",
            );
        }
    }

    pub(super) fn render_for_model(&self, model_cap: usize) -> Result<String, ToolError> {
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
                tracing::warn!(
                    target: "orno_core::tool::bash",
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
pub(super) async fn capture_command(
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
