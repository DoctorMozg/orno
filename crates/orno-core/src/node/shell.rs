//! Shell node executor. Spawns a child via `tokio::process::Command`
//! and captures `stdout`, `stderr`, and `exit_code` into the node
//! response payload. No shell is interposed; `command` is the
//! program name, `args` are argv entries.
//!
//! Output capture is **bounded**: each of `stdout` and `stderr` is
//! streamed into an in-memory buffer capped at
//! `RunnerConfig.max_node_output_bytes` (default 8 MiB). A child that
//! produces more than the cap on either stream has the captured prefix
//! retained and an [`Event::NodeOutputTruncated`] envelope emitted; the
//! child is allowed to keep running so it does not block on a full PIPE
//! buffer (the overflow is drained to `/dev/null`). This is the only
//! built-in defense against a node that prints unbounded output.

#[cfg(all(test, unix))]
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tokio::process::Command;
use tracing::{instrument, warn};

use crate::error::{NodeError, SandboxError};
use crate::events::{Event, EventSink, Redactor};
#[cfg(all(test, unix, not(feature = "sandbox")))]
use crate::sandbox::Bwrap;
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxBackend, SandboxSpec, probe_fs, require_prepared};
use crate::util::child_env;
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, StreamCapture, signal_from_status,
};

use super::{NodeExecutor, NodeRequest, NodeResponse, ShellNodeRequest};

/// Default per-stream capture cap; `RunnerConfig::default()` reuses it so a
/// `ShellExecutor` built without a config matches a configured run.
pub const DEFAULT_MAX_NODE_OUTPUT_BYTES: usize = 8 * 1024 * 1024;

/// Captured streams and termination status of a shell request.
#[derive(Debug)]
pub struct ShellOutput {
    /// Captured standard output.
    pub stdout: String,
    /// Captured standard error.
    pub stderr: String,
    /// Exit code when the command exited normally.
    pub exit_code: Option<i64>,
    /// The signal that ended the command, when reported by the platform.
    pub signal: Option<i32>,
    /// Whether the shell request reached its timeout.
    pub timed_out: bool,
}

/// [`NodeExecutor`] for shell calls: runs the command with a
/// scrubbed environment and captures each output stream up to a cap.
#[derive(Clone)]
pub struct ShellExecutor {
    /// Per-stream capture cap. Shared with the runner's
    /// `max_node_output_bytes` so the wire envelope's `cap_bytes` and
    /// the executor's actual cap agree.
    cap: usize,
    /// Where [`Event::NodeOutputTruncated`] envelopes go. The
    /// `Default` impl uses an `InMemorySink` so unit tests that do not
    /// care about events still construct a `ShellExecutor` cheaply;
    /// the production wiring in the `orno` binary passes the run's shared
    /// sink so truncation envelopes interleave with the rest of the
    /// run's stream.
    sink: Arc<dyn EventSink>,
    /// The run's secret redactor; captured output is redacted before it
    /// is bounded so a secret straddling the cap cannot leak a prefix.
    redactor: Arc<Redactor>,
    private_capture: bool,
    /// Wraps requests that carry a `sandbox`. `None`, or a build without the
    /// `sandbox` feature, makes such a request fail instead of running unconfined.
    backend: Option<Arc<dyn SandboxBackend>>,
}

impl std::fmt::Debug for ShellExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Sink is a trait object with no useful Debug — name the field
        // and skip the value so the formatter does not panic and logs
        // stay readable.
        f.debug_struct("ShellExecutor")
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

impl Default for ShellExecutor {
    fn default() -> Self {
        Self {
            cap: DEFAULT_MAX_NODE_OUTPUT_BYTES,
            sink: Arc::new(crate::events::InMemorySink::new()),
            redactor: Arc::new(Redactor::default()),
            private_capture: false,
            backend: None,
        }
    }
}

impl ShellExecutor {
    /// Construct an executor wired to a real sink, cap and redactor. The
    /// CLI uses this so the run-wide sink receives `NodeOutputTruncated`
    /// envelopes alongside the rest of the lifecycle stream.
    #[must_use]
    pub fn with_config(sink: Arc<dyn EventSink>, cap: usize, redactor: Arc<Redactor>) -> Self {
        Self {
            cap,
            sink,
            redactor,
            private_capture: false,
            backend: None,
        }
    }

    /// Let requests that carry a `sandbox` run through this backend.
    #[must_use]
    pub fn with_sandbox(mut self, backend: Option<Arc<dyn SandboxBackend>>) -> Self {
        self.backend = backend;
        self
    }

    /// Keep the complete original streams for the host boundary and omit
    /// incomplete or undecodable content as soon as capture ends.
    #[must_use]
    pub fn with_private_capture(mut self, enabled: bool) -> Self {
        self.private_capture = enabled;
        self
    }

    /// Redact one captured stream. Only output that overflowed the cap is
    /// bounded, so a lossy-decoded but complete capture is never cut
    /// without a matching `NodeOutputTruncated`.
    fn finish_stream(&self, stream: &StreamCapture) -> String {
        let buf = &stream.prefix.bytes;
        let total = stream.prefix.total;
        if self.private_capture {
            if total > self.cap || !stream.is_complete() {
                return "[output omitted: incomplete capture]".to_string();
            }
            return std::str::from_utf8(buf)
                .unwrap_or("[output omitted: invalid UTF-8]")
                .to_string();
        }
        let text = String::from_utf8_lossy(buf);
        if total > self.cap {
            self.redactor.redact_capped(&text, self.cap)
        } else {
            self.redactor.redact(&text).into_owned()
        }
    }

    /// A sandboxed child starts in its declared cwd or the process's cwd.
    async fn sandboxed_command(
        &self,
        id: &str,
        spec: SandboxSpec,
        launch: Launch,
    ) -> Result<Command, NodeError> {
        let fail = |source: SandboxError| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(source),
        };
        let backend = require_prepared(self.backend.as_ref()).map_err(fail)?;
        tokio::task::spawn_blocking(move || {
            let cwd = match launch.cwd {
                Some(dir) => dir,
                None => {
                    probe_fs!(Probe::ShellCwdFallback, in Some(&spec), std::env::current_dir())?
                },
            };
            backend
                .wrap(&spec, &cwd, &launch.command, &launch.args)
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        })
        .await
        .map_err(|source| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(source),
        })?
        .map_err(|source| NodeError::Execution {
            id: id.to_string(),
            source,
        })
    }

    /// Warn and emit one `NodeOutputTruncated` for an overflowed pipe.
    async fn emit_truncation(&self, run_id: &str, id: &str, stream: &str, total: usize) {
        let cap = self.cap;
        warn!(
            node.id = %id,
            stream = stream,
            total_bytes = total,
            cap_bytes = cap,
            "shell node output truncated to cap",
        );
        self.sink
            .record(Event::NodeOutputTruncated {
                run_id: run_id.to_string(),
                node_id: id.to_string(),
                node_kind: "cmd".to_string(),
                stream: stream.to_string(),
                total_bytes: total as u64,
                cap_bytes: cap as u64,
            })
            .await;
    }
}

/// What a sandboxed child runs, and where it starts.
struct Launch {
    command: String,
    args: Vec<String>,
    cwd: Option<std::path::PathBuf>,
}

pub(crate) struct PreparedShell {
    cmd: Command,
    stdin: Option<String>,
    pub(crate) timeout: Option<std::time::Duration>,
}

#[async_trait]
impl NodeExecutor for ShellExecutor {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Shell(req) = req else {
            return Err(NodeError::Execution {
                id: id.to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "ShellExecutor received non-shell NodeRequest",
                )
                .into(),
            });
        };

        let result = self.run_shell(run_id, id, req).await?;
        let mut output = json!({
            "stdout": result.stdout,
            "stderr": result.stderr,
            "exit_code": result.exit_code,
            "signal": result.signal,
        });
        if result.timed_out {
            output["timed_out"] = json!(true);
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output,
        })
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        Self::run_shell(self, run_id, id, req).await
    }
}

impl ShellExecutor {
    /// Run a shell request, keeping captured output on exit, signal or timeout.
    ///
    /// Errors: [`NodeError::Execution`] when the command cannot be launched or captured.
    #[instrument(
        name = "execute",
        skip(self, req),
        fields(node.id = %id, node.kind = "shell", pipeline.run_id = %run_id),
    )]
    pub async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        let prepared = self.prepare(id, req).await?;
        self.run_prepared(run_id, id, prepared).await
    }

    pub(crate) async fn prepare(
        &self,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<PreparedShell, NodeError> {
        let ShellNodeRequest {
            command,
            args,
            stdin,
            env,
            timeout,
            sandbox,
            cwd,
        } = req;
        let sandboxed = sandbox.is_some();
        let mut cmd = if let Some(spec) = sandbox {
            self.sandboxed_command(id, spec, Launch { command, args, cwd })
                .await?
        } else {
            let mut plain = Command::new(&command);
            plain.args(&args);
            if let Some(dir) = &cwd {
                plain.current_dir(dir);
            }
            plain
        };

        child_env::scrub(&mut cmd, sandboxed);
        for (k, v) in &env {
            cmd.env(k, v);
        }

        Ok(PreparedShell {
            cmd,
            stdin,
            timeout,
        })
    }

    pub(crate) async fn run_prepared(
        &self,
        run_id: &str,
        id: &str,
        PreparedShell {
            mut cmd,
            stdin,
            timeout,
        }: PreparedShell,
    ) -> Result<ShellOutput, NodeError> {
        // stdin is null unless the node declares a payload, so a child
        // reading stdin cannot hang the pipeline in CI. `ChildGuard` owns
        // process-group cleanup and the output readers.
        let to_node_err = |e: std::io::Error| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(e),
        };
        let cap = self.cap;
        // Capture past the cap by the longest secret pattern so a secret
        // starting before the cap is seen whole when the stream is redacted.
        let window = cap.saturating_add(self.redactor.max_secret_len());
        let finished = ChildGuard::spawn(&mut cmd, stdin)
            .map_err(to_node_err)?
            .run_with_capture(
                window,
                timeout,
                CaptureOptions {
                    require_natural_eof: self.private_capture,
                    ..CaptureOptions::default()
                },
            )
            .await
            .map_err(to_node_err)?;
        let (status, stdout, stderr) = match finished {
            Finished::Exited(Collected {
                status,
                stdout,
                stderr,
                stdin_error,
            }) => {
                // A broken pipe is expected whenever the child exits before
                // consuming everything (e.g. `head`); the exit code tells the
                // real story.
                match stdin_error {
                    Some(err) if err.kind() == std::io::ErrorKind::BrokenPipe => {
                        warn!(node.id = %id, "child closed stdin before full payload written");
                    },
                    Some(err) => warn!(node.id = %id, error = %err, "stdin writer failed"),
                    None => {},
                }
                (Some(status), stdout, stderr)
            },
            Finished::TimedOut { stdout, stderr } => (None, stdout, stderr),
        };
        for (stream, captured) in [("stdout", &stdout), ("stderr", &stderr)] {
            let total = captured.prefix.total;
            if total > cap {
                self.emit_truncation(run_id, id, stream, total).await;
            }
        }

        let timed_out = status.is_none();
        if timed_out {
            // The runner reports the timeout while keeping the captured output.
            warn!(node.id = %id, "shell node timed out; returning captured output");
        }
        Ok(ShellOutput {
            stdout: self.finish_stream(&stdout),
            stderr: self.finish_stream(&stderr),
            exit_code: status.and_then(|status| status.code()).map(i64::from),
            signal: status.and_then(signal_from_status),
            timed_out,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
