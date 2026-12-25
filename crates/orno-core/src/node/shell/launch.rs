//! Process preparation, sandbox wrapping, and bounded stream capture for `ShellExecutor`.

use tokio::process::Command;
use tracing::instrument;

use crate::error::{NodeError, SandboxError};
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxSpec, probe_fs, require_prepared};
use crate::util::child_env;
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, signal_from_status,
};

use super::super::ShellNodeRequest;
use super::{ShellExecutor, ShellOutput};

macro_rules! shell_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::node::shell", tracing::Level::WARN, $($tt)*)
    };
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

impl ShellExecutor {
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

    /// Run a shell request, keeping captured output on exit, signal or timeout.
    ///
    /// Errors: [`NodeError::Execution`] when the command cannot be launched or captured.
    #[instrument(
        target = "orno_core::node::shell",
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
                        shell_warn!(node.id = %id, "child closed stdin before full payload written");
                    },
                    Some(err) => shell_warn!(node.id = %id, error = %err, "stdin writer failed"),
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
            shell_warn!(node.id = %id, "shell node timed out; returning captured output");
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
