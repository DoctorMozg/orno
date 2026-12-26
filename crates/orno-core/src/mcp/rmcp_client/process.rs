//! Stdio MCP server process lifecycle, process-group teardown, and stderr forwarding.

use std::process::Stdio;
use std::time::Duration;

#[cfg(unix)]
use process_wrap::tokio::ProcessGroup;
use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop};
use rmcp::ServiceExt as _;
use rmcp::service::{RoleClient, RunningService};
use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::task::JoinHandle;

use crate::error::McpError;

use super::config::{StderrPolicy, StdioConfig};

/// How long a stdio server may take to exit on its own once its stdin
/// closes, and again after `SIGTERM`, before its group gets `SIGKILL`.
const STDIO_EXIT_GRACE: Duration = Duration::from_secs(1);
const STDERR_DRAIN_GRACE: Duration = Duration::from_millis(250);
const STDERR_PREFIX_BYTES: usize = 4096;

/// A stdio server process, led by itself as a process group on Unix.
///
/// The leader stays unreaped until its group has been killed: reaping frees
/// its pid, and a group kill after that could hit whoever reuses the number.
/// Dropping it without [`stop`](Self::stop) kills the group at once.
#[derive(Debug)]
pub(super) struct ServerProcess {
    child: Option<Box<dyn ChildWrapper>>,
    stderr: Option<StderrReader>,
}

impl ServerProcess {
    /// Give the server [`STDIO_EXIT_GRACE`] to exit on its own, then again
    /// after `SIGTERM`, then `SIGKILL` the group and reap the leader.
    pub(super) async fn stop(mut self, server: &str) {
        let Some(child) = self.child.as_mut() else {
            return;
        };
        if !exited_within(child.as_mut(), STDIO_EXIT_GRACE).await {
            terminate(child.as_ref(), server);
            exited_within(child.as_mut(), STDIO_EXIT_GRACE).await;
        }
        // Even after a clean exit the leader's reparented helpers
        // (`npx` -> `node`) are still in the group; this is what stops them.
        if let Err(e) = child.start_kill() {
            tracing::event!(
                target: "orno_core::mcp::rmcp_client",
                tracing::Level::DEBUG,
                mcp.server = %server,
                error = %e,
                "killing mcp server group failed"
            );
        }
        match tokio::time::timeout(STDIO_EXIT_GRACE, child.wait()).await {
            Ok(Ok(status)) => tracing::event!(
                target: "orno_core::mcp::rmcp_client",
                tracing::Level::DEBUG,
                mcp.server = %server,
                %status,
                "mcp server reaped"
            ),
            Ok(Err(e)) => {
                tracing::event!(
                    target: "orno_core::mcp::rmcp_client",
                    tracing::Level::WARN,
                    mcp.server = %server,
                    error = %e,
                    "reaping mcp server failed"
                );
            },
            Err(_) => tracing::event!(
                target: "orno_core::mcp::rmcp_client",
                tracing::Level::WARN,
                mcp.server = %server,
                "mcp server not reaped after SIGKILL"
            ),
        }
        self.child = None;
        if let Some(stderr) = self.stderr.take() {
            stderr.join().await;
        }
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        // Still unreaped here, so the group id cannot have been reused.
        if let Some(child) = self.child.as_mut()
            && let Err(e) = child.start_kill()
        {
            tracing::debug!(
                target: "orno_core::mcp::rmcp_client",
                error = %e,
                "killing mcp server group on drop failed"
            );
        }
    }
}

/// Poll until the leader has exited or `limit` passes, without reaping it.
async fn exited_within(child: &mut dyn ChildWrapper, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if has_exited(child) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Reports an exit without reaping. Where that is impossible (no `waitid`)
/// the grace period is skipped.
#[cfg(unix)]
fn has_exited(child: &mut dyn ChildWrapper) -> bool {
    use rustix::process::Pid;
    child
        .id()
        .and_then(|raw| i32::try_from(raw).ok())
        .and_then(Pid::from_raw)
        .and_then(crate::util::process_group::exited_unreaped)
        .unwrap_or(true)
}

/// No process groups to kill off Unix, so reaping early is harmless.
#[cfg(not(unix))]
fn has_exited(child: &mut dyn ChildWrapper) -> bool {
    child.try_wait().map_or(true, |status| status.is_some())
}

#[cfg(unix)]
fn terminate(child: &dyn ChildWrapper, server: &str) {
    use rustix::process::Signal;
    if let Err(e) = child.signal(Signal::TERM.as_raw()) {
        tracing::event!(
            target: "orno_core::mcp::rmcp_client",
            tracing::Level::DEBUG,
            mcp.server = %server,
            error = %e,
            "SIGTERM to mcp server group failed"
        );
    }
}

#[cfg(not(unix))]
fn terminate(_child: &dyn ChildWrapper, _server: &str) {}

/// Spawn the server as a process-group leader and complete the handshake.
/// On a handshake failure the returned process is dropped here, so the
/// server and its helpers die with the error.
pub(super) async fn spawn_stdio_client(
    server_name: &str,
    cfg: &StdioConfig,
) -> Result<(RunningService<RoleClient, ()>, ServerProcess), McpError> {
    if cfg.command.is_empty() {
        return Err(McpError::SpawnFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other("command vector is empty")),
        });
    }

    let mut wrap = CommandWrap::from(server_command(cfg));
    #[cfg(unix)]
    wrap.wrap(ProcessGroup::leader());
    wrap.wrap(KillOnDrop);
    let mut child = wrap.spawn().map_err(|e| McpError::SpawnFailed {
        server: server_name.to_string(),
        source: Box::new(e),
    })?;
    tracing::event!(
        target: "orno_core::mcp::rmcp_client",
        tracing::Level::DEBUG,
        process.pid = ?child.id(),
        "spawned mcp server as process-group leader"
    );
    let (stdin, stdout, stderr) = (
        child.stdin().take(),
        child.stdout().take(),
        child.stderr().take(),
    );
    let process = ServerProcess {
        child: Some(child),
        stderr: stderr.map(|stderr| {
            StderrReader(tokio::spawn(forward_stderr(
                server_name.to_string(),
                stderr,
                cfg.stderr_policy.clone(),
            )))
        }),
    };
    let (Some(stdin), Some(stdout)) = (stdin, stdout) else {
        return Err(McpError::SpawnFailed {
            server: server_name.to_string(),
            source: Box::new(std::io::Error::other(
                "server stdio pipes were not captured",
            )),
        });
    };

    let service =
        ().serve((stdout, stdin))
            .await
            .map_err(|e| McpError::HandshakeFailed {
                server: server_name.to_string(),
                source: Box::new(e),
            })?;

    Ok((service, process))
}

/// The server command with a scrubbed env and every stdio stream piped.
fn server_command(cfg: &StdioConfig) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(&cfg.command[0]);
    if cfg.command.len() > 1 {
        cmd.args(&cfg.command[1..]);
    }
    // Hard-isolate the child env from the parent's: the parent process
    // may carry secrets, build-artifact paths, or test harness state that
    // an MCP server has no business reading. Strip everything, then
    // re-introduce only the keys the operator declared in
    // `mcp_servers.<name>.env`. `PATH` is the one mandatory exception —
    // without it the kernel cannot resolve a bare command name like
    // `npx` or `uvx`, which is how every reference MCP server ships.
    cmd.env_clear();
    if let Ok(path_val) = std::env::var("PATH") {
        cmd.env("PATH", path_val);
    }
    for (k, v) in &cfg.env {
        cmd.env(k, v);
    }
    // stderr must not reach orno's own stderr (tracing JSON only), so pipe it
    // into debug logs; it can carry secrets, hence debug level.
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

#[derive(Debug)]
pub(super) struct StderrReader(pub(super) JoinHandle<()>);

impl StderrReader {
    pub(super) async fn join(mut self) {
        if tokio::time::timeout(STDERR_DRAIN_GRACE, &mut self.0)
            .await
            .is_err()
        {
            self.0.abort();
            drop((&mut self.0).await);
        }
    }
}

impl Drop for StderrReader {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn forward_stderr(server: String, stderr: tokio::process::ChildStderr, policy: StderrPolicy) {
    let mut reader = BufReader::new(stderr);
    let mut prefix = Vec::new();
    let mut bytes = 0usize;
    loop {
        let buffer = match reader.fill_buf().await {
            Ok(buffer) => buffer,
            Err(error) => {
                tracing::event!(
                    target: "orno_core::mcp::rmcp_client",
                    tracing::Level::DEBUG,
                    mcp.server = %server,
                    error.kind = ?error.kind(),
                    "mcp stderr read failed"
                );
                break;
            },
        };
        if buffer.is_empty() {
            if bytes > 0 {
                log_stderr_line(&server, &policy, &prefix, bytes, false);
            }
            break;
        }
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let length = newline.unwrap_or(buffer.len());
        if !policy.metadata_only {
            let keep = length.min(STDERR_PREFIX_BYTES - prefix.len());
            prefix.extend_from_slice(&buffer[..keep]);
        }
        let consumed = length + usize::from(newline.is_some());
        bytes = bytes.saturating_add(consumed);
        reader.consume(consumed);
        if newline.is_some() {
            log_stderr_line(&server, &policy, &prefix, bytes, true);
            prefix.clear();
            bytes = 0;
        }
    }
}

fn log_stderr_line(
    server: &str,
    policy: &StderrPolicy,
    prefix: &[u8],
    bytes: usize,
    newline: bool,
) {
    let truncated = bytes - usize::from(newline) > prefix.len();
    // A clipped secret can evade matching against the full value.
    if policy.metadata_only || (truncated && policy.redactor.as_ref().is_some_and(|r| !r.is_noop()))
    {
        tracing::event!(
            target: "orno_core::mcp::rmcp_client",
            tracing::Level::DEBUG,
            mcp.server = %server,
            stderr.bytes = bytes,
            "mcp server stderr"
        );
        return;
    }
    let prefix = if newline && !truncated {
        prefix.strip_suffix(b"\r").unwrap_or(prefix)
    } else {
        prefix
    };
    let line = String::from_utf8_lossy(prefix);
    let line = policy.redactor.as_ref().map_or_else(
        || std::borrow::Cow::Borrowed(line.as_ref()),
        |redactor| redactor.redact(&line),
    );
    tracing::event!(
        target: "orno_core::mcp::rmcp_client",
        tracing::Level::DEBUG,
        mcp.server = %server,
        stderr.bytes = bytes,
        stderr.truncated = truncated,
        %line,
        "mcp server stderr"
    );
}
