//! Child supervision shared by shell calls and the `Bash` tool.
//!
//! Dropping a `tokio` child only kills the direct process, so a
//! grandchild keeps running and keeps the inherited pipes open. The
//! guard runs the child as a process-group leader (Unix) and SIGKILLs the
//! whole group when the child exits or the guard is dropped (timeout,
//! cancellation), and aborts its reader/writer tasks. The leader is reaped
//! only after that kill, so its pid cannot be reused by the time it lands.

mod capture;

use std::future::Future;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tracing::warn;

pub(crate) use capture::{CaptureOptions, Collected, Finished, StreamCapture, utf8_safe_len};
use capture::{PipeState, read_with_capture};

/// The terminating signal, when the platform reports one.
#[cfg(unix)]
pub(crate) fn signal_from_status(status: ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal()
}

#[cfg(not(unix))]
pub(crate) fn signal_from_status(_status: ExitStatus) -> Option<i32> {
    None
}

/// Bound both the natural drain and the final drain after group cleanup.
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(500);

/// Owns a spawned child and its I/O tasks; see the module docs.
pub(crate) struct ChildGuard {
    child: Child,
    stdin_payload: Option<String>,
    tasks: Vec<AbortHandle>,
    /// `None` once the leader is reaped, after which a group kill is unsafe.
    #[cfg(unix)]
    pgid: Option<rustix::process::Pid>,
}

impl ChildGuard {
    /// Spawn `cmd` with piped stdout/stderr, a piped stdin when
    /// `stdin_payload` is `Some` (null otherwise), and its own process
    /// group on Unix.
    pub(crate) fn spawn(cmd: &mut Command, stdin_payload: Option<String>) -> std::io::Result<Self> {
        cmd.stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(if stdin_payload.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        let child = cmd.spawn()?;
        #[cfg(unix)]
        let pgid = child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .and_then(rustix::process::Pid::from_raw);
        Ok(Self {
            child,
            stdin_payload,
            tasks: Vec::new(),
            #[cfg(unix)]
            pgid,
        })
    }

    /// Drive the child to completion, capturing at most `cap` bytes per
    /// output stream. With a `limit`, the process group is killed once it
    /// elapses and the prefix captured so far comes back. Dropping the
    /// returned future kills the process group.
    pub(crate) async fn run_capped_within(
        self,
        cap: usize,
        limit: Option<Duration>,
    ) -> std::io::Result<Finished> {
        Ok(
            match self
                .run_with_capture(cap, limit, CaptureOptions::default())
                .await?
            {
                Finished::Exited(done) => Finished::Exited(Collected {
                    status: done.status,
                    stdout: done.stdout.prefix,
                    stderr: done.stderr.prefix,
                    stdin_error: done.stdin_error,
                }),
                Finished::TimedOut { stdout, stderr } => Finished::TimedOut {
                    stdout: stdout.prefix,
                    stderr: stderr.prefix,
                },
            },
        )
    }

    /// Keep the legacy prefix, plus any requested tail and per-pipe EOF evidence.
    pub(crate) async fn run_with_capture(
        mut self,
        cap: usize,
        limit: Option<Duration>,
        options: CaptureOptions,
    ) -> std::io::Result<Finished<StreamCapture>> {
        let (state_tx, state_rx) = watch::channel(PipeState::default());

        // Written from its own task so a child that fills its stdout pipe
        // before consuming stdin cannot deadlock against us.
        let writer = self.stdin_payload.take().map(|payload| {
            let mut stdin = self.child.stdin.take().expect("stdin was piped");
            let handle = tokio::spawn(async move {
                let res = stdin.write_all(payload.as_bytes()).await;
                drop(stdin.shutdown().await);
                res
            });
            self.tasks.push(handle.abort_handle());
            handle
        });

        let stdout = self.child.stdout.take().expect("stdout was piped");
        let stderr = self.child.stderr.take().expect("stderr was piped");
        let stdout_task = tokio::spawn(read_with_capture(
            stdout,
            cap,
            options.tail_cap,
            state_rx.clone(),
            None,
        ));
        let stderr_task = tokio::spawn(read_with_capture(
            stderr,
            cap,
            options.tail_cap,
            state_rx,
            options.stderr_line_classifier,
        ));
        self.tasks.push(stdout_task.abort_handle());
        self.tasks.push(stderr_task.abort_handle());

        let readers = async { tokio::join!(stdout_task, stderr_task) };
        let (status, (stdout, stderr)) = self
            .wait_and_drain(limit, options.require_natural_eof, &state_tx, readers)
            .await?;
        let stdout = join_reader(stdout, "stdout")?;
        let stderr = join_reader(stderr, "stderr")?;
        let stdin_error = writer_outcome(writer).await;

        let Some(status) = status else {
            return Ok(Finished::TimedOut { stdout, stderr });
        };
        Ok(Finished::Exited(Collected {
            status,
            stdout,
            stderr,
            stdin_error,
        }))
    }

    async fn wait_and_drain<R>(
        &mut self,
        limit: Option<Duration>,
        require_natural_eof: bool,
        state_tx: &watch::Sender<PipeState>,
        readers: impl Future<Output = R>,
    ) -> std::io::Result<(Option<ExitStatus>, R)> {
        let leader_exit = if let Some(limit) = limit {
            tokio::time::timeout(limit, self.leader_exit()).await.ok()
        } else {
            Some(self.leader_exit().await)
        };
        let timed_out = leader_exit.is_none();
        // Keep the join alive across grace periods so a completed reader is
        // never joined a second time while its sibling is still open.
        tokio::pin!(readers);
        let natural = if require_natural_eof && leader_exit == Some(true) {
            tokio::time::timeout(PIPE_DRAIN_GRACE, &mut readers)
                .await
                .ok()
        } else {
            None
        };
        if timed_out || (require_natural_eof && natural.is_none()) {
            // EOF caused by killing a writer cannot prove its output was complete.
            state_tx.send_modify(|state| state.forced_cleanup = true);
        }
        if timed_out {
            self.child.start_kill()?;
        }
        self.kill_group();
        let status = self.child.wait().await;
        #[cfg(unix)]
        {
            self.pgid = None;
        }

        let captures = if let Some(pair) = natural {
            pair
        } else if let Ok(pair) = tokio::time::timeout(PIPE_DRAIN_GRACE, &mut readers).await {
            pair
        } else {
            warn!("child pipes still open after exit; returning captured prefix");
            // Readers hand back what they hold instead of being aborted.
            state_tx.send_modify(|state| state.stop = true);
            readers.await
        };
        Ok((if timed_out { None } else { Some(status?) }, captures))
    }

    /// Wait for the leader to exit. Return whether it can safely stay in
    /// the exited state for a natural drain before signaling its group.
    async fn leader_exit(&mut self) -> bool {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid
            && super::process_group::wait_exited_unreaped(pgid).await
        {
            return true;
        }
        // Without `waitid` the exit can only be seen by reaping, and the
        // reap error, if any, resurfaces from the `wait` that follows.
        drop(self.child.wait().await);
        !cfg!(unix)
    }

    #[cfg(unix)]
    fn kill_group(&self) {
        if let Some(pgid) = self.pgid {
            super::process_group::kill_process_group(pgid);
        }
    }

    #[cfg(not(unix))]
    #[expect(
        clippy::unused_self,
        reason = "no process groups off Unix; kill_on_drop covers the leader"
    )]
    fn kill_group(&self) {}
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.kill_group();
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// How the stdin writer ended, waiting briefly for it and aborting a
/// writer stuck on a child that never reads.
async fn writer_outcome(
    writer: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
) -> Option<std::io::Error> {
    let mut handle = writer?;
    match tokio::time::timeout(PIPE_DRAIN_GRACE, &mut handle).await {
        Ok(Ok(Ok(()))) => None,
        Ok(Ok(Err(e))) => Some(e),
        Ok(Err(join_err)) => Some(std::io::Error::other(format!(
            "stdin writer task failed: {join_err}"
        ))),
        Err(_) => {
            handle.abort();
            None
        },
    }
}

fn join_reader(
    joined: Result<std::io::Result<StreamCapture>, tokio::task::JoinError>,
    stream: &str,
) -> std::io::Result<StreamCapture> {
    joined.map_err(|e| std::io::Error::other(format!("{stream} reader task failed: {e}")))?
}

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(test)]
mod tests;
