//! Child supervision shared by shell calls and the `Bash` tool.
//!
//! Dropping a `tokio` child only kills the direct process, so a
//! grandchild keeps running and keeps the inherited pipes open. The
//! guard runs the child as a process-group leader (Unix) and SIGKILLs the
//! whole group when the child exits or the guard is dropped (timeout,
//! cancellation), and aborts its reader/writer tasks. The leader is reaped
//! only after that kill, so its pid cannot be reused by the time it lands.

use std::collections::VecDeque;
use std::future::Future;
use std::ops::Range;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tracing::warn;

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

/// Pipe drain buffer size. Fits a typical pipe buffer (64 KiB on Linux,
/// 16 KiB on macOS) so the child rarely blocks waiting for the reader.
const READ_CHUNK_BYTES: usize = 16 * 1024;

// An overlong candidate ends the proof instead of growing a line buffer.
const MAX_VERIFIED_LINE_BYTES: usize = 1024;

/// Bound both the natural drain and the final drain after group cleanup.
const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(500);

/// Bytes captured from one pipe plus the total the child wrote.
#[derive(Debug)]
pub(crate) struct Capture {
    pub bytes: Vec<u8>,
    pub total: usize,
}

/// Bounded raw streams and their byte offsets, before lossy decoding.
#[derive(Debug)]
pub(crate) struct StreamCapture {
    pub prefix: Capture,
    pub tail: Vec<u8>,
    /// Whether the reader observed EOF. A verified capture excludes EOF
    /// after cleanup, while a legacy capture excludes EOF after timeouts.
    pub reached_eof: bool,
    /// End of the initial run of complete lines accepted by the opt-in classifier.
    pub verified_line_prefix_end: Option<usize>,
}

impl StreamCapture {
    /// Byte range missing between the retained prefix and suffix.
    pub(crate) fn gap(&self) -> Range<usize> {
        self.prefix.bytes.len()..self.prefix.total - self.tail.len()
    }

    pub(crate) fn is_complete(&self) -> bool {
        self.reached_eof && self.gap().is_empty()
    }
}

/// Everything [`ChildGuard::run_capped_within`] observed about a finished child.
#[derive(Debug)]
pub(crate) struct Collected<C = Capture> {
    pub status: ExitStatus,
    pub stdout: C,
    pub stderr: C,
    /// Failure of the stdin writer, if a payload was supplied and could
    /// not be fully delivered (typically `BrokenPipe`).
    pub stdin_error: Option<std::io::Error>,
}

/// How [`ChildGuard::run_capped_within`] ended.
#[derive(Debug)]
pub(crate) enum Finished<C = Capture> {
    Exited(Collected<C>),
    /// The time limit hit first; the output is the prefix captured so far.
    TimedOut {
        stdout: C,
        stderr: C,
    },
}

#[derive(Default)]
struct PipeState {
    forced_cleanup: bool,
    stop: bool,
}

#[derive(Default)]
pub(crate) struct CaptureOptions {
    pub tail_cap: usize,
    /// Observe full stderr lines before they can be discarded.
    pub stderr_line_classifier: Option<fn(&str) -> bool>,
    /// Give readers a chance to establish their EOF before forced cleanup.
    pub require_natural_eof: bool,
}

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

struct VerifiedLinePrefix {
    accepts: fn(&str) -> bool,
    pending: Option<Vec<u8>>,
    end: usize,
}

impl VerifiedLinePrefix {
    fn observe(&mut self, chunk: &[u8]) {
        let Some(pending) = &mut self.pending else {
            return;
        };
        for fragment in chunk.split_inclusive(|&byte| byte == b'\n') {
            let complete = fragment.ends_with(b"\n");
            let line = fragment.strip_suffix(b"\n").unwrap_or(fragment);
            if pending.len() + line.len() > MAX_VERIFIED_LINE_BYTES {
                self.pending = None;
                return;
            }
            if !complete {
                pending.extend_from_slice(line);
                return;
            }
            let line = if pending.is_empty() {
                line
            } else {
                pending.extend_from_slice(line);
                pending.as_slice()
            };
            if !std::str::from_utf8(line).is_ok_and(self.accepts) {
                self.pending = None;
                return;
            }
            self.end += line.len() + 1;
            pending.clear();
        }
    }
}

/// Stream `pipe` into a buffer capped at `cap` bytes, counting the rest.
/// Overflow is drained so the child never blocks on a full pipe. Stops
/// early, returning what it has, if the drain grace period expires.
async fn read_with_capture<R>(
    mut pipe: R,
    cap: usize,
    tail_cap: usize,
    mut state: watch::Receiver<PipeState>,
    line_classifier: Option<fn(&str) -> bool>,
) -> std::io::Result<StreamCapture>
where
    R: AsyncReadExt + Unpin + Send,
{
    let mut bytes: Vec<u8> = Vec::with_capacity(cap.min(READ_CHUNK_BYTES));
    let mut tail = VecDeque::new();
    let mut total: usize = 0;
    let mut scratch = vec![0u8; READ_CHUNK_BYTES];
    let mut verified = line_classifier.map(|accepts| VerifiedLinePrefix {
        accepts,
        pending: Some(Vec::new()),
        end: 0,
    });

    let reached_eof = loop {
        let n = tokio::select! {
            biased;
            read = pipe.read(&mut scratch) => read?,
            _ = state.wait_for(|state| state.stop) => break false,
        };
        if n == 0 {
            break !state.borrow().forced_cleanup;
        }
        if let Some(verified) = &mut verified {
            verified.observe(&scratch[..n]);
        }
        total += n;
        let take = cap.saturating_sub(bytes.len()).min(n);
        bytes.extend_from_slice(&scratch[..take]);
        if tail_cap > 0 {
            let end = &scratch[n.saturating_sub(tail_cap)..n];
            let discard = tail.len().saturating_sub(tail_cap - end.len());
            tail.drain(..discard);
            tail.extend(end);
        }
    };

    if bytes.len() == cap {
        bytes.truncate(utf8_safe_len(&bytes));
    }
    let tail_start = total - tail.len();
    let overlap = bytes.len().saturating_sub(tail_start);
    tail.drain(..overlap.min(tail.len()));
    if tail_start > bytes.len() {
        // A valid scalar can have at most three continuation bytes at the cut.
        let continuation = tail
            .iter()
            .take(3)
            .take_while(|&&b| b & 0xC0 == 0x80)
            .count();
        tail.drain(..continuation);
    }
    Ok(StreamCapture {
        prefix: Capture { bytes, total },
        tail: tail.into(),
        reached_eof,
        verified_line_prefix_end: verified.map(|prefix| prefix.end),
    })
}

/// Length of `buf` with a trailing, cut-off multi-byte sequence removed.
/// Looks at most four bytes back, so a stream of stray continuation bytes
/// is left alone rather than eaten.
pub(crate) fn utf8_safe_len(buf: &[u8]) -> usize {
    let n = buf.len();
    for back in 1..=n.min(4) {
        let byte = buf[n - back];
        if byte & 0b1100_0000 == 0b1000_0000 {
            continue;
        }
        let needed = match byte {
            0xC0..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF7 => 4,
            _ => 1,
        };
        return if needed > back { n - back } else { n };
    }
    n
}

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(test)]
mod tests;
