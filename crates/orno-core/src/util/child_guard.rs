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

use super::spill::{SpilledStream, StreamTee};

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
    /// The full stream on disk, when a [`StreamTee`] was attached and its copy held.
    pub spilled: Option<SpilledStream>,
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

/// Files that receive a copy of each output stream as it is read.
#[derive(Default)]
pub(crate) struct StreamTees {
    pub stdout: Option<StreamTee>,
    pub stderr: Option<StreamTee>,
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
        self,
        cap: usize,
        limit: Option<Duration>,
        options: CaptureOptions,
    ) -> std::io::Result<Finished<StreamCapture>> {
        self.run_with_tees(cap, limit, options, StreamTees::default())
            .await
    }

    /// [`Self::run_with_capture`], also copying each stream into its tee.
    pub(crate) async fn run_with_tees(
        mut self,
        cap: usize,
        limit: Option<Duration>,
        options: CaptureOptions,
        tees: StreamTees,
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
            ReaderSpec {
                tee: tees.stdout,
                ..ReaderSpec::new(cap, options.tail_cap)
            },
            state_rx.clone(),
        ));
        let stderr_task = tokio::spawn(read_with_capture(
            stderr,
            ReaderSpec {
                line_classifier: options.stderr_line_classifier,
                tee: tees.stderr,
                ..ReaderSpec::new(cap, options.tail_cap)
            },
            state_rx,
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

/// What one pipe reader keeps: a prefix of `cap` bytes, the last `tail_cap`
/// bytes, and optionally a copy of everything in a file.
struct ReaderSpec {
    cap: usize,
    tail_cap: usize,
    line_classifier: Option<fn(&str) -> bool>,
    tee: Option<StreamTee>,
}

impl ReaderSpec {
    fn new(cap: usize, tail_cap: usize) -> Self {
        Self {
            cap,
            tail_cap,
            line_classifier: None,
            tee: None,
        }
    }
}

/// Stream `pipe` into a buffer capped at `spec.cap` bytes, counting the rest.
/// Overflow is drained so the child never blocks on a full pipe. Stops
/// early, returning what it has, if the drain grace period expires.
async fn read_with_capture<R>(
    mut pipe: R,
    spec: ReaderSpec,
    mut state: watch::Receiver<PipeState>,
) -> std::io::Result<StreamCapture>
where
    R: AsyncReadExt + Unpin + Send,
{
    let ReaderSpec {
        cap,
        tail_cap,
        line_classifier,
        mut tee,
    } = spec;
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
        if let Some(tee) = &mut tee {
            tee.write(&scratch[..n]).await;
        }
        let take = cap.saturating_sub(bytes.len()).min(n);
        bytes.extend_from_slice(&scratch[..take]);
        if tail_cap > 0 {
            let end = &scratch[n.saturating_sub(tail_cap)..n];
            let discard = tail.len().saturating_sub(tail_cap - end.len());
            tail.drain(..discard);
            tail.extend(end);
        }
    };

    let tail = trim_capture(&mut bytes, cap, tail, total);
    let spilled = match tee {
        Some(tee) => tee.finish().await,
        None => None,
    };
    Ok(StreamCapture {
        prefix: Capture { bytes, total },
        tail,
        reached_eof,
        verified_line_prefix_end: verified.map(|prefix| prefix.end),
        spilled,
    })
}

/// Cut the prefix back to a character boundary and drop from the retained
/// tail what the prefix already holds, so the two never overlap or split a character.
fn trim_capture(bytes: &mut Vec<u8>, cap: usize, mut tail: VecDeque<u8>, total: usize) -> Vec<u8> {
    if bytes.len() == cap {
        bytes.truncate(utf8_safe_len(bytes));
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
    tail.into()
}

/// Length of `buf` with a trailing, cut-off multi-byte sequence removed.
/// Looks at most four bytes back, so a stream of stray continuation bytes
/// is left alone rather than eaten.
pub(super) fn utf8_safe_len(buf: &[u8]) -> usize {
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
pub(crate) mod test_support {
    use std::path::Path;
    use std::time::Duration;

    /// Wait for a file holding a pid to appear and parse it.
    pub(crate) async fn read_pid_file(path: &Path) -> u32 {
        for _ in 0..100 {
            if let Ok(text) = std::fs::read_to_string(path)
                && let Ok(pid) = text.trim().parse()
            {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("pid file {} never appeared", path.display());
    }

    /// True once `pid` is gone or only a zombie awaiting reaping (a
    /// container's pid 1 may never reap it).
    pub(crate) async fn wait_until_gone(pid: u32) -> bool {
        for _ in 0..60 {
            let out = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .expect("ps available");
            let stat = String::from_utf8_lossy(&out.stdout);
            if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    async fn capture(input: &[u8], cap: usize) -> Capture {
        let (_tx, rx) = watch::channel(PipeState::default());
        read_with_capture(input, ReaderSpec::new(cap, 0), rx)
            .await
            .expect("read succeeds")
            .prefix
    }

    // "a" + "é" (2 bytes) + "€" (3) + "😀" (4) + "b" = 11 bytes.
    #[rstest]
    #[case(1, "a")]
    #[case(2, "a")]
    #[case(3, "aé")]
    #[case(4, "aé")]
    #[case(5, "aé")]
    #[case(6, "aé€")]
    #[case(7, "aé€")]
    #[case(8, "aé€")]
    #[case(9, "aé€")]
    #[case(10, "aé€😀")]
    #[case(11, "aé€😀b")]
    #[tokio::test]
    async fn truncation_lands_on_a_char_boundary(#[case] cap: usize, #[case] expected: &str) {
        let text = "aé€😀b";
        let got = capture(text.as_bytes(), cap).await;
        assert_eq!(got.total, text.len(), "total counts every byte written");
        assert_eq!(
            std::str::from_utf8(&got.bytes).expect("valid UTF-8"),
            expected
        );
    }

    #[tokio::test]
    async fn stray_continuation_bytes_are_not_eaten() {
        let got = capture(&[0x80; 16], 8).await;
        assert_eq!(got.bytes.len(), 8);
    }

    #[cfg(unix)]
    #[rstest]
    #[case(false, 16, 0)]
    #[case(false, 17, 0)]
    #[case(true, 16, 0)]
    #[case(true, 17, 0)]
    #[case(false, 16, 4)]
    #[case(false, 17, 4)]
    #[case(true, 16, 4)]
    #[case(true, 17, 4)]
    #[tokio::test]
    async fn real_child_reports_exact_per_stream_boundaries(
        #[case] on_stderr: bool,
        #[case] size: usize,
        #[case] tail_cap: usize,
    ) {
        let payload = "x".repeat(size);
        let script = if on_stderr {
            "printf %s \"$1\" >&2"
        } else {
            "printf %s \"$1\""
        };
        let mut child = Command::new("/bin/sh");
        child.args(["-c", script, "fixture", &payload]);
        let Finished::Exited(done) = ChildGuard::spawn(&mut child, None)
            .unwrap()
            .run_with_capture(
                16,
                Some(Duration::from_secs(5)),
                CaptureOptions {
                    tail_cap,
                    require_natural_eof: true,
                    ..CaptureOptions::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("fixture timed out")
        };
        let (stream, other) = if on_stderr {
            (done.stderr, done.stdout)
        } else {
            (done.stdout, done.stderr)
        };
        assert!(done.status.success());
        assert!(other.is_complete());
        assert_eq!(other.prefix.total, 0);
        assert_eq!(other.gap(), 0..0);
        assert_eq!(stream.prefix.total, size);
        assert_eq!(stream.prefix.bytes, b"xxxxxxxxxxxxxxxx");
        assert!(stream.reached_eof);
        let tail_len = usize::from(size > 16 && tail_cap > 0);
        assert_eq!(stream.tail, &b"x"[..tail_len]);
        assert_eq!(stream.gap(), 16..size - tail_len);
        assert_eq!(stream.is_complete(), size == 16 || tail_cap > 0);
    }

    #[tokio::test]
    async fn retained_tail_starts_at_utf8_boundary_and_tracks_gap() {
        let (_tx, rx) = watch::channel(PipeState::default());
        let stream = read_with_capture("aé😀€z".as_bytes(), ReaderSpec::new(2, 3), rx)
            .await
            .unwrap();
        assert_eq!(stream.prefix.bytes, b"a");
        assert_eq!(stream.tail, b"z");
        assert_eq!(stream.gap(), 1..10);
        assert_eq!(stream.prefix.total, 11);
        assert!(!stream.is_complete());
    }

    #[rstest]
    #[case(b"warning\n")]
    #[case(b"progress \xff\n")]
    #[case(&[b'x'; MAX_VERIFIED_LINE_BYTES + 1])]
    fn line_prefix_proof_stops_at_first_unverified_line(#[case] unverified: &[u8]) {
        let mut prefix = VerifiedLinePrefix {
            accepts: |line| line.starts_with("progress ") || line.starts_with('x'),
            pending: Some(Vec::new()),
            end: 0,
        };
        prefix.observe(b"progress fir");
        assert_eq!(prefix.end, 0);
        prefix.observe(b"st\nprogress second\n");
        let verified_end = b"progress first\nprogress second\n".len();
        assert_eq!(prefix.end, verified_end);
        prefix.observe(unverified);
        prefix.observe(b"progress third\n");
        assert_eq!(prefix.end, verified_end);
    }

    #[cfg(unix)]
    #[rstest]
    #[case("printf complete; exec 1>&-; printf partial >&2; exec sleep 30", false)]
    #[case("printf complete >&2; exec 2>&-; printf partial; exec sleep 30", true)]
    #[tokio::test]
    async fn timeout_preserves_eof_of_pipe_closed_before_teardown(
        #[case] script: &str,
        #[case] closed_stderr: bool,
    ) {
        let mut child = Command::new("/bin/sh");
        child.args(["-c", script]);
        let Finished::TimedOut { stdout, stderr } = ChildGuard::spawn(&mut child, None)
            .unwrap()
            .run_with_capture(
                16,
                Some(Duration::from_secs(1)),
                CaptureOptions {
                    require_natural_eof: true,
                    ..CaptureOptions::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("fixture exited before the deadline")
        };
        let (closed, open) = if closed_stderr {
            (stderr, stdout)
        } else {
            (stdout, stderr)
        };
        assert_eq!(closed.prefix.bytes, b"complete");
        assert_eq!(closed.gap(), 8..8);
        assert!(closed.is_complete());
        assert_eq!(open.prefix.bytes, b"partial");
        assert_eq!(open.gap(), 7..7);
        assert!(!open.reached_eof);
        assert!(!open.is_complete());
    }

    #[tokio::test]
    async fn forced_drain_stop_is_incomplete_without_a_known_gap() {
        let (mut producer, reader) = tokio::io::duplex(32);
        producer.write_all(b"prefix").await.unwrap();
        let (_tx, rx) = watch::channel(PipeState {
            stop: true,
            ..PipeState::default()
        });
        let stream = read_with_capture(reader, ReaderSpec::new(16, 0), rx)
            .await
            .unwrap();
        assert_eq!(stream.prefix.bytes, b"prefix");
        assert_eq!(stream.prefix.total, 6);
        assert_eq!(stream.gap(), 6..6);
        assert!(!stream.reached_eof);
        assert!(!stream.is_complete());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn leader_exit_preserves_only_eof_observed_before_group_cleanup() {
        let mut child = Command::new("/bin/sh");
        child.args([
            "-c",
            "printf complete >&2; exec 2>&-; printf partial; sleep 30 &",
        ]);
        let Finished::Exited(done) = ChildGuard::spawn(&mut child, None)
            .unwrap()
            .run_with_capture(
                16,
                Some(Duration::from_secs(5)),
                CaptureOptions {
                    require_natural_eof: true,
                    ..CaptureOptions::default()
                },
            )
            .await
            .unwrap()
        else {
            panic!("fixture leader timed out");
        };
        assert!(done.status.success());
        assert_eq!(done.stderr.prefix.bytes, b"complete");
        assert!(done.stderr.is_complete());
        assert_eq!(done.stdout.prefix.bytes, b"partial");
        assert!(done.stdout.gap().is_empty());
        assert!(!done.stdout.is_complete());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forced_drain_preserves_a_reader_joined_before_its_sibling() {
        let mut child = Command::new("/bin/sh");
        child.args(["-c", "exit 0"]);
        let mut guard = ChildGuard::spawn(&mut child, None).unwrap();
        let (mut producer, reader) = tokio::io::duplex(32);
        producer.write_all(b"prefix").await.unwrap();
        let (state_tx, state_rx) = watch::channel(PipeState::default());
        let stdout_task = tokio::spawn(read_with_capture(
            b"complete".as_slice(),
            ReaderSpec::new(16, 0),
            state_rx.clone(),
        ));
        let stderr_task = tokio::spawn(read_with_capture(reader, ReaderSpec::new(16, 0), state_rx));
        // The synthetic writer survives group cleanup and forces the drain timeout.
        let (_, (stdout, stderr)) = guard
            .wait_and_drain(None, false, &state_tx, async {
                tokio::join!(stdout_task, stderr_task)
            })
            .await
            .unwrap();
        drop(producer);

        let stdout = join_reader(stdout, "stdout").unwrap();
        let stderr = join_reader(stderr, "stderr").unwrap();
        assert_eq!(stdout.prefix.bytes, b"complete");
        assert!(stdout.is_complete());
        assert_eq!(stderr.prefix.bytes, b"prefix");
        assert!(!stderr.is_complete());
    }
}
