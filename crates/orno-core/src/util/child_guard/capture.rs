//! Bounded stdout/stderr pipe capture and UTF-8 boundary trimming.

use std::collections::VecDeque;
use std::ops::Range;
use std::process::ExitStatus;

use tokio::io::AsyncReadExt;
use tokio::sync::watch;

/// Pipe drain buffer size. Fits a typical pipe buffer (64 KiB on Linux,
/// 16 KiB on macOS) so the child rarely blocks waiting for the reader.
const READ_CHUNK_BYTES: usize = 16 * 1024;

// An overlong candidate ends the proof instead of growing a line buffer.
pub(super) const MAX_VERIFIED_LINE_BYTES: usize = 1024;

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

/// Everything [`super::ChildGuard::run_capped_within`] observed about a finished child.
#[derive(Debug)]
pub(crate) struct Collected<C = Capture> {
    pub status: ExitStatus,
    pub stdout: C,
    pub stderr: C,
    /// Failure of the stdin writer, if a payload was supplied and could
    /// not be fully delivered (typically `BrokenPipe`).
    pub stdin_error: Option<std::io::Error>,
}

/// How [`super::ChildGuard::run_capped_within`] ended.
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
pub(super) struct PipeState {
    pub(super) forced_cleanup: bool,
    pub(super) stop: bool,
}

#[derive(Default)]
pub(crate) struct CaptureOptions {
    pub tail_cap: usize,
    /// Observe full stderr lines before they can be discarded.
    pub stderr_line_classifier: Option<fn(&str) -> bool>,
    /// Give readers a chance to establish their EOF before forced cleanup.
    pub require_natural_eof: bool,
}

pub(super) struct VerifiedLinePrefix {
    pub(super) accepts: fn(&str) -> bool,
    pub(super) pending: Option<Vec<u8>>,
    pub(super) end: usize,
}

impl VerifiedLinePrefix {
    pub(super) fn observe(&mut self, chunk: &[u8]) {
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
pub(super) async fn read_with_capture<R>(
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
