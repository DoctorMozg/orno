//! SDK stdout queue state, frame batches, and background `orno-sdk-stdout` writer loop.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::Instant;

use super::super::stdout_frame::StdoutFrame;

/// Queued-but-unwritten byte cap for SDK stdout (64 MiB).
pub(in crate::commands::run) const SDK_OUT_MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;

// Reserve event capacity separately so live bridge frames can join a busy FIFO.
pub(super) const EVENT_CAPACITY: usize = 256;

/// How a shutdown ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::commands::run) enum Drain {
    /// Every queued line was written.
    Clean,
    /// The stream was dropped or the writer exited without reporting completion.
    Broken,
    /// The writer was still busy when the grace ran out.
    TimedOut,
}

pub(super) struct OutQueue {
    pub(super) buf: VecDeque<QueuedFrames>,
    pub(super) closed_clean: bool,
    pub(super) broken: bool,
    pub(super) writer_alive: bool,
}

#[cfg(test)]
impl OutQueue {
    pub(super) fn is_some(&self) -> bool {
        !self.closed_clean
    }
}

/// What the writer thread shares with the producers.
pub(super) struct WriterState {
    pub(super) queued_bytes: AtomicUsize,
    pub(super) broken: watch::Sender<bool>,
    pub(super) deadline: OnceLock<Instant>,
    pub(super) shutdown_deadline: watch::Sender<Option<Instant>>,
    pub(super) event_capacity: Arc<Semaphore>,
}

pub(super) struct QueuedFrame {
    pub(super) frame: StdoutFrame,
    pub(super) _event: Option<OwnedSemaphorePermit>,
    pub(super) written: Option<oneshot::Sender<io::Result<bool>>>,
}

pub(super) type WriteReceipt = oneshot::Receiver<io::Result<bool>>;

pub(in crate::commands::run) struct SettlementFrames {
    pub(in crate::commands::run) event: StdoutFrame,
    pub(in crate::commands::run) tail: Option<StdoutFrame>,
    pub(in crate::commands::run) reply: Option<StdoutFrame>,
}

pub(in crate::commands::run) struct SettlementAdmission {
    pub(in crate::commands::run) permit: OwnedSemaphorePermit,
    pub(in crate::commands::run) frames: SettlementFrames,
}

pub(super) enum QueuedFrames {
    Single(QueuedFrame),
    Settlement(Box<[Option<QueuedFrame>; 3]>),
}

impl QueuedFrames {
    pub(super) fn total_bytes(&self) -> Option<usize> {
        match self {
            Self::Single(queued) => Some(queued.frame.len()),
            Self::Settlement(frames) => frames
                .iter()
                .flatten()
                .map(|queued| queued.frame.len())
                .try_fold(0usize, usize::checked_add),
        }
    }

    pub(super) fn into_frames(self) -> [Option<QueuedFrame>; 3] {
        match self {
            Self::Single(queued) => [Some(queued), None, None],
            Self::Settlement(frames) => *frames,
        }
    }
}

impl WriterState {
    pub(super) fn is_broken(&self) -> bool {
        *self.broken.borrow()
    }

    /// Sets the broken latch; true only for the call that set it.
    pub(super) fn latch(&self) -> bool {
        let first = self
            .broken
            .send_if_modified(|broken| !std::mem::replace(broken, true));
        self.event_capacity.close();
        first
    }

    pub(super) fn release(&self, bytes: usize) {
        self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Centralizes every `broken = true` transition under `SdkOut.lines`.
/// Returns `true` only on the first transition to broken.
pub(super) fn mark_broken_locked(
    queue: &mut OutQueue,
    state: &WriterState,
    condvar: &Condvar,
) -> bool {
    let was_broken = queue.broken;
    queue.broken = true;
    let mut released = 0usize;
    while let Some(batch) = queue.buf.pop_front() {
        for queued in batch.into_frames().into_iter().flatten() {
            released += queued.frame.len();
            if let Some(receipt) = queued.written {
                drop(receipt.send(Err(io::ErrorKind::BrokenPipe.into())));
            }
        }
    }
    if released > 0 {
        state.release(released);
    }
    let first = state.latch();
    condvar.notify_all();
    !was_broken && first
}

pub(super) struct WriterExitGuard<'a> {
    pub(super) lines: Option<&'a Mutex<OutQueue>>,
    pub(super) condvar: &'a Condvar,
    pub(super) state: &'a WriterState,
}

impl Drop for WriterExitGuard<'_> {
    fn drop(&mut self) {
        if let Some(lines) = self.lines.take() {
            let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
            queue.writer_alive = false;
            mark_broken_locked(&mut queue, self.state, self.condvar);
        }
    }
}

pub(super) fn write_lines<W: Write>(
    mut writer: W,
    lines: &Mutex<OutQueue>,
    condvar: &Condvar,
    state: &WriterState,
) {
    loop {
        let batch = {
            let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
            while queue.buf.is_empty() && !queue.closed_clean && !queue.broken {
                queue = condvar.wait(queue).unwrap_or_else(PoisonError::into_inner);
            }
            if queue.broken || (queue.closed_clean && queue.buf.is_empty()) {
                queue.writer_alive = false;
                condvar.notify_all();
                return;
            }
            queue.buf.pop_front()
        };
        let Some(batch) = batch else {
            continue;
        };
        write_batch(&mut writer, batch, lines, condvar, state);
    }
}

fn write_batch<W: Write>(
    writer: &mut W,
    batch: QueuedFrames,
    lines: &Mutex<OutQueue>,
    condvar: &Condvar,
    state: &WriterState,
) {
    for QueuedFrame {
        frame,
        _event,
        written,
    } in batch.into_frames().into_iter().flatten()
    {
        let result = if state.is_broken() {
            Err(io::ErrorKind::BrokenPipe.into())
        } else {
            frame
                .write_to(writer, &state.deadline, thread::sleep)
                .and_then(|wrote| {
                    if wrote {
                        // The platform stdout handles are unbuffered.
                        writer.flush()?;
                    }
                    Ok(wrote)
                })
        };
        if let Err(error) = &result {
            let first = {
                let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
                mark_broken_locked(&mut queue, state, condvar)
            };
            if first {
                let diagnostic = if error.kind() == io::ErrorKind::TimedOut {
                    "SDK stdout drain timed out"
                } else {
                    "writing SDK stdout failed; dropping the rest of the stream"
                };
                tracing::warn!(target: "orno::commands::run::sdk_out", %error, message = diagnostic);
            }
        }
        state.release(frame.len());
        if let Some(receipt) = written {
            drop(receipt.send(result));
        }
    }
}
