//! SDK stdout: one ordered, byte-capped queue of frames drained by the `orno-sdk-stdout` thread.

mod admission;
mod drain;
mod writer;

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::Instant;

use super::sdk::{StdoutFrame, open_stdout};
pub(super) use drain::DrainGuard;
use writer::{WriterExitGuard, write_lines};

/// Queued-but-unwritten byte cap for SDK stdout (64 MiB).
pub(super) const SDK_OUT_MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
/// How long shutdown waits for the writer to drain (5 s).
pub(super) const STDOUT_DRAIN_GRACE: Duration = Duration::from_secs(5);

// Reserve event capacity separately so live bridge frames can join a busy FIFO.
const EVENT_CAPACITY: usize = 256;

/// How a shutdown ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Drain {
    /// Every queued line was written.
    Clean,
    /// The stream was dropped or the writer exited without reporting completion.
    Broken,
    /// The writer was still busy when the grace ran out.
    TimedOut,
}

/// Cheap to clone; all clones share one queue and one `orno-sdk-stdout` writer thread.
#[derive(Clone)]
pub(super) struct SdkOut(Arc<Queue>);

struct OutQueue {
    buf: VecDeque<QueuedFrames>,
    closed_clean: bool,
    broken: bool,
    writer_alive: bool,
    shutdown_deadline: Option<std::time::Instant>,
}

#[cfg(test)]
impl OutQueue {
    fn is_some(&self) -> bool {
        !self.closed_clean
    }
}

struct Queue {
    state: Arc<WriterState>,
    max_queued_bytes: usize,
    lines: Arc<Mutex<OutQueue>>,
    condvar: Arc<Condvar>,
    shutdown: Mutex<Option<Drain>>,
}

impl Drop for Queue {
    fn drop(&mut self) {
        let mut queue = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.state.event_capacity.close();
        self.condvar.notify_all();
    }
}

/// What the writer thread shares with the producers.
struct WriterState {
    queued_bytes: AtomicUsize,
    broken: watch::Sender<bool>,
    deadline: OnceLock<Instant>,
    shutdown_deadline: watch::Sender<Option<Instant>>,
    event_capacity: Arc<Semaphore>,
}

struct QueuedFrame {
    frame: StdoutFrame,
    _event: Option<OwnedSemaphorePermit>,
    written: Option<oneshot::Sender<io::Result<bool>>>,
}

type WriteReceipt = oneshot::Receiver<io::Result<bool>>;

pub(super) struct SettlementFrames {
    pub(super) event: StdoutFrame,
    pub(super) tail: Option<StdoutFrame>,
    pub(super) reply: Option<StdoutFrame>,
}

pub(super) struct SettlementAdmission {
    pub(super) permit: OwnedSemaphorePermit,
    pub(super) frames: SettlementFrames,
}

enum QueuedFrames {
    Single(QueuedFrame),
    Settlement(Box<[Option<QueuedFrame>; 3]>),
}

impl QueuedFrames {
    fn total_bytes(&self) -> Option<usize> {
        match self {
            Self::Single(queued) => Some(queued.frame.len()),
            Self::Settlement(frames) => frames
                .iter()
                .flatten()
                .map(|queued| queued.frame.len())
                .try_fold(0usize, usize::checked_add),
        }
    }

    fn into_frames(self) -> [Option<QueuedFrame>; 3] {
        match self {
            Self::Single(queued) => [Some(queued), None, None],
            Self::Settlement(frames) => *frames,
        }
    }
}

impl WriterState {
    fn is_broken(&self) -> bool {
        *self.broken.borrow()
    }

    /// Sets the broken latch; true only for the call that set it.
    fn latch(&self) -> bool {
        let first = self
            .broken
            .send_if_modified(|broken| !std::mem::replace(broken, true));
        self.event_capacity.close();
        first
    }

    fn release(&self, bytes: usize) {
        self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Centralizes every `broken = true` transition under `SdkOut.lines`.
/// Returns `true` only on the first transition to broken.
fn mark_broken_locked(queue: &mut OutQueue, state: &WriterState, condvar: &Condvar) -> bool {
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

impl SdkOut {
    /// Spawns the writer thread over `writer`; `max_queued_bytes` caps queued-but-unwritten bytes.
    pub(super) fn new<W: Write + Send + 'static>(
        writer: W,
        max_queued_bytes: usize,
    ) -> io::Result<Self> {
        let state = Arc::new(WriterState {
            queued_bytes: AtomicUsize::new(0),
            broken: watch::Sender::new(false),
            deadline: OnceLock::new(),
            shutdown_deadline: watch::Sender::new(None),
            event_capacity: Arc::new(Semaphore::new(EVENT_CAPACITY)),
        });
        let lines = Arc::new(Mutex::new(OutQueue {
            buf: VecDeque::new(),
            closed_clean: false,
            broken: false,
            writer_alive: true,
            shutdown_deadline: None,
        }));
        let condvar = Arc::new(Condvar::new());
        let writer_lines = Arc::clone(&lines);
        let writer_condvar = Arc::clone(&condvar);
        let writer_state = Arc::clone(&state);
        thread::Builder::new()
            .name("orno-sdk-stdout".to_string())
            .spawn(move || {
                let mut exit = WriterExitGuard {
                    lines: Some(&writer_lines),
                    condvar: &writer_condvar,
                    state: &writer_state,
                };
                write_lines(writer, &writer_lines, &writer_condvar, &writer_state);
                exit.lines = None;
            })?;
        Ok(Self(Arc::new(Queue {
            state,
            max_queued_bytes,
            lines,
            condvar,
            shutdown: Mutex::new(None),
        })))
    }

    /// Production: process stdout and [`SDK_OUT_MAX_QUEUED_BYTES`].
    pub(super) fn stdout() -> io::Result<Self> {
        Self::new(open_stdout()?, SDK_OUT_MAX_QUEUED_BYTES)
    }

    pub(super) fn set_deadline(&self, deadline: Instant) {
        assert!(
            self.0.state.deadline.set(deadline).is_ok(),
            "one deadline per SDK run"
        );
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.0.state.deadline.get().copied()
    }

    /// Latch `shutdown_deadline = min(run_deadline, now + STDOUT_DRAIN_GRACE)` in `OutQueue`
    /// (waking `Condvar`) and in the async `watch` channel.
    pub(super) fn trigger_shutdown(&self) {
        let now = Instant::now();
        let tokio_target = match self.deadline() {
            Some(run_dl) => run_dl.min(now + STDOUT_DRAIN_GRACE),
            None => now + STDOUT_DRAIN_GRACE,
        };
        let std_target = tokio_target.into_std();
        {
            let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
            let updated = match queue.shutdown_deadline {
                Some(existing) => existing.min(std_target),
                None => std_target,
            };
            queue.shutdown_deadline = Some(updated);
            self.0.condvar.notify_all();
        }
        self.0.state.shutdown_deadline.send_if_modified(|current| {
            let updated = match *current {
                Some(existing) => existing.min(tokio_target),
                None => tokio_target,
            };
            if *current == Some(updated) {
                false
            } else {
                *current = Some(updated);
                true
            }
        });
    }

    /// Remaining grace before `shutdown_deadline` (or `STDOUT_DRAIN_GRACE` if no signal arrived).
    #[cfg(test)]
    pub(super) fn remaining_drain_grace(&self) -> Duration {
        let now = Instant::now();
        let shutdown_dl = *self.0.state.shutdown_deadline.borrow();
        match shutdown_dl {
            Some(dl) => dl.saturating_duration_since(now).min(STDOUT_DRAIN_GRACE),
            None => STDOUT_DRAIN_GRACE,
        }
    }

    /// True once an OS signal has latched `shutdown_deadline`.
    fn is_shutdown_triggered(&self) -> bool {
        self.0.state.shutdown_deadline.borrow().is_some()
    }

    /// Close admission without waiting on the stdout writer thread.
    fn close_clean_nonblocking(&self) {
        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.0.state.event_capacity.close();
        self.0.condvar.notify_all();
    }

    /// Subscribe to monotonic `shutdown_deadline` updates triggered by OS signals.
    pub(super) fn subscribe_shutdown_deadline(&self) -> watch::Receiver<Option<Instant>> {
        self.0.state.shutdown_deadline.subscribe()
    }

    fn effective_deadline(&self, shutdown_dl: Option<Instant>, fallback: Instant) -> Instant {
        match (self.deadline(), shutdown_dl) {
            (Some(r), Some(s)) => r.min(s),
            (Some(r), None) => r,
            (None, Some(s)) => s,
            (None, None) => fallback,
        }
    }

    pub(super) fn is_broken(&self) -> bool {
        self.0.state.is_broken()
    }

    /// Resolves once the broken latch is set (immediately if already set).
    pub(super) async fn broken(&self) {
        let mut latch = self.0.state.broken.subscribe();
        // `self` keeps the sender alive, so the wait only ends on the latch.
        if latch.wait_for(|broken| *broken).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
pub(in crate::commands::run) mod tests;
