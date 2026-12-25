//! SDK stdout: one ordered, byte-capped queue of frames drained by the `orno-sdk-stdout` thread.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot, watch};
use tokio::time::{Instant, sleep_until};

use super::js::STREAM_WRITE_FAILED;
use super::sdk::{StdoutFrame, open_stdout};
use crate::commands::{Interrupted, ShutdownRequest};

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

struct WriterExitGuard<'a> {
    lines: Option<&'a Mutex<OutQueue>>,
    condvar: &'a Condvar,
    state: &'a WriterState,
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

    #[cfg(test)]
    pub(super) fn enqueue(&self, mut line: Vec<u8>) {
        line.push(b'\n');
        drop(self.enqueue_line(StdoutFrame::new(line, super::sdk::FrameGate::None)));
    }

    pub(super) fn enqueue_line(&self, frame: StdoutFrame) -> io::Result<()> {
        self.admit(QueuedFrames::Single(QueuedFrame {
            frame,
            _event: None,
            written: None,
        }))
    }

    pub(super) fn enqueue_frame(
        &self,
        frame: StdoutFrame,
    ) -> io::Result<oneshot::Receiver<io::Result<bool>>> {
        let (receipt, written) = oneshot::channel();
        self.admit(QueuedFrames::Single(QueuedFrame {
            frame,
            _event: None,
            written: Some(receipt),
        }))?;
        Ok(written)
    }

    #[cfg(test)]
    pub(super) async fn enqueue_event(&self, frame: StdoutFrame) -> io::Result<()> {
        self.enqueue_reserved_event(self.reserve_event().await?, frame)
    }

    #[cfg(test)]
    pub(super) fn enqueue_reserved_event(
        &self,
        permit: OwnedSemaphorePermit,
        frame: StdoutFrame,
    ) -> io::Result<()> {
        self.enqueue_reserved_event_with_hook(permit, frame, || {})
    }

    pub(super) fn enqueue_reserved_event_with_hook(
        &self,
        permit: OwnedSemaphorePermit,
        frame: StdoutFrame,
        on_admitted: impl FnOnce(),
    ) -> io::Result<()> {
        self.admit_with_hook(
            QueuedFrames::Single(QueuedFrame {
                frame,
                _event: Some(permit),
                written: None,
            }),
            |push| push().map(|()| true),
            on_admitted,
        )
        .map(drop)
    }

    pub(super) async fn reserve_event(&self) -> io::Result<OwnedSemaphorePermit> {
        let state = &self.0.state;
        match Arc::clone(&state.event_capacity).try_acquire_owned() {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::Closed) => Err(io::ErrorKind::BrokenPipe.into()),
            Err(TryAcquireError::NoPermits) => {
                // A runner awaiting an event may not be polling its own deadline.
                tracing::debug!("SDK event publication is waiting for stdout");
                self.wait_for_event_permit().await
            },
        }
    }

    async fn wait_for_event_permit(&self) -> io::Result<OwnedSemaphorePermit> {
        let state = &self.0.state;
        let fallback = Instant::now() + STDOUT_DRAIN_GRACE;
        let mut shutdown_rx = state.shutdown_deadline.subscribe();
        let mut acquire = std::pin::pin!(Arc::clone(&state.event_capacity).acquire_owned());
        loop {
            let effective = self.effective_deadline(*shutdown_rx.borrow_and_update(), fallback);
            tokio::select! {
                biased;
                permit = &mut acquire => {
                    return permit.map_err(|_| io::ErrorKind::BrokenPipe.into());
                },
                () = sleep_until(effective) => {
                    let error = super::sdk::stdout_timeout();
                    let marked = {
                        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
                        !queue.closed_clean
                            && mark_broken_locked(&mut queue, &self.0.state, &self.0.condvar)
                    };
                    if marked {
                        tracing::warn!(%error, "SDK stdout drain timed out");
                    }
                    return Err(error);
                },
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        return Err(super::sdk::stdout_timeout());
                    }
                },
            }
        }
    }

    #[cfg(test)]
    pub(super) fn enqueue_settlement(
        &self,
        permit: OwnedSemaphorePermit,
        event: StdoutFrame,
        tail: Option<StdoutFrame>,
        reply: Option<StdoutFrame>,
    ) -> io::Result<Option<WriteReceipt>> {
        let admission = SettlementAdmission {
            permit,
            frames: SettlementFrames { event, tail, reply },
        };
        self.enqueue_settlement_with_hook(admission, |push| push().map(|()| true), || {})
            .map(|(_, receipt)| receipt)
    }

    pub(super) fn enqueue_settlement_with_hook(
        &self,
        admission: SettlementAdmission,
        arbitrate: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<bool>,
        on_admitted: impl FnOnce(),
    ) -> io::Result<(bool, Option<WriteReceipt>)> {
        let SettlementAdmission {
            permit,
            frames: SettlementFrames { event, tail, reply },
        } = admission;
        let event = QueuedFrame {
            frame: event,
            _event: Some(permit),
            written: None,
        };
        let tail = tail.map(|frame| QueuedFrame {
            frame,
            _event: None,
            written: None,
        });
        let (reply, written) = reply.map_or((None, None), |frame| {
            let (receipt, written) = oneshot::channel();
            (
                Some(QueuedFrame {
                    frame,
                    _event: None,
                    written: Some(receipt),
                }),
                Some(written),
            )
        });
        let admitted = self.admit_with_hook(
            QueuedFrames::Settlement(Box::new([Some(event), tail, reply])),
            arbitrate,
            on_admitted,
        )?;
        Ok((admitted, written.filter(|_| admitted)))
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

    /// Await a `WriteReceipt` bounded by `min(now + STDOUT_DRAIN_GRACE, run_deadline, shutdown_deadline)`.
    pub(super) async fn wait_for_flush(&self, receipt: WriteReceipt) -> Result<bool> {
        self.wait_for_flush_inner(receipt, true).await
    }

    /// Await a terminal `WriteReceipt` (`Refused` / `Finished`) bounded by `min(now + STDOUT_DRAIN_GRACE, shutdown_deadline)`.
    pub(super) async fn wait_for_terminal_flush(&self, receipt: WriteReceipt) -> Result<bool> {
        self.wait_for_flush_inner(receipt, false).await
    }

    async fn wait_for_flush_inner(
        &self,
        mut receipt: WriteReceipt,
        include_run_deadline: bool,
    ) -> Result<bool> {
        let fallback = Instant::now() + STDOUT_DRAIN_GRACE;
        let mut shutdown_rx = self.0.state.shutdown_deadline.subscribe();
        loop {
            let mut effective =
                (*shutdown_rx.borrow_and_update()).map_or(fallback, |dl| fallback.min(dl));
            if include_run_deadline && let Some(run_dl) = self.deadline() {
                effective = effective.min(run_dl);
            }
            tokio::select! {
                biased;
                res = &mut receipt => {
                    return res
                        .context("SDK stdout writer stopped")?
                        .context("writing an SDK run response");
                },
                () = sleep_until(effective) => {
                    bail!("SDK stdout flush timed out");
                },
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        bail!("SDK stdout flush timed out");
                    }
                },
            }
        }
    }

    fn effective_deadline(&self, shutdown_dl: Option<Instant>, fallback: Instant) -> Instant {
        match (self.deadline(), shutdown_dl) {
            (Some(r), Some(s)) => r.min(s),
            (Some(r), None) => r,
            (None, Some(s)) => s,
            (None, None) => fallback,
        }
    }

    fn admit(&self, frames: QueuedFrames) -> io::Result<()> {
        self.admit_with_hook(frames, |push| push().map(|()| true), || {})
            .map(drop)
    }

    fn admit_with_hook(
        &self,
        frames: QueuedFrames,
        arbitrate: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<bool>,
        on_admitted: impl FnOnce(),
    ) -> io::Result<bool> {
        let queue = &*self.0;
        let state = &queue.state;
        let mut out_queue = queue.lines.lock().unwrap_or_else(PoisonError::into_inner);
        if out_queue.closed_clean || out_queue.broken || !out_queue.writer_alive {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let bytes = frames.total_bytes();
        let mut frames = Some(frames);
        let fits = |queued: usize| {
            bytes
                .and_then(|bytes| queued.checked_add(bytes))
                .filter(|total| *total <= queue.max_queued_bytes)
        };
        let mut overflow = None;
        let mut pushed = false;
        let result = arbitrate(&mut || {
            let frames = frames.take().expect("FIFO admission runs once");
            if let Err(queued) =
                state
                    .queued_bytes
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, fits)
            {
                // A gap in the stream is fatal, so every later frame is refused too.
                if mark_broken_locked(&mut out_queue, state, &queue.condvar) {
                    overflow = Some(queued);
                }
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            out_queue.buf.push_back(frames);
            pushed = true;
            Ok(())
        });
        if matches!(result, Ok(true)) && pushed {
            on_admitted();
            queue.condvar.notify_one();
        }
        drop(out_queue);
        if let Some(queued) = overflow {
            tracing::warn!(
                sdk.queued_bytes = queued,
                sdk.frame_bytes = bytes.unwrap_or(usize::MAX),
                sdk.max_queued_bytes = queue.max_queued_bytes,
                "SDK host stopped reading stdout; dropping the rest of the stream"
            );
        }
        result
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

    /// Closes the queue and waits using a Condvar predicate loop that immediately observes
    /// monotonic deadline updates from `trigger_shutdown()`. Idempotent.
    pub(super) fn shutdown(&self) -> Drain {
        self.shutdown_inner(STDOUT_DRAIN_GRACE)
    }

    #[cfg(test)]
    pub(super) fn shutdown_with_grace(&self, grace: Duration) -> Drain {
        self.shutdown_inner(grace)
    }

    fn shutdown_inner(&self, grace: Duration) -> Drain {
        let mut cached = self
            .0
            .shutdown
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(drain) = *cached {
            return drain;
        }
        let fallback_deadline = std::time::Instant::now() + grace;
        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.0.state.event_capacity.close();
        self.0.condvar.notify_all();

        let mut timed_out = false;
        while queue.writer_alive {
            let now = std::time::Instant::now();
            let mut effective = fallback_deadline;
            if let Some(dl) = queue.shutdown_deadline {
                effective = effective.min(dl);
            }
            if effective <= now {
                timed_out = true;
                break;
            }
            let remaining = effective.saturating_duration_since(now);
            let (guard, _) = self
                .0
                .condvar
                .wait_timeout(queue, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            queue = guard;
        }
        let broken = queue.broken || self.is_broken();
        drop(queue);
        let drain = if broken {
            Drain::Broken
        } else if timed_out {
            tracing::warn!(
                sdk.grace_secs = grace.as_secs(),
                "SDK stdout drain timed out"
            );
            Drain::TimedOut
        } else {
            Drain::Clean
        };
        tracing::debug!(sdk.drain = ?drain, "SDK stdout shut down");
        *cached = Some(drain);
        drain
    }
}

fn write_lines<W: Write>(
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
                tracing::warn!(%error, message = diagnostic);
            }
        }
        state.release(frame.len());
        if let Some(receipt) = written {
            drop(receipt.send(result));
        }
    }
}

/// Owns the SDK stdout shutdown of `orno sdk-run`; `Drop` is the backstop when `finish` never ran.
pub(super) struct DrainGuard(Option<SdkOut>);

impl DrainGuard {
    pub(super) fn new(out: SdkOut) -> Self {
        Self(Some(out))
    }

    #[cfg(test)]
    pub(super) async fn finish(self, result: Result<()>) -> Result<()> {
        let shutdown = ShutdownRequest::new();
        self.finish_with_shutdown(result, &shutdown).await
    }

    /// Consumes `self.0.take()` and drains on a detached OS thread so second-signal cancellation
    /// never blocks in `Drop` or Tokio runtime shutdown; preserves `Interrupted`.
    pub(super) async fn finish_with_shutdown(
        mut self,
        result: Result<()>,
        shutdown: &ShutdownRequest,
    ) -> Result<()> {
        let Some(out) = self.0.take() else {
            return result;
        };
        let (tx, rx) = oneshot::channel();
        thread::Builder::new()
            .name("orno-sdk-drain".into())
            .spawn(move || {
                let _ = tx.send(out.shutdown());
            })
            .context("spawning SDK stdout drain thread")?;
        let drain = rx.await.context("draining SDK stdout")?;
        match result {
            Err(err) if err.downcast_ref::<Interrupted>().is_some() => {
                tracing::info!(sdk.drain = ?drain, "SDK run interrupted");
                Err(err)
            },
            _ if shutdown.signal().is_some() => {
                let sig = shutdown.signal().expect("checked shutdown signal");
                tracing::info!(sdk.drain = ?drain, "SDK run interrupted");
                Err(sig.into())
            },
            result if drain == Drain::Clean => result,
            result => {
                if let Err(err) = &result {
                    tracing::warn!(
                        error = %format_args!("{err:#}"),
                        sdk.drain = ?drain,
                        "SDK run failed and its output is incomplete"
                    );
                }
                bail!(STREAM_WRITE_FAILED)
            },
        }
    }
}

impl Drop for DrainGuard {
    fn drop(&mut self) {
        if let Some(out) = self.0.take() {
            if out.is_shutdown_triggered() {
                out.close_clean_nonblocking();
            } else {
                out.shutdown();
            }
        }
    }
}

#[cfg(test)]
pub(in crate::commands::run) mod tests {
    use std::io::{self, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;

    /// Holds the queue lock on its own thread until the sender resumes it.
    pub(in crate::commands::run) fn hold_queue(out: &SdkOut) -> mpsc::Sender<()> {
        let (resume, paused) = mpsc::channel();
        let (locked, held) = mpsc::channel();
        let lines = Arc::clone(&out.0.lines);
        thread::spawn(move || {
            let _queue = lines.lock().unwrap();
            locked.send(()).expect("test waits for the lock");
            // A failed test drops the sender, which also releases the lock.
            let _ = paused.recv();
        });
        held.recv_timeout(Duration::from_secs(5))
            .expect("queue lock held");
        resume
    }

    pub(in crate::commands::run) fn hold_available_event_permits(
        out: &SdkOut,
    ) -> OwnedSemaphorePermit {
        let capacity = &out.0.state.event_capacity;
        let available = u32::try_from(capacity.available_permits()).expect("event capacity fits");
        assert!(available > 0, "fixture needs event capacity to hold");
        Arc::clone(capacity)
            .try_acquire_many_owned(available)
            .expect("hold the remaining event permits")
    }

    /// An in-memory stdout the test can read back after shutdown.
    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl SharedBuf {
        fn lines(&self) -> Vec<String> {
            let bytes = self.0.lock().expect("buffer lock").clone();
            let text = String::from_utf8(bytes).expect("UTF-8 output");
            assert!(
                text.is_empty() || text.ends_with('\n'),
                "last line not newline-terminated: {text:?}"
            );
            text.lines().map(str::to_string).collect()
        }

        fn newlines(&self) -> usize {
            let bytes = self.0.lock().expect("buffer lock");
            String::from_utf8_lossy(&bytes).matches('\n').count()
        }

        /// Waits until `count` whole lines were written, failing after a few seconds.
        fn wait_for_lines(&self, count: usize) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.newlines() < count {
                assert!(
                    Instant::now() < deadline,
                    "only {} of {count} lines written",
                    self.newlines()
                );
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    impl Write for SharedBuf {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("buffer lock").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A downstream that closed: every write (or, with `flush_fails`, every flush) fails; writes are counted.
    struct FailingWriter {
        writes: Arc<AtomicUsize>,
        flush_fails: bool,
    }

    impl Write for FailingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.flush_fails {
                Ok(bytes.len())
            } else {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.flush_fails {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            } else {
                Ok(())
            }
        }
    }

    /// A host that stopped reading: the first write blocks until the test drops the sender.
    struct StuckWriter(mpsc::Receiver<()>);

    impl Write for StuckWriter {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            let _ = self.0.recv();
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn stuck() -> (StuckWriter, mpsc::Sender<()>) {
        let (release, wait) = mpsc::channel();
        (StuckWriter(wait), release)
    }

    struct PanickingWriter;

    impl Write for PanickingWriter {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            panic!("writer panicked");
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_writer_panic_is_a_broken_drain() {
        let out = SdkOut::new(PanickingWriter, BIG_CAP).expect("start the writer");
        out.enqueue(b"lost frame".to_vec());

        tokio::time::timeout(Duration::from_secs(2), out.broken())
            .await
            .expect("the writer panic must wake broken() before shutdown");
        assert_eq!(shutdown_within(&out, Duration::from_secs(1)), Drain::Broken);
    }

    struct PausedFlush {
        buffer: SharedBuf,
        gate: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    }

    impl Write for PausedFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.buffer.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            if let Some((entered, resume)) = self.gate.take() {
                entered.send(()).expect("signal the first flush");
                resume
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release the first flush");
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn settlement_batch_enforces_existing_stdout_byte_cap() {
        const FULL: usize = b"first\nevent\ntail\nreply\n".len();
        let frame =
            |line: &[u8]| StdoutFrame::new(line.to_vec(), super::super::sdk::FrameGate::None);

        for cap in [FULL, FULL - 1] {
            let (out, buffer, resume) = pause_writer_at_event_flush(cap, frame(b"first\n")).await;
            let state = &out.0.state;
            assert_eq!(state.queued_bytes.load(Ordering::Acquire), b"first\n".len());
            assert_eq!(state.event_capacity.available_permits(), EVENT_CAPACITY - 1);

            let permit = out.reserve_event().await.expect("reserve node event");
            let settlement = out.enqueue_settlement(
                permit,
                frame(b"event\n"),
                Some(frame(b"tail\n")),
                Some(frame(b"reply\n")),
            );
            if cap == FULL {
                let receipt = settlement.expect("exact fit").expect("reply receipt");
                assert_eq!(state.queued_bytes.load(Ordering::Acquire), FULL);
                assert_eq!(state.event_capacity.available_permits(), EVENT_CAPACITY - 2);
                assert!(!out.is_broken());
                resume.send(()).expect("resume the writer");
                assert!(
                    tokio::time::timeout(Duration::from_secs(5), receipt)
                        .await
                        .expect("reply flushed")
                        .expect("writer receipt")
                        .expect("write succeeded")
                );
                assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
                assert_eq!(buffer.lines(), ["first", "event", "tail", "reply"]);
            } else {
                assert_eq!(settlement.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
                tokio::time::timeout(Duration::from_secs(5), out.broken())
                    .await
                    .expect("byte overflow wakes the broken notification");
                assert_eq!(state.queued_bytes.load(Ordering::Acquire), b"first\n".len());
                assert_eq!(state.event_capacity.available_permits(), EVENT_CAPACITY - 1);
                resume.send(()).expect("resume the writer");
                assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Broken);
                assert_eq!(buffer.lines(), ["first"]);
            }
            assert_eq!(state.queued_bytes.load(Ordering::Acquire), 0);
            assert_eq!(state.event_capacity.available_permits(), EVENT_CAPACITY);
        }
    }

    async fn pause_writer_at_event_flush(
        cap: usize,
        first: StdoutFrame,
    ) -> (SdkOut, SharedBuf, mpsc::Sender<()>) {
        let buffer = SharedBuf::default();
        let (entered, flushing) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        let out = SdkOut::new(
            PausedFlush {
                buffer: buffer.clone(),
                gate: Some((entered, release)),
            },
            cap,
        )
        .expect("start the writer");
        out.enqueue_event(first).await.expect("first event");
        flushing
            .recv_timeout(Duration::from_secs(5))
            .expect("first event is flushing");
        (out, buffer, resume)
    }

    /// A check made before the lock could go stale while the commit waits for its turn.
    #[tokio::test]
    async fn settlement_is_arbitrated_under_the_queue_lock() {
        let frame =
            |line: &[u8]| StdoutFrame::new(line.to_vec(), super::super::sdk::FrameGate::None);
        // The writer is parked in its flush, so nobody else can hold the lock.
        let (out, _buffer, resume) = pause_writer_at_event_flush(1024, frame(b"first\n")).await;
        let admission = SettlementAdmission {
            permit: out.reserve_event().await.expect("reserve node event"),
            frames: SettlementFrames {
                event: frame(b"event\n"),
                tail: None,
                reply: None,
            },
        };
        let queue_is_locked = || out.0.lines.try_lock().is_err();
        assert!(!queue_is_locked());

        let mut locked = None;
        let (admitted, _) = out
            .enqueue_settlement_with_hook(
                admission,
                |_push| {
                    locked = Some(queue_is_locked());
                    Ok(false)
                },
                || {},
            )
            .expect("arbitrated settlement");

        assert_eq!(locked, Some(true));
        assert!(!admitted);
        resume.send(()).expect("resume the writer");
    }

    #[test]
    fn enqueue_over_cap_during_shutdown_does_not_break_the_drain() {
        let buffer = SharedBuf::default();
        let (entered, flushing) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        let writer = PausedFlush {
            buffer: buffer.clone(),
            gate: Some((entered, release)),
        };
        let out = SdkOut::new(writer, 16).expect("start the writer");
        out.enqueue(b"first".to_vec());
        flushing
            .recv_timeout(Duration::from_secs(5))
            .expect("first line should be flushing");
        out.enqueue(b"finished".to_vec());

        let draining = out.clone();
        let (done, result) = mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(draining.shutdown());
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while out.0.lines.lock().unwrap().is_some() {
            assert!(Instant::now() < deadline, "shutdown left admission open");
            thread::sleep(Duration::from_millis(1));
        }
        // The first flush and the terminal frame still use 15 of 16 bytes.
        out.enqueue(b"late".to_vec());
        resume.send(()).expect("resume the writer");

        assert_eq!(
            result.recv_timeout(Duration::from_secs(5)).expect("drain"),
            Drain::Clean
        );
        assert_eq!(buffer.lines(), ["first", "finished"]);
        assert!(!out.is_broken());
    }

    /// A writer that keeps up, just slowly.
    struct SlowWriter(SharedBuf);

    impl Write for SlowWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            thread::sleep(Duration::from_millis(1));
            self.0.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A nearly full pipe: each write takes at most three bytes, so only `write_all` keeps lines whole.
    struct ShortWriter(SharedBuf);

    impl Write for ShortWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let taken = bytes.len().min(3);
            self.0.write(&bytes[..taken])
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const BIG_CAP: usize = 1024 * 1024;

    /// Runs `f` on its own thread and fails the test if it has not returned within `limit`.
    fn within<T: Send + 'static>(
        limit: Duration,
        what: &str,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> T {
        let (done, result) = mpsc::channel();
        thread::spawn(move || drop(done.send(f())));
        match result.recv_timeout(limit) {
            Ok(value) => value,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("{what} still blocked after {limit:?}"),
            Err(mpsc::RecvTimeoutError::Disconnected) => panic!("{what} panicked"),
        }
    }

    /// `out.shutdown_with_grace(grace)`, failing the test if it overruns the grace by more than two seconds.
    fn shutdown_within(out: &SdkOut, grace: Duration) -> Drain {
        let out = out.clone();
        within(grace + Duration::from_secs(2), "shutdown", move || {
            out.shutdown_with_grace(grace)
        })
    }

    #[test]
    fn lines_from_many_producers_come_out_whole_and_in_producer_order() {
        const PRODUCERS: usize = 4;
        const LINES: usize = 200;
        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start the writer");

        let producers: Vec<_> = (0..PRODUCERS)
            .map(|t| {
                let out = out.clone();
                thread::spawn(move || {
                    for i in 0..LINES {
                        out.enqueue(format!("p{t}-{i}").into_bytes());
                    }
                })
            })
            .collect();
        for producer in producers {
            producer.join().expect("producer thread");
        }

        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
        let lines = buf.lines();
        assert_eq!(lines.len(), PRODUCERS * LINES, "{lines:?}");
        let mut next = [0usize; PRODUCERS];
        for line in &lines {
            let (producer, index) = line
                .strip_prefix('p')
                .and_then(|rest| rest.split_once('-'))
                .unwrap_or_else(|| panic!("torn or foreign line {line:?}"));
            let producer: usize = producer.parse().expect("producer number");
            let index: usize = index.parse().expect("line number");
            assert_eq!(index, next[producer], "producer {producer} out of order");
            next[producer] += 1;
        }
        assert_eq!(next, [LINES; PRODUCERS]);
    }

    #[test]
    fn a_slow_writer_drains_every_line_before_shutdown_returns() {
        const LINES: usize = 200;
        let buf = SharedBuf::default();
        let out = SdkOut::new(SlowWriter(buf.clone()), BIG_CAP).expect("start the writer");

        for i in 0..LINES {
            out.enqueue(format!("line-{i}").into_bytes());
        }

        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
        let expected: Vec<String> = (0..LINES).map(|i| format!("line-{i}")).collect();
        assert_eq!(buf.lines(), expected);
        assert!(!out.is_broken());
    }

    #[test]
    fn short_writes_still_produce_whole_lines() {
        let buf = SharedBuf::default();
        let out = SdkOut::new(ShortWriter(buf.clone()), BIG_CAP).expect("start the writer");
        let expected: Vec<String> = (0..50)
            .map(|i| format!("{{\"type\":\"event\",\"n\":{i}}}"))
            .collect();

        for line in &expected {
            out.enqueue(line.clone().into_bytes());
        }

        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
        assert_eq!(buf.lines(), expected);
    }

    #[test]
    fn written_lines_release_their_bytes_so_a_long_run_never_hits_a_small_cap() {
        // 60 lines of 40 bytes each is 2400 bytes in total, 24 times the cap; at most two are queued at once.
        const CAP: usize = 100;
        const LINES: usize = 60;
        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), CAP).expect("start the writer");

        for i in 0..LINES {
            out.enqueue(format!("line-{i:034}").into_bytes());
            buf.wait_for_lines(i + 1);
            assert!(!out.is_broken(), "latched broken after {} lines", i + 1);
        }

        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
        let expected: Vec<String> = (0..LINES).map(|i| format!("line-{i:034}")).collect();
        assert_eq!(buf.lines(), expected);
    }

    #[tokio::test]
    async fn broken_stays_pending_while_the_writer_is_healthy() {
        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start the writer");
        out.enqueue(b"fine".to_vec());
        buf.wait_for_lines(1);

        let woke = tokio::time::timeout(Duration::from_millis(100), out.broken()).await;

        assert!(woke.is_err(), "broken() resolved on a healthy writer");
        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    }

    async fn assert_failure_latches_broken_and_drops_later_lines(flush_fails: bool) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let writer = FailingWriter {
            writes: Arc::clone(&attempts),
            flush_fails,
        };
        let out = SdkOut::new(writer, BIG_CAP).expect("start the writer");

        out.enqueue(b"first".to_vec());
        tokio::time::timeout(Duration::from_secs(5), out.broken())
            .await
            .expect("a failed write must wake broken()");

        assert!(out.is_broken());
        let attempted = attempts.load(Ordering::SeqCst);
        assert!(attempted > 0, "the writer never tried to write");
        for i in 0..5 {
            out.enqueue(format!("after-{i}").into_bytes());
        }
        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Broken);
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            attempted,
            "lines enqueued after the latch reached the writer"
        );
    }

    #[tokio::test]
    async fn a_write_error_latches_broken_and_later_lines_are_dropped() {
        assert_failure_latches_broken_and_drops_later_lines(false).await;
    }

    #[tokio::test]
    async fn a_flush_error_latches_broken_and_later_lines_are_dropped() {
        assert_failure_latches_broken_and_drops_later_lines(true).await;
    }

    #[tokio::test]
    async fn a_stalled_host_never_blocks_enqueue_and_the_cap_latches_broken() {
        // Each 49-byte line counts 50 bytes with its newline: five fit under 260, the sixth crosses it.
        const CAP: usize = 260;
        let line = vec![b'x'; 49];
        let (writer, _release) = stuck();
        let out = SdkOut::new(writer, CAP).expect("start the writer");

        let producer = out.clone();
        within(
            Duration::from_secs(2),
            "enqueue on a stalled writer",
            move || {
                for i in 0..5 {
                    producer.enqueue(line.clone());
                    assert!(!producer.is_broken(), "latched after only {} lines", i + 1);
                }
                producer.enqueue(line.clone());
                assert!(
                    producer.is_broken(),
                    "the line crossing the cap must latch broken"
                );
                for _ in 0..100 {
                    producer.enqueue(line.clone());
                }
            },
        );
        tokio::time::timeout(Duration::from_secs(1), out.broken())
            .await
            .expect("broken() must resolve once the cap latched");

        // The latch was set before shutdown, so it wins even though the writer is still stuck.
        assert_eq!(
            shutdown_within(&out, Duration::from_millis(200)),
            Drain::Broken
        );
    }

    /// How many 49-byte lines (50 bytes counted) a stalled writer's queue takes under `cap` before latching.
    fn lines_accepted_before_the_latch(cap: usize) -> usize {
        within(
            Duration::from_secs(2),
            "enqueue on a stalled writer",
            move || {
                let (writer, _release) = stuck();
                let out = SdkOut::new(writer, cap).expect("start the writer");
                let mut accepted = 0;
                while accepted < 10 {
                    out.enqueue(vec![b'x'; 49]);
                    if out.is_broken() {
                        return accepted;
                    }
                    accepted += 1;
                }
                panic!("cap {cap} never latched broken");
            },
        )
    }

    #[test]
    fn a_queue_filled_exactly_to_the_cap_is_healthy_and_one_byte_over_latches() {
        assert_eq!(
            lines_accepted_before_the_latch(250),
            5,
            "250 bytes fit a 250-byte cap"
        );
        assert_eq!(
            lines_accepted_before_the_latch(249),
            4,
            "250 bytes cross a 249-byte cap"
        );
    }

    #[test]
    fn shutdown_gives_up_on_a_busy_writer_after_the_grace() {
        let (writer, _release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start the writer");
        let producer = out.clone();
        within(
            Duration::from_secs(2),
            "enqueue on a stuck writer",
            move || {
                producer.enqueue(b"never written".to_vec());
            },
        );

        let started = Instant::now();
        let drain = shutdown_within(&out, Duration::from_millis(200));
        let elapsed = started.elapsed();

        assert_eq!(drain, Drain::TimedOut);
        assert!(
            elapsed >= Duration::from_millis(200),
            "returned before the grace: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "overran the grace: {elapsed:?}"
        );
    }

    #[test]
    fn a_second_shutdown_returns_the_first_result_without_waiting_again() {
        let (writer, _release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start the writer");
        let producer = out.clone();
        within(
            Duration::from_secs(2),
            "enqueue on a stuck writer",
            move || {
                producer.enqueue(b"never written".to_vec());
            },
        );
        let first = shutdown_within(&out, Duration::from_millis(200));

        let started = Instant::now();
        let again = out.clone();
        let second = within(Duration::from_secs(2), "the second shutdown", move || {
            again.shutdown()
        });

        assert_eq!(second, first);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the second shutdown waited again: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_second_shutdown_after_a_clean_drain_is_clean() {
        let out = SdkOut::new(SharedBuf::default(), BIG_CAP).expect("start the writer");
        out.enqueue(b"only".to_vec());

        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    }

    #[test]
    fn a_line_enqueued_after_shutdown_is_dropped() {
        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), 8).expect("start the writer");
        out.enqueue(b"before".to_vec());
        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);

        out.enqueue(b"after".to_vec());
        out.enqueue(b"larger than the entire queue".to_vec());

        assert_eq!(buf.lines(), vec!["before".to_string()]);
        assert!(!out.is_broken());
        assert_eq!(shutdown_within(&out, Duration::from_secs(5)), Drain::Clean);
    }

    // Pins the documented 64 MiB and 5 s so a change to either is a deliberate test edit.
    #[test]
    fn production_cap_and_grace_match_the_documented_values() {
        assert_eq!(SDK_OUT_MAX_QUEUED_BYTES, 64 * 1024 * 1024);
        assert_eq!(STDOUT_DRAIN_GRACE, Duration::from_secs(5));
    }

    struct GatedFailingWriter {
        gate: Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>,
    }

    impl Write for GatedFailingWriter {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            if let Some((entered, release)) = self.gate.take() {
                entered.send(()).expect("signal write entry");
                release
                    .recv_timeout(Duration::from_secs(5))
                    .expect("release gated write");
            }
            Err(io::Error::from(io::ErrorKind::BrokenPipe))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn plain_frame(line: &[u8]) -> StdoutFrame {
        StdoutFrame::new(line.to_vec(), super::super::sdk::FrameGate::None)
    }

    async fn commit_admitted_before_write_error(
        out: &SdkOut,
        permit: OwnedSemaphorePermit,
        release_write_error: mpsc::Sender<()>,
    ) {
        use std::sync::atomic::AtomicBool;

        let hook_ran = AtomicBool::new(false);
        let (entered_hook_tx, entered_hook_rx) = mpsc::channel();
        let (release_hook_tx, release_hook_rx) = mpsc::channel();
        let out_for_hook = out.clone();
        let handle = std::thread::spawn(move || {
            out_for_hook.enqueue_reserved_event_with_hook(
                permit,
                plain_frame(b"before-error\n"),
                || {
                    hook_ran.store(true, Ordering::SeqCst);
                    entered_hook_tx.send(()).expect("signal hook entry");
                    release_hook_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("release hook");
                },
            )?;
            Ok::<bool, io::Error>(hook_ran.load(Ordering::SeqCst))
        });
        entered_hook_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("admission entered on_admitted");
        release_write_error
            .send(())
            .expect("release gated BrokenPipe write");
        assert!(
            tokio::time::timeout(Duration::from_millis(40), out.broken())
                .await
                .is_err(),
            "write-error latch must wait for SdkOut.lines while on_admitted runs"
        );
        assert!(!out.is_broken());
        release_hook_tx.send(()).expect("release on_admitted");
        assert!(
            handle
                .join()
                .expect("admission thread")
                .expect("pre-error admission must commit before BrokenPipe")
        );
    }

    async fn assert_write_error_serializes_against_admission() {
        let (entered, at_write) = mpsc::channel();
        let (release, proceed) = mpsc::channel();
        let out = SdkOut::new(
            GatedFailingWriter {
                gate: Some((entered, proceed)),
            },
            BIG_CAP,
        )
        .expect("start writer");
        let first_receipt = out.enqueue_frame(plain_frame(b"first\n")).expect("first");
        at_write
            .recv_timeout(Duration::from_secs(2))
            .expect("writer entered first write");
        let pending_receipt = out.enqueue_frame(plain_frame(b"second\n")).expect("second");
        let pre_permit = out.reserve_event().await.expect("reserve pre-error permit");
        let event_permit = out.reserve_event().await.expect("reserve event permit");
        let settle_permit = out.reserve_event().await.expect("reserve settle permit");

        commit_admitted_before_write_error(&out, pre_permit, release).await;
        tokio::time::timeout(Duration::from_secs(2), out.broken())
            .await
            .expect("write error latches broken");
        assert!(out.is_broken(), "broken latch must be set after failure");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), first_receipt)
                .await
                .expect("first receipt bounded")
                .expect("first receipt")
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), pending_receipt)
                .await
                .expect("pending receipt bounded")
                .expect("pending receipt failed on broken")
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_broken_admission_skips_hooks(&out, event_permit, settle_permit);
        assert_eq!(out.shutdown(), Drain::Broken);
    }

    fn assert_broken_admission_skips_hooks(
        out: &SdkOut,
        event_permit: OwnedSemaphorePermit,
        settle_permit: OwnedSemaphorePermit,
    ) {
        use std::sync::atomic::AtomicBool;

        let event_hook = AtomicBool::new(false);
        let event_err = out
            .enqueue_reserved_event_with_hook(event_permit, plain_frame(b"late\n"), || {
                event_hook.store(true, Ordering::SeqCst);
            })
            .unwrap_err();
        assert_eq!(event_err.kind(), io::ErrorKind::BrokenPipe);
        assert!(!event_hook.load(Ordering::SeqCst));

        let settle_hook = AtomicBool::new(false);
        let admission = SettlementAdmission {
            permit: settle_permit,
            frames: SettlementFrames {
                event: plain_frame(b"event\n"),
                tail: None,
                reply: Some(plain_frame(b"reply\n")),
            },
        };
        let settle_err = out
            .enqueue_settlement_with_hook(
                admission,
                |push| push().map(|()| true),
                || settle_hook.store(true, Ordering::SeqCst),
            )
            .unwrap_err();
        assert_eq!(settle_err.kind(), io::ErrorKind::BrokenPipe);
        assert!(!settle_hook.load(Ordering::SeqCst));
    }

    async fn assert_byte_cap_overflow_skips_on_admitted() {
        use std::sync::atomic::AtomicBool;

        let (out, _buf, resume) =
            pause_writer_at_event_flush(SDK_OUT_MAX_QUEUED_BYTES, plain_frame(b"first\n")).await;
        let permit = out.reserve_event().await.expect("reserve permit");
        let hook_ran = AtomicBool::new(false);
        let huge = plain_frame(&vec![b'x'; SDK_OUT_MAX_QUEUED_BYTES]);
        let err = out
            .enqueue_reserved_event_with_hook(permit, huge, || {
                hook_ran.store(true, Ordering::SeqCst);
            })
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert!(!hook_ran.load(Ordering::SeqCst));
        assert!(out.is_broken());
        resume.send(()).expect("release paused writer");
        assert_eq!(out.shutdown(), Drain::Broken);

        let (out, _buf, resume) = pause_writer_at_event_flush(16, plain_frame(b"first\n")).await;
        let permit = out.reserve_event().await.expect("reserve permit");
        let settle_hook = AtomicBool::new(false);
        let admission = SettlementAdmission {
            permit,
            frames: SettlementFrames {
                event: plain_frame(b"0123456789abcdef\n"),
                tail: None,
                reply: Some(plain_frame(b"reply\n")),
            },
        };
        let err = out
            .enqueue_settlement_with_hook(
                admission,
                |push| push().map(|()| true),
                || settle_hook.store(true, Ordering::SeqCst),
            )
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
        assert!(!settle_hook.load(Ordering::SeqCst));
        resume.send(()).expect("release paused writer");
        assert_eq!(out.shutdown(), Drain::Broken);
    }

    async fn assert_empty_drain_guard_closes_cleanly() {
        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start writer");
        let drain = DrainGuard::new(out.clone());
        drain
            .finish(Ok(()))
            .await
            .expect("empty queue closes cleanly");
        assert!(!out.is_broken());
        assert_eq!(out.shutdown(), Drain::Clean);
        assert_eq!(
            out.enqueue_line(plain_frame(b"after-close\n"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        assert!(!out.is_broken());
        assert!(buf.lines().is_empty());
    }

    #[tokio::test]
    async fn sdk_out_serializes_write_error_against_admission_and_closes_cleanly_when_empty() {
        assert_write_error_serializes_against_admission().await;
        assert_byte_cap_overflow_skips_on_admitted().await;
        assert_empty_drain_guard_closes_cleanly().await;
    }

    /// A second signal must not buy a stuck stdout more time.
    #[tokio::test(start_paused = true)]
    async fn a_repeated_shutdown_only_shortens_the_deadline() {
        let out = SdkOut::new(SharedBuf::default(), BIG_CAP).expect("start writer");
        let latched = || {
            let queue = out.0.lines.lock().unwrap().shutdown_deadline;
            let state = *out.0.state.shutdown_deadline.borrow();
            assert_eq!(queue, state.map(tokio::time::Instant::into_std));
            state.expect("a latched deadline")
        };
        let start = tokio::time::Instant::now();

        out.trigger_shutdown();
        assert_eq!(latched(), start + STDOUT_DRAIN_GRACE);

        tokio::time::advance(Duration::from_secs(1)).await;
        out.trigger_shutdown();
        assert_eq!(latched(), start + STDOUT_DRAIN_GRACE);

        let run_deadline = start + Duration::from_secs(2);
        out.set_deadline(run_deadline);
        out.trigger_shutdown();
        assert_eq!(latched(), run_deadline);

        tokio::time::advance(Duration::from_secs(3)).await;
        out.trigger_shutdown();
        assert_eq!(latched(), run_deadline);
    }

    async fn assert_signal_bounds_permit_exhaustion_and_drain_guard() {
        use std::future::poll_fn;
        use std::task::Poll;

        use crate::commands::{ShutdownRequest, ShutdownSignal};

        let (writer, release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start writer");
        out.set_deadline(tokio::time::Instant::now() + Duration::from_secs(60));
        out.enqueue(b"stall-writer".to_vec());
        let _held = hold_available_event_permits(&out);

        let mut reserve = Box::pin(out.reserve_event());
        assert!(
            poll_fn(|cx| Poll::Ready(reserve.as_mut().poll(cx)))
                .await
                .is_pending(),
            "reserve_event must park when all 256 permits are held"
        );
        let shutdown = ShutdownRequest::new();
        shutdown.first.set(Some(ShutdownSignal::Terminate));
        shutdown.handle.cancel();
        let signal_at = Instant::now();
        out.trigger_shutdown();

        let err = tokio::time::timeout(STDOUT_DRAIN_GRACE + Duration::from_secs(2), reserve)
            .await
            .expect("reserve_event bounded by signal window")
            .expect_err("saturated permits time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);

        let drain = DrainGuard::new(out.clone());
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            drain.finish_with_shutdown(
                Err(Interrupted(ShutdownSignal::Terminate).into()),
                &shutdown,
            ),
        )
        .await
        .expect("DrainGuard shares the same signal window")
        .expect_err("interrupt preserved");
        assert_eq!(
            result.downcast_ref::<Interrupted>().expect("Interrupted").0,
            ShutdownSignal::Terminate
        );
        assert!(
            signal_at.elapsed() < STDOUT_DRAIN_GRACE + Duration::from_secs(2),
            "combined permit + drain wait exceeded one grace window: {:?}",
            signal_at.elapsed()
        );
        drop(release);
    }

    async fn assert_signal_bounds_blocked_flush_with_permits_free(with_run_deadline: bool) {
        use std::future::poll_fn;
        use std::task::Poll;

        let (writer, release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start writer");
        if with_run_deadline {
            out.set_deadline(tokio::time::Instant::now() + Duration::from_secs(60));
        }
        assert_eq!(
            out.0.state.event_capacity.available_permits(),
            EVENT_CAPACITY
        );
        let receipt = out
            .enqueue_frame(plain_frame(b"blocked-flush\n"))
            .expect("queue frame");
        let mut wait = Box::pin(out.wait_for_flush(receipt));
        assert!(
            poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx)))
                .await
                .is_pending(),
            "wait_for_flush parks while writer is blocked"
        );
        let signal_at = Instant::now();
        out.trigger_shutdown();
        let result = tokio::time::timeout(STDOUT_DRAIN_GRACE + Duration::from_secs(2), wait)
            .await
            .expect("signal bounds blocked wait_for_flush");
        assert!(result.is_err(), "blocked flush must not report success");
        assert!(
            signal_at.elapsed() < STDOUT_DRAIN_GRACE + Duration::from_secs(2),
            "blocked wait_for_flush overran signal grace: {:?}",
            signal_at.elapsed()
        );
        assert_eq!(out.remaining_drain_grace(), Duration::ZERO);

        let finished_outcome = orno_core::execution::ScriptRunOutcome {
            ok: false,
            failed_nodes: Vec::new(),
            output: None,
            error: None,
            kept_worktrees: Vec::new(),
        };
        let finished_at = Instant::now();
        let finished = tokio::time::timeout(
            Duration::from_secs(1),
            super::super::sdk::send_finished(&out, &finished_outcome),
        )
        .await
        .expect("send_finished returns immediately once shutdown deadline expired");
        assert!(finished.is_err());
        assert!(finished_at.elapsed() < Duration::from_secs(1));
        drop(release);
    }

    fn assert_signal_wakes_condvar_shutdown_immediately() {
        let (writer, release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start writer");
        out.enqueue(b"blocked-line".to_vec());
        let draining = out.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let started = Instant::now();
        thread::spawn(move || {
            let _ = done_tx.send(draining.shutdown());
        });

        let wait_limit = Instant::now() + Duration::from_secs(3);
        while out.enqueue_line(plain_frame(b"probe\n")).is_ok() {
            assert!(Instant::now() < wait_limit, "shutdown never closed queue");
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !out.is_broken(),
            "probe loop must exit on queue close, not byte-cap overflow"
        );
        // Queue is closed and shutdown is parked in Condvar::wait_timeout for STDOUT_DRAIN_GRACE.
        out.set_deadline(tokio::time::Instant::now());
        out.trigger_shutdown();

        let drain = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Condvar shutdown must wake immediately on shortened deadline");
        assert_eq!(drain, Drain::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "shutdown waited for original grace: {:?}",
            started.elapsed()
        );
        drop(release);
    }

    async fn assert_cancelled_finish_with_shutdown_drop_is_nonblocking() {
        use std::future::poll_fn;
        use std::task::Poll;

        use crate::commands::ShutdownRequest;

        let (writer, release) = stuck();
        let out = SdkOut::new(writer, BIG_CAP).expect("start writer");
        out.enqueue(b"blocked-line".to_vec());
        let shutdown = ShutdownRequest::new();
        let drain = DrainGuard::new(out);
        let mut fut = Box::pin(drain.finish_with_shutdown(Ok(()), &shutdown));
        assert!(
            poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx)))
                .await
                .is_pending(),
            "finish_with_shutdown awaits stuck writer"
        );
        let drop_started = Instant::now();
        drop(fut);
        assert!(
            drop_started.elapsed() < Duration::from_millis(500),
            "dropping cancelled finish_with_shutdown blocked in Drop: {:?}",
            drop_started.elapsed()
        );
        drop(release);
    }

    async fn assert_no_signal_control_resumes_when_permits_free() {
        use std::future::poll_fn;
        use std::task::Poll;

        let buf = SharedBuf::default();
        let out = SdkOut::new(buf.clone(), BIG_CAP).expect("start writer");
        out.set_deadline(tokio::time::Instant::now() + Duration::from_secs(30));
        let held = hold_available_event_permits(&out);
        let mut reserve = Box::pin(out.reserve_event());
        assert!(
            poll_fn(|cx| Poll::Ready(reserve.as_mut().poll(cx)))
                .await
                .is_pending(),
            "reserve_event parks while permits are held"
        );
        drop(held);
        let permit = tokio::time::timeout(Duration::from_secs(2), reserve)
            .await
            .expect("permit acquired once freed")
            .expect("healthy queue");
        out.enqueue_reserved_event(permit, plain_frame(b"resumed\n"))
            .expect("enqueue after permit release");
        DrainGuard::new(out).finish(Ok(())).await.expect("clean");
        assert_eq!(buf.lines(), ["resumed"]);
    }

    #[tokio::test]
    async fn sdk_out_signal_latched_bounds_permits_blocked_flush_condvar_shutdown_and_nonblocking_drop()
     {
        assert_signal_wakes_condvar_shutdown_immediately();
        assert_cancelled_finish_with_shutdown_drop_is_nonblocking().await;
        assert_no_signal_control_resumes_when_permits_free().await;
        tokio::join!(
            assert_signal_bounds_permit_exhaustion_and_drain_guard(),
            assert_signal_bounds_blocked_flush_with_permits_free(true),
            assert_signal_bounds_blocked_flush_with_permits_free(false),
        );
    }
}
