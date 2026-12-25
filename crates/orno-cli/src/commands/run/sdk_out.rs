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
pub(in crate::commands::run) mod tests;
