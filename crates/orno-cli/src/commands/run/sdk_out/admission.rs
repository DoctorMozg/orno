//! Frame admission, byte-cap enforcement, event permits, and flush waits for [`SdkOut`].

use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use anyhow::{Context, Result, bail};
use serde::Serialize;
use tokio::sync::{OwnedSemaphorePermit, TryAcquireError, oneshot};
use tokio::time::{Instant, sleep_until};

use super::super::shared::STDOUT_DRAIN_GRACE;
use super::super::stdout_frame::{FrameGate, StdoutFrame, stdout_timeout};
use super::queue::SdkOut;
use super::writer::{
    QueuedFrame, QueuedFrames, SettlementAdmission, SettlementFrames, WriteReceipt,
    mark_broken_locked,
};

macro_rules! sdk_out_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk_out", tracing::Level::WARN, $($tt)*)
    };
}

impl SdkOut {
    #[cfg(test)]
    pub(in crate::commands::run) fn enqueue(&self, mut line: Vec<u8>) {
        line.push(b'\n');
        drop(self.enqueue_line(StdoutFrame::new(line, FrameGate::None)));
    }

    pub(in crate::commands::run) fn send_json(
        &self,
        message: &impl Serialize,
    ) -> Result<WriteReceipt> {
        let frame = StdoutFrame::json(message, FrameGate::None)?;
        Ok(self.enqueue_frame(frame)?)
    }

    pub(in crate::commands::run) fn enqueue_line(&self, frame: StdoutFrame) -> io::Result<()> {
        self.admit(QueuedFrames::Single(QueuedFrame {
            frame,
            _event: None,
            written: None,
        }))
    }

    pub(in crate::commands::run) fn enqueue_frame(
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
    pub(in crate::commands::run) async fn enqueue_event(
        &self,
        frame: StdoutFrame,
    ) -> io::Result<()> {
        self.enqueue_reserved_event(self.reserve_event().await?, frame)
    }

    #[cfg(test)]
    pub(in crate::commands::run) fn enqueue_reserved_event(
        &self,
        permit: OwnedSemaphorePermit,
        frame: StdoutFrame,
    ) -> io::Result<()> {
        self.enqueue_reserved_event_with_hook(permit, frame, || {})
    }

    pub(in crate::commands::run) fn enqueue_reserved_event_with_hook(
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

    pub(in crate::commands::run) async fn reserve_event(&self) -> io::Result<OwnedSemaphorePermit> {
        let state = &self.0.state;
        match Arc::clone(&state.event_capacity).try_acquire_owned() {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::Closed) => Err(io::ErrorKind::BrokenPipe.into()),
            Err(TryAcquireError::NoPermits) => {
                // A runner awaiting an event may not be polling its own deadline.
                tracing::debug!(
                    target: "orno::commands::run::sdk_out",
                    "SDK event publication is waiting for stdout"
                );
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
                    let error = stdout_timeout();
                    let marked = {
                        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
                        !queue.closed_clean
                            && mark_broken_locked(&mut queue, &self.0.state, &self.0.condvar)
                    };
                    if marked {
                        tracing::warn!(
                            target: "orno::commands::run::sdk_out",
                            %error,
                            "SDK stdout drain timed out"
                        );
                    }
                    return Err(error);
                },
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        return Err(stdout_timeout());
                    }
                },
            }
        }
    }

    #[cfg(test)]
    pub(in crate::commands::run) fn enqueue_settlement(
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

    pub(in crate::commands::run) fn enqueue_settlement_with_hook(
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

    /// Await a `WriteReceipt` bounded by `min(now + STDOUT_DRAIN_GRACE, run_deadline, shutdown_deadline)`.
    pub(in crate::commands::run) async fn wait_for_flush(
        &self,
        receipt: WriteReceipt,
    ) -> Result<bool> {
        self.wait_for_flush_inner(receipt, true).await
    }

    /// Await a terminal `WriteReceipt` (`Refused` / `Finished`) bounded by `min(now + STDOUT_DRAIN_GRACE, shutdown_deadline)`.
    pub(in crate::commands::run) async fn wait_for_terminal_flush(
        &self,
        receipt: WriteReceipt,
    ) -> Result<bool> {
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
            sdk_out_warn!(
                sdk.queued_bytes = queued,
                sdk.frame_bytes = bytes.unwrap_or(usize::MAX),
                sdk.max_queued_bytes = queue.max_queued_bytes,
                "SDK host stopped reading stdout; dropping the rest of the stream"
            );
        }
        result
    }
}
