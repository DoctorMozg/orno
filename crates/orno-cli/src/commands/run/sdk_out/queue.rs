//! `SdkOut` handle, shared queue lifecycle, and deadline/shutdown signaling.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::thread;
#[cfg(test)]
use std::time::Duration;

use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;

use super::super::shared::STDOUT_DRAIN_GRACE;
use super::super::stdout_frame::open_stdout;
use super::writer::{
    Drain, EVENT_CAPACITY, OutQueue, SDK_OUT_MAX_QUEUED_BYTES, WriterExitGuard, WriterState,
    write_lines,
};

/// Cheap to clone; all clones share one queue and one `orno-sdk-stdout` writer thread.
#[derive(Clone)]
pub(in crate::commands::run) struct SdkOut(pub(super) Arc<Queue>);

pub(super) struct Queue {
    pub(super) state: Arc<WriterState>,
    pub(super) max_queued_bytes: usize,
    pub(super) lines: Arc<Mutex<OutQueue>>,
    pub(super) condvar: Arc<Condvar>,
    pub(super) shutdown: Mutex<Option<Drain>>,
}

impl Drop for Queue {
    fn drop(&mut self) {
        let mut queue = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.state.event_capacity.close();
        self.condvar.notify_all();
    }
}

impl SdkOut {
    /// Spawns the writer thread over `writer`; `max_queued_bytes` caps queued-but-unwritten bytes.
    pub(in crate::commands::run) fn new<W: Write + Send + 'static>(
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
    pub(in crate::commands::run) fn stdout() -> io::Result<Self> {
        Self::new(open_stdout()?, SDK_OUT_MAX_QUEUED_BYTES)
    }

    pub(in crate::commands::run) fn set_deadline(&self, deadline: Instant) {
        assert!(
            self.0.state.deadline.set(deadline).is_ok(),
            "one deadline per SDK run"
        );
    }

    pub(in crate::commands::run) fn deadline(&self) -> Option<Instant> {
        self.0.state.deadline.get().copied()
    }

    /// Latch the shutdown deadline once a signal arrives and wake both async
    /// `watch` waiters and the blocking `Condvar` drain loop.
    pub(in crate::commands::run) fn trigger_shutdown(&self) {
        let now = Instant::now();
        let tokio_target = match self.deadline() {
            Some(run_dl) => run_dl.min(now + STDOUT_DRAIN_GRACE),
            None => now + STDOUT_DRAIN_GRACE,
        };
        // Hold `lines` while updating the watch and notifying the condvar so
        // `shutdown_inner` cannot miss a wakeup before entering `wait_timeout`.
        let _queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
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
        self.0.condvar.notify_all();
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
    pub(super) fn is_shutdown_triggered(&self) -> bool {
        self.0.state.shutdown_deadline.borrow().is_some()
    }

    /// Close admission without waiting on the stdout writer thread.
    pub(super) fn close_clean_nonblocking(&self) {
        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.0.state.event_capacity.close();
        self.0.condvar.notify_all();
    }

    /// Subscribe to monotonic `shutdown_deadline` updates triggered by OS signals.
    pub(in crate::commands::run) fn subscribe_shutdown_deadline(
        &self,
    ) -> watch::Receiver<Option<Instant>> {
        self.0.state.shutdown_deadline.subscribe()
    }

    pub(super) fn effective_deadline(
        &self,
        shutdown_dl: Option<Instant>,
        fallback: Instant,
    ) -> Instant {
        match (self.deadline(), shutdown_dl) {
            (Some(r), Some(s)) => r.min(s),
            (Some(r), None) => r,
            (None, Some(s)) => s,
            (None, None) => fallback,
        }
    }

    pub(in crate::commands::run) fn is_broken(&self) -> bool {
        self.0.state.is_broken()
    }

    /// Resolves once the broken latch is set (immediately if already set).
    pub(in crate::commands::run) async fn broken(&self) {
        let mut latch = self.0.state.broken.subscribe();
        // `self` keeps the sender alive, so the wait only ends on the latch.
        if latch.wait_for(|broken| *broken).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
