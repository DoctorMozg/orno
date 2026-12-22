//! `StreamingSink` — production-path `EventSink` for `orno run`. Each
//! `record` call serializes the envelope to NDJSON and flushes it to
//! the underlying writer on a single ordered blocking worker, so stdout
//! stays tailable in real time without blocking Tokio async workers.
//! `InMemorySink` is retained for tests that need to snapshot the event
//! stream.
//!
//! A bounded channel orders incoming events and applies backpressure;
//! one active `spawn_blocking` worker drains the queue until idle and
//! owns both `next_seq` and the writer so `seq` and wire order stay in
//! lockstep.

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};

use super::sink::EventSink;
use super::{Event, EventEnvelope};

/// Bounded capacity of pending write jobs awaiting the blocking worker.
const QUEUE_CAPACITY: usize = 64;

struct Inner {
    writer: Box<dyn Write + Send>,
    next_seq: u64,
    broken: bool,
}

struct WriteJob {
    event: Event,
    ack: oneshot::Sender<()>,
}

enum WorkerState {
    Idle {
        inner: Inner,
        rx: mpsc::Receiver<WriteJob>,
    },
    Running,
}

/// Production [`EventSink`] that serializes envelopes to NDJSON and flushes
/// each line on an ordered blocking worker so slow writers do not stall
/// async tasks.
pub struct StreamingSink {
    tx: mpsc::Sender<WriteJob>,
    worker: Arc<Mutex<WorkerState>>,
    /// Set the first time serialization, write, flush, or the worker panics.
    /// `record` returns `()`, so a downstream EPIPE (operator closed the
    /// consumer of `orno run | jq …`) cannot reach the runner in-band — the
    /// CLI checks this flag after the run so the process exits non-zero.
    broken: Arc<AtomicBool>,
}

impl StreamingSink {
    /// Wrap an arbitrary writer. Production wiring uses `stdout()`;
    /// tests can pass a buffer to assert on the rendered NDJSON.
    #[must_use]
    pub fn new(writer: Box<dyn Write + Send>) -> Self {
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        Self {
            tx,
            worker: Arc::new(Mutex::new(WorkerState::Idle {
                inner: Inner {
                    writer,
                    next_seq: 0,
                    broken: false,
                },
                rx,
            })),
            broken: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Convenience ctor for the `orno run` wiring: write NDJSON to
    /// process stdout.
    #[must_use]
    pub fn stdout() -> Self {
        Self::new(Box::new(std::io::stdout()))
    }

    /// True when at least one envelope failed to reach the
    /// underlying writer (most commonly EPIPE from a closed
    /// downstream consumer). Latches once set; the CLI bails on
    /// `true` so `orno run | head -n1` exits non-zero rather than
    /// pretending the run produced a complete NDJSON stream.
    #[must_use]
    pub fn is_broken(&self) -> bool {
        self.broken.load(Ordering::Acquire)
    }

    fn ensure_worker_running(&self) {
        let taken = {
            let mut state = self
                .worker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match std::mem::replace(&mut *state, WorkerState::Running) {
                WorkerState::Idle { inner, rx } => Some((inner, rx)),
                WorkerState::Running => None,
            }
        };
        if let Some((inner, rx)) = taken {
            let worker = Arc::clone(&self.worker);
            let broken = Arc::clone(&self.broken);
            drop(tokio::task::spawn_blocking(move || {
                drain_loop(inner, rx, &worker, &broken);
            }));
        }
    }
}

struct PanicGuard<'a> {
    broken: &'a AtomicBool,
    disarmed: bool,
}

impl Drop for PanicGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            self.broken.store(true, Ordering::Release);
        }
    }
}

fn drain_loop(
    mut inner: Inner,
    mut rx: mpsc::Receiver<WriteJob>,
    worker: &Mutex<WorkerState>,
    broken: &AtomicBool,
) {
    let mut panic_guard = PanicGuard {
        broken,
        disarmed: false,
    };
    loop {
        let job = match rx.try_recv() {
            Ok(job) => job,
            Err(TryRecvError::Empty) => {
                let mut state = worker
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Re-check under the worker lock so a job sent just before we
                // parked cannot be left stranded without an active worker.
                match rx.try_recv() {
                    Ok(job) => job,
                    Err(TryRecvError::Empty) => {
                        *state = WorkerState::Idle { inner, rx };
                        panic_guard.disarmed = true;
                        return;
                    },
                    Err(TryRecvError::Disconnected) => {
                        panic_guard.disarmed = true;
                        return;
                    },
                }
            },
            Err(TryRecvError::Disconnected) => {
                panic_guard.disarmed = true;
                return;
            },
        };
        process_job(&mut inner, job, broken);
    }
}

fn process_job(inner: &mut Inner, job: WriteJob, broken: &AtomicBool) {
    let WriteJob { event, ack } = job;
    if inner.broken {
        let _ = ack.send(());
        return;
    }
    // Build the envelope at a tentative seq, but commit the counter
    // only after serialization succeeds. Bumping `next_seq` first and
    // then dropping on a serde failure leaves a hole in the seq
    // sequence — replay's strict-monotonic invariant treats holes as
    // dropped events and aborts the tape.
    let tentative_seq = inner.next_seq + 1;
    let envelope = EventEnvelope::new(tentative_seq, event);
    let line = match serde_json::to_string(&envelope) {
        Ok(line) => line,
        Err(e) => {
            tracing::warn!(
                error = %e,
                seq = tentative_seq,
                "failed to serialize event envelope; seq not advanced",
            );
            inner.broken = true;
            broken.store(true, Ordering::Release);
            let _ = ack.send(());
            return;
        },
    };
    inner.next_seq = tentative_seq;
    if let Err(e) = inner
        .writer
        .write_all(line.as_bytes())
        .and_then(|()| inner.writer.write_all(b"\n"))
        .and_then(|()| inner.writer.flush())
    {
        tracing::warn!(error = %e, "failed to write event envelope to stream");
        inner.broken = true;
        broken.store(true, Ordering::Release);
    }
    let _ = ack.send(());
}

#[async_trait]
impl EventSink for StreamingSink {
    #[tracing::instrument(skip(self, event))]
    async fn record(&self, event: Event) {
        let Ok(permit) = self.tx.reserve().await else {
            self.broken.store(true, Ordering::Release);
            return;
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        permit.send(WriteJob { event, ack: ack_tx });
        // No `.await` between enqueue and worker activation so task
        // cancellation cannot strand a queued job without a running worker.
        self.ensure_worker_running();
        if ack_rx.await.is_err() {
            self.broken.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::io::ErrorKind;

    /// Writer that fails every `write_all`. Stand-in for a closed
    /// downstream pipe so the test does not depend on `dup2`/EPIPE
    /// plumbing.
    struct FailingWriter;

    impl Write for FailingWriter {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(ErrorKind::BrokenPipe, "test EPIPE"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn is_broken_starts_false_and_latches_after_write_failure() {
        // The CLI relies on this latch to convert a swallowed EPIPE
        // (record returns `()`) into a non-zero exit. Without the
        // latch, a downstream `head -n1` would silently succeed even
        // though the bulk of the run never reached the consumer.
        let sink = StreamingSink::new(Box::new(FailingWriter));
        assert!(!sink.is_broken(), "fresh sink should not report broken");

        sink.record(Event::RunStarted {
            run_id: "run_test".to_string(),
            orno_version: "3.0.0".to_string(),
        })
        .await;

        assert!(
            sink.is_broken(),
            "is_broken must latch after a failed write"
        );
    }

    /// Writer that always succeeds. Confirms the broken flag stays
    /// false on a clean run — guards against a regression where the
    /// flag is set unconditionally.
    struct OkWriter;

    impl Write for OkWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn is_broken_stays_false_when_writes_succeed() {
        let sink = StreamingSink::new(Box::new(OkWriter));
        sink.record(Event::RunStarted {
            run_id: "run_test".to_string(),
            orno_version: "3.0.0".to_string(),
        })
        .await;
        assert!(
            !sink.is_broken(),
            "clean writes must not latch the broken flag"
        );
    }
}
