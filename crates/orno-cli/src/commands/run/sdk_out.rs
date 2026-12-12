//! SDK stdout: one ordered, byte-capped queue of frames drained by the `orno-sdk-stdout` thread.

use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, oneshot, watch};
use tokio::time::{Instant, timeout_at};

use super::js::STREAM_WRITE_FAILED;
use super::sdk::{StdoutFrame, open_stdout};
use crate::commands::Interrupted;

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

struct Queue {
    state: Arc<WriterState>,
    max_queued_bytes: usize,
    /// Taken by `shutdown`, which closes the queue for every clone at once.
    lines: Mutex<Option<mpsc::Sender<QueuedFrames>>>,
    shutdown: Mutex<Shutdown>,
    #[cfg(test)]
    settlement_checkpoint: Mutex<Option<tests::AdmissionCheckpoint>>,
}

/// What the writer thread shares with the producers.
struct WriterState {
    queued_bytes: AtomicUsize,
    broken: watch::Sender<bool>,
    deadline: OnceLock<Instant>,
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

struct Shutdown {
    /// Receives a marker only when the write loop returns normally.
    writer_done: mpsc::Receiver<()>,
    result: Option<Drain>,
}

struct WriterExitGuard<'a>(Option<&'a WriterState>);

impl Drop for WriterExitGuard<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.0 {
            state.latch();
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

impl SdkOut {
    /// Spawns the writer thread over `writer`; `max_queued_bytes` caps queued-but-unwritten bytes.
    pub(super) fn new<W: Write + Send + 'static>(
        writer: W,
        max_queued_bytes: usize,
    ) -> io::Result<Self> {
        let (lines, receiver) = mpsc::channel();
        let (done, writer_done) = mpsc::channel::<()>();
        let state = Arc::new(WriterState {
            queued_bytes: AtomicUsize::new(0),
            broken: watch::Sender::new(false),
            deadline: OnceLock::new(),
            event_capacity: Arc::new(Semaphore::new(EVENT_CAPACITY)),
        });
        let writer_state = Arc::clone(&state);
        thread::Builder::new()
            .name("orno-sdk-stdout".to_string())
            .spawn(move || {
                let mut exit = WriterExitGuard(Some(&writer_state));
                write_lines(writer, &receiver, &writer_state);
                exit.0 = None;
                // A disconnected receiver means shutdown already gave up or the queue is gone.
                let _ = done.send(());
            })?;
        Ok(Self(Arc::new(Queue {
            state,
            max_queued_bytes,
            lines: Mutex::new(Some(lines)),
            shutdown: Mutex::new(Shutdown {
                writer_done,
                result: None,
            }),
            #[cfg(test)]
            settlement_checkpoint: Mutex::new(None),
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

    pub(super) fn enqueue_reserved_event(
        &self,
        permit: OwnedSemaphorePermit,
        frame: StdoutFrame,
    ) -> io::Result<()> {
        self.admit(QueuedFrames::Single(QueuedFrame {
            frame,
            _event: Some(permit),
            written: None,
        }))
    }

    pub(super) async fn reserve_event(&self) -> io::Result<OwnedSemaphorePermit> {
        let state = &self.0.state;
        match Arc::clone(&state.event_capacity).try_acquire_owned() {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::Closed) => Err(io::ErrorKind::BrokenPipe.into()),
            Err(TryAcquireError::NoPermits) => {
                // A runner awaiting an event may not be polling its own deadline.
                tracing::debug!("SDK event publication is waiting for stdout");
                let deadline = self.deadline().expect("SDK run deadline");
                match timeout_at(deadline, Arc::clone(&state.event_capacity).acquire_owned()).await
                {
                    Ok(Ok(permit)) => Ok(permit),
                    Ok(Err(_)) => Err(io::ErrorKind::BrokenPipe.into()),
                    Err(_) => {
                        let error = super::sdk::stdout_timeout();
                        let admission = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
                        let failed = admission.is_some() && state.latch();
                        drop(admission);
                        if failed {
                            tracing::warn!(%error, "SDK stdout drain timed out");
                        }
                        Err(error)
                    },
                }
            },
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
        let frames = SettlementFrames { event, tail, reply };
        self.enqueue_settlement_with(permit, frames, |push| push().map(|()| true))
            .map(|(_, receipt)| receipt)
    }

    pub(super) fn enqueue_settlement_with(
        &self,
        permit: OwnedSemaphorePermit,
        frames: SettlementFrames,
        arbitrate: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<bool>,
    ) -> io::Result<(bool, Option<WriteReceipt>)> {
        let SettlementFrames { event, tail, reply } = frames;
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
        let admitted = self.admit_with(
            QueuedFrames::Settlement(Box::new([Some(event), tail, reply])),
            arbitrate,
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

    fn admit(&self, frames: QueuedFrames) -> io::Result<()> {
        self.admit_with(frames, |push| push().map(|()| true))
            .map(drop)
    }

    fn admit_with(
        &self,
        frames: QueuedFrames,
        arbitrate: impl FnOnce(&mut dyn FnMut() -> io::Result<()>) -> io::Result<bool>,
    ) -> io::Result<bool> {
        #[cfg(test)]
        if matches!(&frames, QueuedFrames::Settlement(_)) {
            tests::reach_admission_checkpoint(self);
        }
        let queue = &*self.0;
        let state = &queue.state;
        let admission = queue.lines.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(sender) = admission.as_ref() else {
            return Err(io::ErrorKind::BrokenPipe.into());
        };
        if state.is_broken() {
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
        let result = arbitrate(&mut || {
            let frames = frames.take().expect("FIFO admission runs once");
            if let Err(queued) =
                state
                    .queued_bytes
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, fits)
            {
                // A gap in the stream is fatal, so every later frame is refused too.
                if state.latch() {
                    overflow = Some(queued);
                }
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            if sender.send(frames).is_err() {
                state.release(bytes.expect("checked admission has a byte count"));
                state.latch();
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            Ok(())
        });
        drop(admission);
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

    /// Closes the queue and waits at most `grace` for the writer to drain. Idempotent: a second
    /// call returns the first call's result without waiting again.
    pub(super) fn shutdown(&self, grace: Duration) -> Drain {
        let mut shutdown = self
            .0
            .shutdown
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(drain) = shutdown.result {
            return drain;
        }
        {
            let mut admission = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
            drop(admission.take());
            self.0.state.event_capacity.close();
        }
        let completion = match shutdown.writer_done.recv_timeout(grace) {
            Ok(()) => Drain::Clean,
            Err(mpsc::RecvTimeoutError::Disconnected) => Drain::Broken,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(
                    sdk.grace_secs = grace.as_secs(),
                    "SDK stdout drain timed out"
                );
                Drain::TimedOut
            },
        };
        let drain = if self.is_broken() {
            Drain::Broken
        } else {
            completion
        };
        tracing::debug!(sdk.drain = ?drain, "SDK stdout shut down");
        shutdown.result = Some(drain);
        drain
    }
}

fn write_lines<W: Write>(mut writer: W, lines: &mpsc::Receiver<QueuedFrames>, state: &WriterState) {
    for QueuedFrame {
        frame,
        _event,
        written,
    } in lines.iter().flat_map(QueuedFrames::into_frames).flatten()
    {
        let result = if state.is_broken() {
            Err(io::ErrorKind::BrokenPipe.into())
        } else {
            frame
                .write_to(&mut writer, &state.deadline, thread::sleep)
                .and_then(|written| {
                    if written {
                        // The platform stdout handles are unbuffered.
                        writer.flush()?;
                    }
                    Ok(written)
                })
        };
        if let Err(error) = &result
            && state.latch()
        {
            let diagnostic = if error.kind() == io::ErrorKind::TimedOut {
                "SDK stdout drain timed out"
            } else {
                "writing SDK stdout failed; dropping the rest of the stream"
            };
            tracing::warn!(%error, message = diagnostic);
        }
        state.release(frame.len());
        if let Some(receipt) = written {
            drop(receipt.send(result));
        }
    }
}

/// Owns the SDK stdout shutdown of `orno sdk-run`; `Drop` is the backstop when `finish` never ran.
pub(super) struct DrainGuard(SdkOut);

impl DrainGuard {
    pub(super) fn new(out: SdkOut) -> Self {
        Self(out)
    }

    /// Drains stdout for at most [`STDOUT_DRAIN_GRACE`]; only a clean drain keeps `result`,
    /// except that an interrupt always keeps its exit code.
    pub(super) async fn finish(self, result: Result<()>) -> Result<()> {
        let out = self.0.clone();
        let drain = tokio::task::spawn_blocking(move || out.shutdown(STDOUT_DRAIN_GRACE))
            .await
            .context("draining SDK stdout")?;
        match result {
            Err(err) if err.downcast_ref::<Interrupted>().is_some() => {
                tracing::info!(sdk.drain = ?drain, "SDK run interrupted");
                Err(err)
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
        self.0.shutdown(STDOUT_DRAIN_GRACE);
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

    pub(super) type AdmissionCheckpoint = (oneshot::Sender<()>, mpsc::Receiver<()>);

    pub(in crate::commands::run) fn pause_settlement_admission(
        out: &SdkOut,
    ) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered, wait) = oneshot::channel();
        let (resume, paused) = mpsc::channel();
        let previous = out
            .0
            .settlement_checkpoint
            .lock()
            .unwrap()
            .replace((entered, paused));
        assert!(previous.is_none(), "only one settlement checkpoint");
        (wait, resume)
    }

    pub(super) fn reach_admission_checkpoint(out: &SdkOut) {
        let checkpoint = out.0.settlement_checkpoint.lock().unwrap().take();
        if let Some((entered, resume)) = checkpoint {
            entered.send(()).expect("test is waiting for FIFO entry");
            resume
                .recv_timeout(Duration::from_secs(5))
                .expect("resume admission");
        }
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
            let _ = done.send(draining.shutdown(Duration::from_secs(5)));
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

    /// `out.shutdown(grace)`, failing the test if it overruns the grace by more than two seconds.
    fn shutdown_within(out: &SdkOut, grace: Duration) -> Drain {
        let out = out.clone();
        within(grace + Duration::from_secs(2), "shutdown", move || {
            out.shutdown(grace)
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
            again.shutdown(Duration::from_secs(10))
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
}
