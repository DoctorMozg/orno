mod admission;
mod cap;
mod failure;
mod lines;
mod shutdown;

use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::OwnedSemaphorePermit;

use super::writer::{EVENT_CAPACITY, SDK_OUT_MAX_QUEUED_BYTES};
use super::*;
use crate::commands::run::shared::STDOUT_DRAIN_GRACE;
use crate::commands::run::stdout_frame::{FrameGate, StdoutFrame};

pub(in crate::commands::run) fn queue_is_locked(out: &SdkOut) -> bool {
    match out.0.lines.try_lock() {
        Ok(_) => false,
        Err(std::sync::TryLockError::WouldBlock) => true,
        Err(error) => panic!("SDK queue lock: {error}"),
    }
}

pub(in crate::commands::run) fn hold_available_event_permits(out: &SdkOut) -> OwnedSemaphorePermit {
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

fn plain_frame(line: &[u8]) -> StdoutFrame {
    StdoutFrame::new(line.to_vec(), FrameGate::None)
}

struct FailWriter;

impl Write for FailWriter {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn queue_deadline_shutdown_and_close_paths() {
    let out = SdkOut::new(Vec::<u8>::new(), BIG_CAP).expect("sdk out");
    let now = tokio::time::Instant::now();
    let soon = now + Duration::from_secs(1);
    let later = now + Duration::from_secs(5);

    assert!(!out.is_shutdown_triggered());
    assert!(!out.is_broken());
    assert_eq!(out.effective_deadline(None, later), later);
    assert_eq!(out.effective_deadline(Some(soon), later), soon);

    let rx = out.subscribe_shutdown_deadline();
    assert!(rx.borrow().is_none());
    out.trigger_shutdown();
    assert!(out.is_shutdown_triggered());
    let first = *rx.borrow();
    assert!(first.is_some());
    // Calling trigger_shutdown again with a non-earlier target leaves it unchanged.
    out.trigger_shutdown();
    assert_eq!(*rx.borrow(), first);

    out.set_deadline(soon);
    assert_eq!(out.effective_deadline(None, later), soon);
    assert_eq!(out.effective_deadline(Some(later), later), soon);
    out.trigger_shutdown();
    assert!(out.remaining_drain_grace() <= Duration::from_secs(1));

    out.close_clean_nonblocking();
    assert!(!out.is_broken());

    let broken_out = SdkOut::new(FailWriter, BIG_CAP).expect("broken out");
    drop(broken_out.enqueue_line(plain_frame(b"{\"type\":\"ping\"}\n")));
    tokio::time::timeout(Duration::from_secs(2), broken_out.broken())
        .await
        .expect("broken latch fires");
    assert!(broken_out.is_broken());
}
