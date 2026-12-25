use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use super::*;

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
    let frame = |line: &[u8]| StdoutFrame::new(line.to_vec(), super::super::sdk::FrameGate::None);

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
    let frame = |line: &[u8]| StdoutFrame::new(line.to_vec(), super::super::sdk::FrameGate::None);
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
    assert!(!queue_is_locked(&out));

    let mut locked = None;
    let (admitted, _) = out
        .enqueue_settlement_with_hook(
            admission,
            |_push| {
                locked = Some(queue_is_locked(&out));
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
