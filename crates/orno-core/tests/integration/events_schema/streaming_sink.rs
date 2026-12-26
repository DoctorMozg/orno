//! The sink that writes events as they happen.

use std::io::ErrorKind;
use std::sync::PoisonError;

use tokio::sync::Barrier;

use super::*;

fn sample_run_started(run_id: &str) -> Event {
    Event::RunStarted {
        run_id: s(run_id),
        orno_version: s(env!("CARGO_PKG_VERSION")),
    }
}

struct SharedBufferWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    flushes: Arc<AtomicUsize>,
}

impl Write for SharedBufferWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes.fetch_add(1, Ordering::Release);
        Ok(())
    }
}

fn parse_envelopes(buf: &Mutex<Vec<u8>>) -> Vec<EventEnvelope> {
    let bytes = buf.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let text = String::from_utf8(bytes).expect("NDJSON output is valid UTF-8");
    text.lines()
        .map(|line| serde_json::from_str::<EventEnvelope>(line).expect("valid envelope line"))
        .collect()
}

struct SlowWriter {
    started: Arc<Notify>,
    write_in_progress: Arc<AtomicBool>,
    write_finished: Arc<AtomicBool>,
    flush_finished: Arc<AtomicBool>,
    timed_out: Arc<AtomicBool>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl Write for SlowWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.write_finished.load(Ordering::Acquire) {
            self.write_in_progress.store(true, Ordering::Release);
            self.started.notify_one();
            let (lock, cvar) = &*self.gate;
            let guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            let (guard, _) = cvar
                .wait_timeout_while(guard, Duration::from_secs(1), |allow| !*allow)
                .unwrap_or_else(PoisonError::into_inner);
            let hit_timeout = !*guard;
            drop(guard);
            if hit_timeout {
                self.timed_out.store(true, Ordering::Release);
            }
            self.write_in_progress.store(false, Ordering::Release);
            self.write_finished.store(true, Ordering::Release);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_finished.store(true, Ordering::Release);
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn streaming_sink_slow_writer_does_not_block_async_heartbeat() {
    let started = Arc::new(Notify::new());
    let write_in_progress = Arc::new(AtomicBool::new(false));
    let write_finished = Arc::new(AtomicBool::new(false));
    let flush_finished = Arc::new(AtomicBool::new(false));
    let timed_out = Arc::new(AtomicBool::new(false));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));

    let sink = StreamingSink::new(Box::new(SlowWriter {
        started: Arc::clone(&started),
        write_in_progress: Arc::clone(&write_in_progress),
        write_finished: Arc::clone(&write_finished),
        flush_finished: Arc::clone(&flush_finished),
        timed_out: Arc::clone(&timed_out),
        gate: Arc::clone(&gate),
    }));

    let heartbeat = tokio::spawn({
        let started = Arc::clone(&started);
        let write_in_progress = Arc::clone(&write_in_progress);
        let gate = Arc::clone(&gate);
        async move {
            started.notified().await;
            let mut ticks_during_write = 0u32;
            while write_in_progress.load(Ordering::Acquire) {
                ticks_during_write += 1;
                tokio::task::yield_now().await;
                if ticks_during_write >= 3 {
                    let (lock, cvar) = &*gate;
                    {
                        let mut allow = lock.lock().unwrap_or_else(PoisonError::into_inner);
                        *allow = true;
                    }
                    cvar.notify_all();
                    break;
                }
            }
            ticks_during_write
        }
    });

    sink.record(sample_run_started("run_slow")).await;
    assert!(
        write_finished.load(Ordering::Acquire),
        "record().await must settle write before returning"
    );
    assert!(
        flush_finished.load(Ordering::Acquire),
        "record().await must settle flush before returning"
    );

    let ticks = heartbeat.await.expect("heartbeat task completes");
    assert!(
        !timed_out.load(Ordering::Acquire),
        "slow writer hit safety timeout because async heartbeat was starved"
    );
    assert!(
        ticks >= 3,
        "expected at least 3 heartbeat ticks during slow write, got {ticks}"
    );
    assert!(!sink.is_broken());
}

#[tokio::test]
async fn streaming_sink_sequential_writes_are_ordered_monotonic_and_flushed_before_return() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let flushes = Arc::new(AtomicUsize::new(0));
    let sink = StreamingSink::new(Box::new(SharedBufferWriter {
        buf: Arc::clone(&buf),
        flushes: Arc::clone(&flushes),
    }));

    for (index, run_id) in ["run_1", "run_2", "run_3"].into_iter().enumerate() {
        let expected_count = index + 1;
        sink.record(sample_run_started(run_id)).await;

        assert_eq!(
            flushes.load(Ordering::Acquire),
            expected_count,
            "event {expected_count} must be flushed before record().await returns"
        );
        let envelopes = parse_envelopes(&buf);
        assert_eq!(envelopes.len(), expected_count);
        let seqs: Vec<u64> = envelopes.iter().map(|env| env.seq).collect();
        let expected_end = u64::try_from(expected_count).expect("fits u64");
        assert_eq!(seqs, (1..=expected_end).collect::<Vec<_>>());
        assert!(matches!(
            &envelopes[index].event,
            Event::RunStarted { run_id: recorded, .. } if recorded == run_id
        ));
    }

    assert!(!sink.is_broken());
}

#[rstest]
#[case::concurrent(24, "run")]
#[case::bounded_burst(128, "burst")]
#[tokio::test]
async fn streaming_sink_concurrent_writes_preserve_monotonic_seq_and_wire_order(
    #[case] count: usize,
    #[case] prefix: &str,
) {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let flushes = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(StreamingSink::new(Box::new(SharedBufferWriter {
        buf: Arc::clone(&buf),
        flushes: Arc::clone(&flushes),
    })));
    let barrier = Arc::new(Barrier::new(count));

    let mut handles = Vec::with_capacity(count);
    for i in 0..count {
        let sink = Arc::clone(&sink);
        let barrier = Arc::clone(&barrier);
        let run_id = format!("{prefix}_{i}");
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            sink.record(sample_run_started(&run_id)).await;
        }));
    }
    for handle in handles {
        handle.await.expect("writer task succeeds");
    }

    assert!(!sink.is_broken());
    assert_eq!(flushes.load(Ordering::Acquire), count);
    let envelopes = parse_envelopes(&buf);
    assert_eq!(envelopes.len(), count);
    let seqs: Vec<u64> = envelopes.iter().map(|env| env.seq).collect();
    let expected_end = u64::try_from(count).expect("fits u64");
    assert_eq!(seqs, (1..=expected_end).collect::<Vec<_>>());

    let run_ids: BTreeSet<String> = envelopes
        .into_iter()
        .map(|env| match env.event {
            Event::RunStarted { run_id, .. } => run_id,
            other => panic!("unexpected event: {other:?}"),
        })
        .collect();
    assert_eq!(run_ids.len(), count);
}

enum FailSecondPhase {
    FirstEvent,
    FailNextEvent,
    AcceptAfterFailure,
}

struct FailOnSecondWriteWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    phase: FailSecondPhase,
}

impl Write for FailOnSecondWriteWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        match self.phase {
            FailSecondPhase::FirstEvent | FailSecondPhase::AcceptAfterFailure => {
                self.buf
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend_from_slice(data);
                Ok(data.len())
            },
            FailSecondPhase::FailNextEvent => {
                self.phase = FailSecondPhase::AcceptAfterFailure;
                Err(io::Error::new(ErrorKind::BrokenPipe, "second write failed"))
            },
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if matches!(self.phase, FailSecondPhase::FirstEvent) {
            self.phase = FailSecondPhase::FailNextEvent;
        }
        Ok(())
    }
}

#[tokio::test]
async fn streaming_sink_write_error_latches_sticky_broken_state() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = StreamingSink::new(Box::new(FailOnSecondWriteWriter {
        buf: Arc::clone(&buf),
        phase: FailSecondPhase::FirstEvent,
    }));

    assert!(!sink.is_broken(), "fresh sink must not report broken");

    sink.record(sample_run_started("run_1")).await;
    assert!(!sink.is_broken(), "first write should succeed");

    sink.record(sample_run_started("run_2")).await;
    assert!(sink.is_broken(), "write error must latch broken state");

    sink.record(sample_run_started("run_3")).await;
    assert!(
        sink.is_broken(),
        "broken state must remain latched even after subsequent successful writes"
    );

    let envelopes = parse_envelopes(&buf);
    assert!(!envelopes.is_empty(), "first event must have been written");
    assert_eq!(envelopes[0].seq, 1);
    assert!(matches!(
        &envelopes[0].event,
        Event::RunStarted { run_id, .. } if run_id == "run_1"
    ));
}

struct FailOnSecondFlushWriter {
    buf: Arc<Mutex<Vec<u8>>>,
    flushes: usize,
}

impl Write for FailOnSecondFlushWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        if self.flushes == 2 {
            return Err(io::Error::new(ErrorKind::BrokenPipe, "second flush failed"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn streaming_sink_flush_error_latches_sticky_broken_state() {
    let buf = Arc::new(Mutex::new(Vec::new()));
    let sink = StreamingSink::new(Box::new(FailOnSecondFlushWriter {
        buf: Arc::clone(&buf),
        flushes: 0,
    }));

    assert!(!sink.is_broken(), "fresh sink must not report broken");

    sink.record(sample_run_started("run_1")).await;
    assert!(!sink.is_broken(), "first event write and flush should pass");

    sink.record(sample_run_started("run_2")).await;
    assert!(sink.is_broken(), "flush error must latch broken state");

    sink.record(sample_run_started("run_3")).await;
    assert!(
        sink.is_broken(),
        "broken state must remain latched after flush failure even if later writes succeed"
    );

    let envelopes = parse_envelopes(&buf);
    assert!(
        envelopes.len() >= 2,
        "first two writes succeeded before second flush failed: {envelopes:?}"
    );
    assert_eq!(envelopes[0].seq, 1);
    assert_eq!(envelopes[1].seq, 2);
}
