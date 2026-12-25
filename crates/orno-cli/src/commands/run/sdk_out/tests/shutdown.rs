//! Shutdown and its grace period.

use super::*;
use crate::commands::Interrupted;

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
        sdk::send_finished(&out, &finished_outcome),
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
