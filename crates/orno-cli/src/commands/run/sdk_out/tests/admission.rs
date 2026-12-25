//! How a settlement gets its place in the queue.

use super::*;

#[tokio::test]
async fn settlement_batch_enforces_existing_stdout_byte_cap() {
    const FULL: usize = b"first\nevent\ntail\nreply\n".len();
    let frame = |line: &[u8]| StdoutFrame::new(line.to_vec(), sdk::FrameGate::None);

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
    let frame = |line: &[u8]| StdoutFrame::new(line.to_vec(), sdk::FrameGate::None);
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
    let handle = thread::spawn(move || {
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
