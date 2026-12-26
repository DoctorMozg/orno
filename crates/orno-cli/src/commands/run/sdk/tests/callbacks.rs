//! When a callback call is written, retried or retired.

use super::*;

#[tokio::test]
async fn callback_frame_is_the_tool_call_frame_of_a_pending_call() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
    let id = call.id;

    let frame = callback_frame(&hub, call).map(|frame| serde_json::to_value(frame).unwrap());

    assert_eq!(
        frame,
        Some(json!({
            "type": "tool_call",
            "id": id,
            "tool": "lookup",
            "args": {"q": "ada"},
            "agent_node_id": "helper#1",
        }))
    );
}

#[tokio::test]
async fn callback_frame_skips_a_call_queued_before_its_node_was_cancelled() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;

    hub.cancel_node("helper#1");

    assert!(callback_frame(&hub, call).is_none());
}

#[tokio::test]
async fn pending_callback_cannot_start_at_the_run_deadline() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
    let id = call.id;
    let frame = StdoutFrame::json(
        &callback_frame(&hub, call).expect("pending callback"),
        FrameGate::Callback {
            id,
            hub: Arc::clone(&hub),
        },
    )
    .expect("callback frame");
    let deadline = OnceLock::from(tokio::time::Instant::now());
    let mut stdout = ControlledStdout {
        available: usize::MAX,
        ..ControlledStdout::default()
    };

    let sent = frame
        .write_to(&mut stdout, &deadline, |_| panic!("stdout is writable"))
        .expect("expiry skips the callback without failing stdout");
    assert!(!sent, "a pending callback must not start after expiry");
    assert_eq!(stdout.attempts, 0);
    assert!(stdout.bytes.is_empty());
}

#[tokio::test]
async fn callback_retry_at_the_deadline_preserves_closing_output() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
    let id = call.id;
    let frame = StdoutFrame::json(
        &callback_frame(&hub, call).expect("pending callback"),
        FrameGate::Callback {
            id,
            hub: Arc::clone(&hub),
        },
    )
    .expect("callback frame");
    let before = tokio::time::Instant::now();
    let limit = before + Duration::from_millis(1);
    let deadline = OnceLock::from(limit);
    let waited = std::cell::Cell::new(false);
    let sampled_retry = std::cell::Cell::new(false);
    let now = || {
        if waited.get() && sampled_retry.replace(true) {
            limit
        } else {
            before
        }
    };
    let mut stdout = ControlledStdout::default();
    let sent = frame
        .write_with_clock(
            &mut stdout,
            &deadline,
            |_| assert!(!waited.replace(true), "one capacity wait"),
            now,
        )
        .expect("a zero-byte callback must not fail stdout");
    assert!(!sent);
    assert!(waited.get() && sampled_retry.get());
    assert_eq!(stdout.attempts, 2);
    assert!(stdout.bytes.is_empty());

    stdout.available = usize::MAX;
    let finished = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
        .expect("finished frame");
    assert!(
        finished
            .write_with_clock(
                &mut stdout,
                &deadline,
                |_| panic!("stdout is writable"),
                now
            )
            .expect("closing frame drains after the callback is skipped")
    );
    assert_eq!(stdout.bytes, finished.line);
}

#[tokio::test]
async fn callback_cutoff_arbitrates_the_first_byte() {
    for available in [0, 1] {
        for cancel in [false, true] {
            let (hub, mut calls) = CallbackHub::new();
            let handler = lookup(&hub);
            let bash_env = BashEnv::default();
            let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
            let id = call.id;
            let frame = StdoutFrame::json(
                &callback_frame(&hub, call).expect("pending callback"),
                FrameGate::Callback {
                    id,
                    hub: Arc::clone(&hub),
                },
            )
            .expect("callback frame");
            let bytes = frame.line.clone();
            let mut stdout = ControlledStdout {
                available,
                ..ControlledStdout::default()
            };
            let accepted = frame
                .write_step(0, || stdout.write(&bytes))
                .expect("one write attempt")
                .expect("dispatch is still open");
            assert_eq!(accepted, available);

            if cancel {
                hub.cancel_node("helper#1");
            } else {
                let _cutoff = hub.close_dispatch();
                assert_eq!(hub.is_pending(id), accepted > 0);
            }
            stdout.available = bytes.len();
            let rest = frame
                .write_step(accepted, || stdout.write(&bytes[accepted..]))
                .expect("retry");
            if available == 0 {
                assert_eq!(rest, None);
                assert!(stdout.bytes.is_empty());
                assert_eq!(stdout.attempts, 1);
            } else {
                assert_eq!(rest, Some(bytes.len() - accepted));
                assert_eq!(stdout.bytes, bytes);
            }
        }
    }
}
