//! Hook calls that outlive their call or the connection.

use super::*;

const SDK_HOOK_CONTEXT: HookContext<'static> = HookContext {
    run_id: "run_test",
    node_id: "helper#1",
    agent_name: "helper",
    depth: 0,
    iteration: 0,
};

async fn flush_hook_frames(out: &SdkOut) {
    // A receipt for the next FIFO frame makes the hook IDs readable without closing stdout.
    let barrier = StdoutFrame::json(&json!({"type": "barrier"}), FrameGate::None).unwrap();
    let receipt = out.enqueue_frame(barrier).expect("queue writer barrier");
    assert!(
        tokio::time::timeout(STEP_BOUND, wait_for_flush(receipt))
            .await
            .expect("flush the writer barrier")
            .expect("barrier was written")
    );
}

#[tokio::test]
async fn sdk_hook_bridge_cancel_ignores_a_later_answer_for_that_call() {
    let capture = CapturedFrames::default();
    let out = SdkOut::new(capture.clone(), 4096).expect("start writer");
    let (mut session, requests) = session_with_output(out.clone());
    let hub = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone()));
    session.hooks = Some(Arc::clone(&hub));
    let sibling = HookContext {
        node_id: "helper#2",
        ..SDK_HOOK_CONTEXT
    };
    let mut held = hub.before_llm_call(&SDK_HOOK_CONTEXT, LlmCallKind::Turn);
    let mut sibling = hub.before_llm_call(&sibling, LlmCallKind::Turn);
    assert_eq!(poll_once(&mut held).await, Poll::Pending);
    assert_eq!(poll_once(&mut sibling).await, Poll::Pending);

    flush_hook_frames(&out).await;
    let frames: Vec<Value> = std::str::from_utf8(&capture.0.lock().unwrap())
        .expect("UTF-8 SDK output")
        .lines()
        .map(|line| serde_json::from_str(line).expect("SDK frame"))
        .collect();
    let [held_frame, sibling_frame, marker] = frames.as_slice() else {
        panic!("expected the two hook frames and the barrier: {frames:?}");
    };
    assert_eq!(held_frame["node_id"], SDK_HOOK_CONTEXT.node_id);
    assert_eq!(sibling_frame["node_id"], "helper#2");
    assert_eq!(marker["type"], "barrier");

    for request in [
        frame(
            json!({"type": "call", "id": 41, "kind": "agent", "name": "helper",
            "payload": {"prompt": "Find Ada"}}),
        ),
        Ok(Incoming::Cancel { id: fixture_id(41) }),
        Ok(Incoming::HookResult {
            id: fixture_id(held_frame["id"].as_u64().expect("held hook ID")),
            abort: Some("late".into()),
        }),
        Ok(Incoming::HookResult {
            id: fixture_id(sibling_frame["id"].as_u64().expect("sibling hook ID")),
            abort: None,
        }),
    ] {
        requests.try_send(request).expect("queue SDK request");
    }

    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    let call = next_call(&mut script).await;
    assert_eq!(call.node_id(), SDK_HOOK_CONTEXT.node_id);
    // The sibling's answer comes last, so the late one has been read by now.
    let answered = tokio::time::timeout(STEP_BOUND, sibling)
        .await
        .expect("the bridge reads every hook answer");
    assert_eq!(answered, Ok(()));
    assert_eq!(poll_once(&mut held).await, Poll::Pending);

    drop(requests);
    let result = bridge_result(script, handle).await;
    assert!(matches!(result, Err(ScriptError::Cancelled)), "{result:?}");
    assert_eq!(poll_once(&mut held).await, Poll::Pending);
}

#[tokio::test]
async fn sdk_hook_session_bridge_eof_fails_an_independently_held_hook_closed() {
    let out = SdkOut::new(io::sink(), 4096).expect("start writer");
    let (mut session, requests) = session_with_output(out.clone());
    let hub = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out));
    session.hooks = Some(Arc::clone(&hub));
    let mut waiter = hub.before_llm_call(&SDK_HOOK_CONTEXT, LlmCallKind::Turn);
    assert_eq!(poll_once(&mut waiter).await, Poll::Pending);

    let (mut script, handle) = start_bridge(session, &Arc::new(Redactor::default()));
    drop(requests);
    let ended = tokio::time::timeout(STEP_BOUND, script.next())
        .await
        .expect("the bridge ends after EOF");
    assert!(
        matches!(
            ended,
            Some(ScriptEvent::Finished(Err(ScriptError::Cancelled)))
        ),
        "{ended:?}"
    );

    assert_eq!(
        poll_once(&mut waiter).await,
        Poll::Ready(Err(HookAbort::new("the SDK host disconnected")))
    );
    stop_bridge(handle).await;
}
