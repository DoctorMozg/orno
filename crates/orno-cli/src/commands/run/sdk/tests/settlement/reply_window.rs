//! When the window for admitting a reply closes.

use super::*;

#[tokio::test]
async fn reply_window_retires_pre_admission_candidate_after_grace() {
    let window = Arc::new(ReplyWindow::default());
    assert!(window.is_open());
    *window.lock() = ReplyPhase::Grace(tokio::time::Instant::now() + STEP_BOUND);
    assert!(window.is_open());
    window.retire_grace();
    assert!(!window.is_open());

    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let (runner, inputs) = settlement_runner(sink.clone(), redactor.clone());
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call, mut in_flight) = prepare_settlement_call(&out, &redactor, false, settlement);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("candidate ready");

    *in_flight.reply_window.lock() = ReplyPhase::Grace(tokio::time::Instant::now());
    assert!(!in_flight.reply_window.is_open());
    let slot = settlement_slot(&sink).await;
    in_flight
        .commit_reply(slot, &redactor, candidate)
        .expect("retired window skips admission cleanly");
    assert!(in_flight.writing.is_none());
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish run");
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("run finishes");
    assert!(outcome.ok, "{outcome:?}");
    let frames = drain_captured_frames(&out, &captured);
    assert!(
        frames.iter().all(|f| f["type"] != "reply"),
        "retired pre-admission candidate must never emit a reply: {frames:?}"
    );
}

#[test]
fn bridge_teardown_retires_a_reply_in_grace() {
    let bridge = InFlight::default();
    let window = Arc::clone(&bridge.reply_window);
    *window.lock() = ReplyPhase::Grace(tokio::time::Instant::now() + STEP_BOUND);
    assert!(window.is_open());
    drop(bridge);
    assert!(!window.is_open());
}
