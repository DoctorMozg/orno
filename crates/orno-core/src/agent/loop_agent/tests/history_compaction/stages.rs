//! Middleware stages on the summary request.

use super::*;

/// A registered stage runs on the summary call too, and what it adds there is still protected.
#[tokio::test]
async fn registered_stages_run_on_the_summary_call_and_stay_protected() {
    let transport = Arc::new(CapturingTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("read c1"),
        summary("done"),
    ]));
    let stage = Arc::new(SummaryLeakStage::default());
    let mut req = capped_request(OnHistoryOverflow::Summarize, 2);
    req.middleware = resolved_pii(&[email_rule()]);

    let out = agent(transport.clone(), Arc::new(InMemorySink::new()))
        .with_middleware_stage(stage.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("loop must complete");

    assert_eq!(out.content, "done");
    let calls = [
        LlmCallKind::Turn,
        LlmCallKind::Turn,
        LlmCallKind::Summary,
        LlmCallKind::Turn,
    ];
    assert_eq!(*stage.requests.lock().expect("poisoned"), calls);
    assert_eq!(*stage.responses.lock().expect("poisoned"), calls);
    let prompt = transport.summary_prompt();
    assert!(
        !prompt.contains(SYNTHETIC_EMAIL) && !prompt.contains("[REDACTED:EMAIL]"),
        "{prompt}"
    );
    let requests = transport.requests();
    let after = format!("{:?}", requests.last().expect("final turn").messages);
    assert!(after.contains("read c1 owner [REDACTED:EMAIL]"), "{after}");
    assert!(!after.contains(SYNTHETIC_EMAIL), "{after}");
}
