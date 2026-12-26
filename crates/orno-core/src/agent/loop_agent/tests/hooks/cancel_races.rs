//! A cancellation while a hook is waiting.

use super::*;

/// One `Respond` call answering the verdict schema.
fn respond_turn() -> (Vec<LlmResponse>, AgentRequest) {
    let script = vec![tool_calls_response(&[(
        "c1",
        "Respond",
        json!({ "verdict": "ok" }),
    )])];
    let mut req = counting_request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 4;
    req.output_schema = Some(verdict_schema());
    (script, req)
}

#[rstest]
#[case::cancel_while_pending(Settlement::CancelPending, Outcome::Cancelled)]
#[case::allow_then_cancel(Settlement::AllowAndCancel, Outcome::Cancelled)]
#[case::abort_then_cancel(Settlement::AbortAndCancel, Outcome::Aborted(Hook::BeforeLlmCall))]
#[tokio::test]
async fn root_before_llm_call_against_cancel(#[case] race: Settlement, #[case] expected: Outcome) {
    let transport = scripted(vec![text_response("never requested")]);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 0, 0);
    let sink = Arc::new(InMemorySink::new());
    let agent =
        agent_with_tools(transport.clone(), sink.clone(), Vec::new()).with_hooks(hooks.clone());

    let run = hooks.run(Arc::new(agent), request(), answer, race).await;

    expected.assert(&run.result);
    assert!(
        transport.prompts_seen().is_empty(),
        "no request may be sent"
    );
    // The completion's own cancel check hides a late stop from the transport, not from the stream.
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::LlmRequestStarted { .. })),
        "no request may start",
    );
}

#[tokio::test]
async fn root_cancel_while_before_dispatch_pending_runs_no_tool() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("never requested"),
    ]);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeDispatch, 0, 0);
    let (agent, tool) = gated_counting_agent(transport.clone(), hooks.clone());

    let run = hooks
        .run(agent, counting_request(), answer, Settlement::CancelPending)
        .await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(tool.calls(), 0);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}

#[tokio::test]
async fn root_before_dispatch_allow_then_cancel_accepts_no_respond() {
    let (script, req) = respond_turn();
    let transport = scripted(script);
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeDispatch, 0, 0);
    let (agent, _) = gated_counting_agent(transport, hooks.clone());

    let run = hooks
        .run(agent, req, answer, Settlement::AllowAndCancel)
        .await;

    Outcome::Cancelled.assert(&run.result);
    let transcript = turns(&run.transcript);
    assert!(
        !transcript
            .iter()
            .any(|t| t.contains(RESPOND_ACCEPTED_RESULT)),
        "no answer may be accepted: {transcript:?}",
    );
    assert_eq!(
        transcript,
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(
        hooks.entries(),
        [(Hook::BeforeLlmCall, 0), (Hook::BeforeDispatch, 0)]
    );
}

#[tokio::test]
async fn root_cancel_while_after_result_pending_keeps_the_result() {
    let transport = scripted(vec![
        tool_calls_response(&[counted("c1"), counted("c2")]),
        text_response("never requested"),
    ]);
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, tool) = gated_counting_agent(transport.clone(), hooks.clone());

    let run = hooks
        .run(agent, counting_request(), answer, Settlement::CancelPending)
        .await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(tool.calls(), 1, "c2 must never run");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {COUNTED}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}

#[tokio::test]
async fn root_accepted_respond_survives_allow_then_cancel() {
    let (script, req) = respond_turn();
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, _) = gated_counting_agent(scripted(script), hooks.clone());

    let run = hooks
        .run(agent, req, answer, Settlement::AllowAndCancel)
        .await;

    let output = run.result.expect("the accepted answer must be returned");
    let answer: Value = serde_json::from_str(&output.content).expect("the answer is JSON");
    assert_eq!(answer, json!({ "verdict": "ok" }));
}

#[tokio::test]
async fn root_cancel_while_respond_after_result_pending() {
    let (script, req) = respond_turn();
    let (hooks, answer) = GatedHooks::gating(Hook::AfterResult, 0, 0);
    let (agent, _) = gated_counting_agent(scripted(script), hooks.clone());

    let run = hooks
        .run(agent, req, answer, Settlement::CancelPending)
        .await;

    Outcome::Cancelled.assert(&run.result);
}

/// Cancels its own call from inside `invoke`, so the loop meets the cancel at `after_result`.
struct SelfCancellingTool(CancelHandle);

#[async_trait]
impl ToolHandler for SelfCancellingTool {
    fn name(&self) -> &str {
        "SelfCancellingTool"
    }
    fn description(&self) -> &str {
        "Cancels the call that invoked it."
    }
    fn schema(&self) -> Value {
        json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.0.cancel();
        Ok("cancelled itself".to_owned())
    }
}

#[tokio::test]
async fn root_cancel_from_a_tool_skips_after_result() {
    let transport = scripted(vec![
        tool_calls_response(&[("c1", "SelfCancellingTool", json!({}))]),
        text_response("never requested"),
    ]);
    let hooks = GatedHooks::open();
    let (handle, signal) = cancel_pair();
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(SelfCancellingTool(handle))];
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .with_hooks(hooks.clone());
    let mut req = counting_request();
    req.allowed_tools = vec!["SelfCancellingTool".into()];
    req.cancel = Some(signal);

    let run = join(spawn_run(Arc::new(agent), req)).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        hooks.entries(),
        [(Hook::BeforeLlmCall, 0), (Hook::BeforeDispatch, 0)],
        "after_result must not be called once the call is cancelled",
    );
    assert_eq!(
        turns(&run.transcript),
        ["user: say hi", "calls: c1", "result c1: cancelled itself"],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}
