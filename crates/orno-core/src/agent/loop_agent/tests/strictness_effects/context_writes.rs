//! The gate on `SetState`.

use super::*;

#[tokio::test]
async fn context_writes_denied_feeds_back_as_tool_result_and_loop_continues() {
    // `ContextSelf` tools are gated by `allow_context_writes`. Like
    // `Mutations` / `Network` denials, a refusal is non-terminal — the denial
    // string reaches the model as a `ToolResult` and the loop continues. A
    // SetState call with the flag off must not mutate the node-state buffer
    // and must not terminate the loop.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ContextSelf, "should not run"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::text_response("noted — state writes disabled"),
    ]);

    let agent = agent_with_tools(Arc::new(transport), sink.clone(), vec![tool]);

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.allow_context_writes = false;
    req.allowed_tools = vec!["EchoTool".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("context-writes denial must feed back, not terminate");

    assert!(
        out.content.contains("state writes disabled"),
        "final output should carry the model's acknowledgment: {:?}",
        out.content,
    );
    // The denial string must be routed as the tool's `ToolResult` so a
    // downstream pair of `ToolCallRecorded` + next `LlmRequestStarted` shows
    // the gate fired.
    let events = sink.snapshot();
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a gated ContextSelf call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("allow_context_writes=false"),
            "denial excerpt must name the gate: {output_excerpt:?}",
        );
    }
    // Because no SetState write landed, the buffer stays empty and
    // `AgentOutput.state` collapses to `None`.
    assert!(
        out.state.is_none(),
        "no SetState call landed, state must be None: {:?}",
        out.state,
    );
}

#[tokio::test]
async fn an_omitted_set_state_call_still_honors_the_effect_gate() {
    use crate::events::Redactor;
    use crate::llm::OrnoChatMessage;
    use crate::middleware::{ResolvedMiddleware, budget::ContextBudgetSettings};
    use crate::test_support::agent::RecordingScriptedTransport;
    use crate::tool::SetStateHandler;

    let mut denials = Vec::new();
    for selected in [false, true] {
        let tool = Arc::new(SetStateHandler::new(Arc::new(Redactor::default()), 256));
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            ScriptedTransport::tool_call_response(
                "gated-state",
                "SetState",
                serde_json::json!({"key":"flag","value":true}),
            ),
            ScriptedTransport::text_response("noted"),
        ]));
        let sink = Arc::new(InMemorySink::new());
        let agent = agent_with_tools(transport.clone(), sink.clone(), vec![tool]);
        let mut req = request();
        req.policy.max_iterations = 2;
        req.policy.max_tool_calls = 1;
        req.policy.allow_context_writes = false;
        req.allowed_tools = vec!["SetState".into()];
        if selected {
            req.middleware = Arc::new(ResolvedMiddleware {
                context_budget: Some(ContextBudgetSettings {
                    window_tokens: 1000,
                    completion_reserve: 100,
                    tools: Some(Vec::new()),
                }),
                ..ResolvedMiddleware::default()
            });
        }
        let out = agent.run("test", "effect_gate", req).await.result.unwrap();
        assert!(out.state.is_none());
        assert_eq!(out.content, "noted");
        assert_eq!(transport.tools_seen()[0].is_empty(), selected);
        let history = transport.messages_seen();
        assert!(history[1].iter().any(|message| matches!(
            message, OrnoChatMessage::ToolResult { call_id, content, .. }
            if call_id == "gated-state" && content.contains("allow_context_writes=false")
        )));
        let recorded = sink.snapshot();
        let denial = recorded
            .iter()
            .find_map(|envelope| match &envelope.event {
                Event::ToolDenied {
                    tool_name, reason, ..
                } if tool_name == "SetState" => Some(reason.clone()),
                _ => None,
            })
            .expect("effect denial is observable");
        denials.push(denial);
    }
    assert_eq!(denials[0], denials[1]);
}
