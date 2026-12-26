//! How deep agents may delegate.

use super::*;

#[tokio::test]
async fn subagent_depth_gate_denies_when_child_depth_exceeds_max_and_emits_event() {
    // At depth N with `max_subagent_depth = 0`, any subagent call would run at
    // depth 1 which is > 0, so the gate must fire. The child is never invoked;
    // the parent receives a denial string and an observability event appears on
    // the wire.
    let sink = Arc::new(InMemorySink::new());
    let dotted = Arc::new(DottedEchoTool);

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "subagent_child", serde_json::json!({})),
        ScriptedTransport::text_response("acknowledging denial"),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![dotted],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 0;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("depth-gate denial is non-terminal");
    assert!(
        out.content.contains("acknowledging denial"),
        "parent should continue after denial: {:?}",
        out.content,
    );

    let events = sink.snapshot();
    let depth_exceeded = events
        .iter()
        .find(|e| matches!(e.event, Event::SubagentDepthExceeded { .. }))
        .expect("SubagentDepthExceeded must fire on depth overflow");
    if let Event::SubagentDepthExceeded {
        attempted_child_agent,
        depth_attempted,
        max_depth,
        ..
    } = &depth_exceeded.event
    {
        assert_eq!(attempted_child_agent, "child");
        assert_eq!(*depth_attempted, 1);
        assert_eq!(*max_depth, 0);
    }

    // Denial reaches the model as a tool-result string, so the
    // ToolCallRecorded envelope carries it verbatim — that's the
    // bounded-effects feed-back contract applied to the depth case.
    let recorded = events
        .iter()
        .find(|e| matches!(e.event, Event::ToolCallRecorded { .. }))
        .expect("ToolCallRecorded must still fire for a denied subagent call");
    if let Event::ToolCallRecorded { output_excerpt, .. } = &recorded.event {
        assert!(
            output_excerpt.contains("exceeding max_subagent_depth"),
            "denial excerpt should name the gate: {output_excerpt:?}",
        );
    }
}

#[rstest::rstest]
#[case::dotted_declared_name("subagent.child")]
#[case::wire_name("subagent_child")]
#[tokio::test]
async fn unlisted_subagent_call_terminates_with_unknown_tool(#[case] called: &str) {
    // `subagent.child` is registered on the agent but absent from
    // `allowed_tools`, so neither spelling may reach its handler.
    let transport = ScriptedTransport::new(vec![ScriptedTransport::tool_call_response(
        "c1",
        called,
        serde_json::json!({}),
    )]);
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(DottedEchoTool)],
    });

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = Vec::new();

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("unlisted subagent must terminate the loop");
    assert!(
        matches!(&err, AgentError::UnknownToolCalled { name } if name == called),
        "got {err:?}",
    );
}

fn depth_denied(events: &[crate::events::EventEnvelope]) -> bool {
    events
        .iter()
        .any(|e| matches!(e.event, Event::SubagentDepthExceeded { .. }))
}

#[tokio::test]
async fn child_with_one_remaining_level_can_delegate() {
    // `max_subagent_depth` counts remaining levels: the child runs at depth 1
    // with one level left, so its call into the grandchild must go through.
    let mut child = child_agent_config();
    child.allowed_tools = vec!["subagent.grandchild".into()];
    child.policy.max_iterations = 3;
    child.policy.max_subagent_depth = 1;

    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        tool_calls_response(&[(
            "c2",
            "subagent_grandchild",
            serde_json::json!({"prompt": "go deeper"}),
        )]),
        text_response("gc done"),
        text_response("child done"),
        text_response("root done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", child), ("grandchild", child_agent_config())],
        Vec::new(),
    );

    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 2;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let events = sink.snapshot();
    assert!(
        !depth_denied(&events),
        "the grandchild call must not be denied"
    );
    assert_eq!(completed_depth(&events, "grandchild"), Some(2));
    assert_eq!(out.content, "root done");
}

#[tokio::test]
async fn deep_request_with_remaining_depth_delegates() {
    // The absolute depth of the caller is irrelevant; only its remaining
    // levels decide. A depth-3 request with one level left may still delegate.
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", serde_json::json!({"prompt": "go"}))]),
        text_response("child done"),
        text_response("parent done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", child_agent_config())],
        Vec::new(),
    );

    let mut req = request();
    req.depth = 3;
    req.policy.max_iterations = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run succeeds");

    let events = sink.snapshot();
    assert!(
        !depth_denied(&events),
        "a call with one remaining level must not be denied"
    );
    assert_eq!(completed_depth(&events, "child"), Some(4));
    assert_eq!(out.content, "parent done");
}
