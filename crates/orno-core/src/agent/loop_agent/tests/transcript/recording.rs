//! What a transcript records, however the call ends.

use super::*;

#[tokio::test]
async fn transcript_records_prompt_tool_turn_and_answer() {
    let transport = scripted(vec![
        tool_calls_response(&[echo("c1")]),
        text_response("done"),
    ]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi",
            "calls: c1=EchoTool",
            "result c1: echoed",
            "assistant: done"
        ],
    );
}

#[tokio::test]
async fn history_less_request_is_unchanged() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));

    agent
        .run("run_test", "n", request())
        .await
        .result
        .expect("the run must finish");

    assert!(transport.messages_seen()[0].is_empty());
    assert_eq!(transport.prompts_seen(), ["say hi"]);
}

#[tokio::test]
async fn failure_mid_batch_returns_closed_transcript() {
    let transport = scripted(vec![tool_calls_response(&[echo("c1"), echo("c2")])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_tool_call_budget_exceeded(&run.result);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            "result c1: echoed".to_string(),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn failure_before_any_reply_keeps_the_prompt() {
    let agent = echo_agent(
        Arc::new(FailingTransport::auth()),
        Arc::new(InMemorySink::new()),
    );

    let run = agent.run("run_test", "n", request()).await;

    assert!(
        matches!(
            run.result,
            Err(AgentError::Llm(LlmError::AuthFailed { .. }))
        ),
        "{:?}",
        run.result,
    );
    assert_eq!(turns(&run.transcript), ["user: say hi"]);
}

#[tokio::test]
async fn respond_finish_records_accepted_result() {
    let answer = json!({ "verdict": "ok" });
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "Respond", answer.clone()),
        echo("c3"),
    ])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(3, 4);
    req.output_schema = Some(json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    }));

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result
            .expect("a valid Respond must finish the run")
            .json,
        Some(answer),
    );
    // c3 came after `Respond` in the batch and never ran.
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=Respond".to_string(),
            "result c1: echoed".to_string(),
            format!("result c2: {RESPOND_ACCEPTED_RESULT}"),
        ],
    );
}

#[tokio::test]
async fn compaction_does_not_shrink_transcript() {
    // Two 600-byte tool turns overflow a 1000-byte cap, so the second turn
    // triggers a summary call between the tool turns and the answer.
    let long_call = |id: &str| tool_calls_response(&[(id, "LongOutputTool", json!({}))]);
    let transport = scripted(vec![
        long_call("c1"),
        long_call("c2"),
        text_response("read c1, nothing found"),
        text_response("done"),
    ]);
    let sink = Arc::new(InMemorySink::new());
    let tool: Arc<dyn ToolHandler> = Arc::new(LongOutputTool::new(600));
    let agent = agent_with_tools(transport.clone(), sink.clone(), vec![tool]);
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_message_history_bytes = Some(1000);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.allowed_tools = vec!["LongOutputTool".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    let compacted = sink
        .snapshot()
        .iter()
        .filter(|env| matches!(env.event, Event::HistoryCompacted { .. }))
        .count();
    assert_eq!(compacted, 1, "the run must actually compact its history");
    let output = "a".repeat(600);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=LongOutputTool".to_string(),
            format!("result c1: {output}"),
            "calls: c2=LongOutputTool".to_string(),
            format!("result c2: {output}"),
            "assistant: done".to_string(),
        ],
    );
}

/// Like `agent_with_tools`, but the redactor knows `secret` as a credential.
fn agent_redacting(
    secret: &str,
    transport: Arc<dyn LlmTransport>,
    tools: Vec<Arc<dyn ToolHandler>>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::new(&BTreeMap::from([(
            "K".to_string(),
            secret.to_string(),
        )]))),
        body_excerpt_max_bytes: 256,
        tools,
    })
}

#[test]
fn request_serializes_history_only_when_present() {
    let bare = serde_json::to_value(request()).expect("serialize");
    assert!(bare.get("history").is_none(), "{bare}");
    let back: AgentRequest = serde_json::from_value(bare).expect("deserialize");
    assert!(back.history.is_empty());

    let seeded = seeded_request(vec![
        OrnoChatMessage::user("a"),
        OrnoChatMessage::assistant("b"),
    ]);
    let json = serde_json::to_value(&seeded).expect("serialize");
    assert_eq!(
        json["history"],
        json!([{"role": "user", "content": "a"}, {"role": "assistant", "content": "b"}]),
    );
    let back: AgentRequest = serde_json::from_value(json).expect("deserialize");
    assert_eq!(turns(&back.history), ["user: a", "assistant: b"]);
}

#[tokio::test]
async fn missing_respond_retry_turns_are_recorded() {
    let transport = scripted(vec![
        text_response("let me think"),
        tool_calls_response(&[("c1", "Respond", json!({ "verdict": "ok" }))]),
    ]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(3, 2);
    req.output_schema = Some(verdict_schema());

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the retried Respond must finish the run");
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "assistant: let me think".to_string(),
            format!("user: {}", missing_respond_feedback()),
            "calls: c1=Respond".to_string(),
            format!("result c1: {RESPOND_ACCEPTED_RESULT}"),
        ],
    );
}

#[tokio::test]
async fn truncated_tool_output_is_recorded_truncated() {
    let transport = scripted(vec![long_call("c1"), text_response("done")]);
    let agent = long_output_agent(transport, 1000);
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_tool_output_bytes = Some(10);
    req.allowed_tools = vec!["LongOutputTool".into()];

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    // The 3-byte ellipsis counts against the 10-byte cap: 7 bytes of 'a' + '…'.
    assert_eq!(turns(&run.transcript)[2], "result c1: aaaaaaa…");
}

#[tokio::test]
async fn unrun_call_arguments_are_redacted_in_the_transcript() {
    const SECRET: &str = "sk-live-0123456789abcdef";
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "EchoTool", json!({ "token": SECRET })),
    ])]);
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    let agent = agent_redacting(SECRET, transport, vec![tool]);

    let run = agent.run("run_test", "n", echo_request(2, 1)).await;

    assert_tool_call_budget_exceeded(&run.result);
    let unrun = run
        .transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { calls, .. } => calls.get(1),
            _ => None,
        })
        .expect("the transcript must record the tool-call turn");
    assert_eq!(unrun.call_id, "c2");
    assert!(
        !unrun.fn_arguments.to_string().contains(SECRET),
        "{:?}",
        unrun.fn_arguments,
    );
    assert_eq!(turns(&run.transcript).last(), Some(&interrupted("c2")));
}

#[tokio::test]
async fn privacy_block_exit_closes_the_batch() {
    let transport = scripted(vec![tool_calls_response(&[echo("c1"), echo("c2")])]);
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(
        ToolEffect::ReadOnly,
        "reach me at bob@example.com",
    ));
    let agent = agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool]);
    let mut req = echo_request(2, 2);
    req.middleware = email_privacy(PrivacyAction::Block);

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
        "{:?}",
        run.result,
    );
    // c1 ran, but its result was withheld, so it is closed like c2.
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=EchoTool".to_string(),
            interrupted("c1"),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn unknown_tool_exit_closes_the_batch() {
    let transport = scripted(vec![tool_calls_response(&[
        echo("c1"),
        ("c2", "Nope", json!({})),
    ])]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));

    let run = agent.run("run_test", "n", echo_request(2, 0)).await;

    assert!(
        matches!(&run.result, Err(AgentError::UnknownToolCalled { name }) if name == "Nope"),
        "{:?}",
        run.result,
    );
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1=EchoTool, c2=Nope".to_string(),
            "result c1: echoed".to_string(),
            interrupted("c2"),
        ],
    );
}

#[tokio::test]
async fn early_validation_failure_returns_closures_and_prompt() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::tool_calls(vec![echo_call("c1")], Vec::new()),
    ]);
    req.policy.max_iterations = 0;

    let run = agent.run("run_test", "n", req).await;

    assert!(
        matches!(run.result, Err(AgentError::InvalidPolicy(_))),
        "{:?}",
        run.result,
    );
    assert!(transport.prompts_seen().is_empty());
    assert_eq!(
        turns(&run.transcript),
        [interrupted("c1"), "user: say hi".to_string()],
    );
}
