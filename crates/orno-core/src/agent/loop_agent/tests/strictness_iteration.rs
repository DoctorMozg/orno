use crate::agent::{
    Agent,
    loop_agent::{LoopAgent, LoopAgentConfig},
};
use crate::error::AgentError;
use crate::events::{InMemorySink, Redactor};
use crate::llm::{DummyTransport, dummy::ScriptedTransport};
use crate::test_support::agent::{EchoTool, request};
use crate::tool::ToolEffect;
use std::sync::Arc;

#[tokio::test]
async fn zero_max_iterations_rejected_as_invalid_policy() {
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), sink);
    let mut req = request();
    req.policy.max_iterations = 0;

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("zero max_iterations must be rejected");
    match err {
        AgentError::InvalidPolicy(msg) => assert!(msg.contains("max_iterations")),
        other => panic!("expected InvalidPolicy, got {other:?}"),
    }
}

#[tokio::test]
async fn single_iteration_with_text_response_succeeds() {
    // `DummyTransport` returns a plain-text response with no tool calls, so
    // the loop exits on the first iteration with the model's answer — no
    // iteration-limit breach even at `max_iterations = 1`.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), sink);
    let mut req = request();
    req.policy.max_iterations = 1;

    let output = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("single iteration with text response should succeed");
    assert_eq!(output.content, "[dummy] model=gpt-5 prompt=\"say hi\"");
}

#[tokio::test]
async fn iteration_limit_exceeded_when_model_keeps_calling_tools() {
    // Bounded iteration. A transport that never stops emitting tool-call turns
    // must terminate the loop at `max_iterations`, not spin forever.
    let sink = Arc::new(InMemorySink::new());
    let tool = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "done"));

    let transport = ScriptedTransport::new(vec![
        ScriptedTransport::tool_call_response("c1", "EchoTool", serde_json::json!({})),
        ScriptedTransport::tool_call_response("c2", "EchoTool", serde_json::json!({})),
        ScriptedTransport::tool_call_response("c3", "EchoTool", serde_json::json!({})),
    ]);

    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(transport),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![tool],
    });

    let mut req = request();
    req.policy.max_iterations = 2;
    req.allowed_tools = vec!["EchoTool".into()];

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("must exceed iteration limit");
    match err {
        AgentError::IterationLimitExceeded { max } => assert_eq!(max, 2),
        other => panic!("expected IterationLimitExceeded, got {other:?}"),
    }
}

mod wrap_up {
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::json;

    use crate::agent::Agent;
    use crate::error::AgentError;
    use crate::events::InMemorySink;
    use crate::llm::{LlmResponse, OrnoChatMessage};
    use crate::pipeline::OnIterationLimit;
    use crate::test_support::agent::{
        EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
        tool_calls_response,
    };
    use crate::tool::ToolEffect;

    fn tool_turn(id: &str) -> LlmResponse {
        tool_calls_response(&[(id, "EchoTool", json!({}))])
    }

    async fn run(
        limit: OnIterationLimit,
        turns: Vec<LlmResponse>,
    ) -> (
        Result<crate::agent::AgentOutput, AgentError>,
        Arc<RecordingScriptedTransport>,
    ) {
        let transport = Arc::new(RecordingScriptedTransport::new(turns));
        let agent = agent_with_tools(
            transport.clone(),
            Arc::new(InMemorySink::new()),
            vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"))],
        );
        let mut req = request();
        req.policy.max_iterations = 3;
        req.policy.max_tool_calls = 5;
        req.policy.on_iteration_limit = limit;
        req.allowed_tools = vec!["EchoTool".to_owned()];
        (agent.run("run_test", "n", req).await.result, transport)
    }

    /// Turn indexes whose request carries the wrap-up warning.
    fn warned_turns(transport: &RecordingScriptedTransport) -> Vec<usize> {
        transport
            .messages_seen()
            .iter()
            .enumerate()
            .filter(|(_, messages)| {
                matches!(
                    messages.last(),
                    Some(OrnoChatMessage::ToolResult { content, .. }) if content.contains("This is your last turn")
                )
            })
            .map(|(turn, _)| turn)
            .collect()
    }

    #[tokio::test]
    async fn warned_model_answers_on_its_last_turn() {
        let (result, transport) = run(
            OnIterationLimit::WrapUp,
            vec![
                tool_turn("c1"),
                tool_turn("c2"),
                text_response("partial answer"),
            ],
        )
        .await;

        assert_eq!(
            result.expect("answer on the last turn").content,
            "partial answer"
        );
        assert_eq!(warned_turns(&transport), vec![2]);
    }

    #[rstest]
    #[case::wrap_up(OnIterationLimit::WrapUp, vec![2])]
    #[case::fail(OnIterationLimit::Fail, vec![])]
    #[tokio::test]
    async fn a_tool_call_on_the_last_turn_still_fails(
        #[case] limit: OnIterationLimit,
        #[case] warned: Vec<usize>,
    ) {
        let (result, transport) = run(
            limit,
            vec![tool_turn("c1"), tool_turn("c2"), tool_turn("c3")],
        )
        .await;

        assert!(
            matches!(result, Err(AgentError::IterationLimitExceeded { max: 3 })),
            "{result:?}"
        );
        assert_eq!(warned_turns(&transport), warned);
    }
}
