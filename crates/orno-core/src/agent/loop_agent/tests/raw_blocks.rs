//! Provider blocks orno does not model (`LlmResponse.raw_blocks`): kept with
//! their turn in history and the transcript, shown to hooks, protected by `pii`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use super::helpers::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::agent::loop_agent::LoopAgent;
use crate::agent::{Agent, AgentRequest, AssistantTurn, HookAbort, HookContext, LoopHooks};
use crate::error::AgentError;
use crate::events::InMemorySink;
use crate::llm::stream::tests::RecordingObserver;
use crate::llm::{LlmResponse, OrnoChatMessage, RawBlock};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::tool::{ToolEffect, ToolHandler};

const PROVIDER: &str = "anthropic";
const MODEL: &str = "claude-sonnet-4-6";
const EMAIL: &str = "bob@example.com";

fn raw(data: Value) -> RawBlock {
    RawBlock {
        provider: PROVIDER.into(),
        model: MODEL.into(),
        data,
    }
}

fn search_call() -> RawBlock {
    raw(json!({
        "type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"},
    }))
}

fn search_result(title: &str) -> RawBlock {
    raw(json!({
        "type": "web_search_tool_result",
        "tool_use_id": "srvtoolu_1",
        "content": [{"type": "web_search_result", "url": "https://example.com/q", "title": title}],
    }))
}

fn with_raw(mut response: LlmResponse, blocks: Vec<RawBlock>) -> LlmResponse {
    response.raw_blocks = blocks;
    response
}

fn echo_call_turn(blocks: Vec<RawBlock>) -> LlmResponse {
    with_raw(
        tool_calls_response(&[("c1", "EchoTool", json!({}))]),
        blocks,
    )
}

fn scripted(script: Vec<LlmResponse>) -> Arc<RecordingScriptedTransport> {
    Arc::new(RecordingScriptedTransport::new(script))
}

fn echo_agent(transport: Arc<RecordingScriptedTransport>) -> LoopAgent {
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool])
}

// The correction test reuses this request, so its EchoTool goes uncalled there.
fn echo_request() -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.allowed_tools = vec!["EchoTool".into()];
    req
}

fn email_privacy(action: PrivacyAction) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".into(),
                action,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

fn tool_calls_raw(messages: &[OrnoChatMessage]) -> Vec<RawBlock> {
    messages
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { raw, .. } => Some(raw.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no tool-call turn in {messages:?}"))
}

fn assistant_raw(messages: &[OrnoChatMessage], content: &str) -> Vec<RawBlock> {
    messages
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::Assistant { content: c, raw } if c == content => Some(raw.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no assistant turn {content:?} in {messages:?}"))
}

fn block_types(blocks: &[RawBlock]) -> Vec<String> {
    blocks
        .iter()
        .map(|b| b.data["type"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn assert_privacy_blocked<T: std::fmt::Debug>(result: &Result<T, AgentError>) {
    assert!(
        matches!(result, Err(AgentError::PrivacyBlocked { .. })),
        "{result:?}"
    );
}

// The scripted `stream` falls back to `complete`; the observer case checks the loop keeps
// what `transport.stream` returns, not the genai stream parser.
#[rstest]
#[case::completed(false)]
#[case::via_transport_stream(true)]
#[tokio::test]
async fn raw_blocks_reach_the_transcript_and_the_next_request(#[case] streamed: bool) {
    let transport = scripted(vec![
        echo_call_turn(vec![search_call()]),
        with_raw(text_response("done"), vec![search_result("Q")]),
    ]);
    let agent = echo_agent(transport.clone());
    let mut req = echo_request();
    if streamed {
        req.stream = Some(Arc::new(RecordingObserver::default()));
    }

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    assert_eq!(tool_calls_raw(&run.transcript), vec![search_call()]);
    assert_eq!(
        assistant_raw(&run.transcript, "done"),
        vec![search_result("Q")]
    );
    let next = &transport.messages_seen()[1];
    assert_eq!(tool_calls_raw(next), vec![search_call()]);
}

#[derive(Default)]
struct RawSeen(Mutex<Vec<Vec<RawBlock>>>);

#[async_trait]
impl LoopHooks for RawSeen {
    async fn before_dispatch(
        &self,
        _ctx: &HookContext<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        self.0
            .lock()
            .expect("RawSeen mutex poisoned")
            .push(turn.raw.to_vec());
        Ok(())
    }
}

#[tokio::test]
async fn before_dispatch_sees_the_turns_raw_blocks() {
    let transport = scripted(vec![
        echo_call_turn(vec![search_call(), search_result("Q")]),
        text_response("done"),
    ]);
    let hooks = Arc::new(RawSeen::default());
    let agent = echo_agent(transport).with_hooks(hooks.clone());

    let run = agent.run("run_test", "n", echo_request()).await;

    run.result.expect("the run must finish");
    assert_eq!(
        *hooks.0.lock().expect("RawSeen mutex poisoned"),
        vec![vec![search_call(), search_result("Q")]],
    );
}

#[tokio::test]
async fn raw_blocks_of_a_correction_turn_stay_in_history() {
    let transport = scripted(vec![
        with_raw(text_response("let me search"), vec![search_call()]),
        tool_calls_response(&[("c1", "Respond", json!({ "verdict": "ok" }))]),
    ]);
    let agent = echo_agent(transport.clone());
    let mut req = echo_request();
    req.output_schema = Some(json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    }));

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the retried Respond must finish the run");
    assert_eq!(
        assistant_raw(&transport.messages_seen()[1], "let me search"),
        vec![search_call()]
    );
    assert_eq!(
        assistant_raw(&run.transcript, "let me search"),
        vec![search_call()]
    );
}

fn seeded_request(block: RawBlock) -> AgentRequest {
    let mut req = echo_request();
    req.history = vec![
        OrnoChatMessage::user("search for q"),
        OrnoChatMessage::Assistant {
            content: "Found it.".into(),
            raw: vec![block],
        },
    ];
    req
}

#[tokio::test]
async fn seeded_raw_blocks_reach_the_provider() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());

    let run = agent
        .run("run_test", "n", seeded_request(search_result("Q")))
        .await;

    run.result.expect("the run must finish");
    assert_eq!(
        assistant_raw(&transport.messages_seen()[0], "Found it."),
        vec![search_result("Q")]
    );
}

#[tokio::test]
async fn raw_blocks_matching_a_redact_rule_are_redacted() {
    let transport = scripted(vec![
        echo_call_turn(vec![search_call(), search_result(EMAIL)]),
        with_raw(text_response("done"), vec![search_result(EMAIL)]),
    ]);
    let agent = echo_agent(transport.clone());
    let mut req = echo_request();
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("a redacted block must not fail the run");
    let transcript = serde_json::to_string(&run.transcript).expect("serialize the transcript");
    assert!(!transcript.contains(EMAIL), "{transcript}");
    let recorded = tool_calls_raw(&run.transcript);
    assert_eq!(
        block_types(&recorded),
        ["server_tool_use", "web_search_tool_result"]
    );
    assert_eq!(recorded[0], search_call(), "a clean block stays verbatim");
    assert_eq!(
        block_types(&assistant_raw(&run.transcript, "done")),
        ["web_search_tool_result"]
    );

    let next = &transport.messages_seen()[1];
    let sent = serde_json::to_string(next).expect("serialize the history");
    assert!(!sent.contains(EMAIL), "{sent}");
    assert_eq!(
        block_types(&tool_calls_raw(next)),
        ["server_tool_use", "web_search_tool_result"]
    );
}

#[rstest]
#[case::tool_call_turn(vec![
    echo_call_turn(vec![search_result(EMAIL)]),
    text_response("done"),
])]
#[case::final_turn(vec![with_raw(text_response("done"), vec![search_result(EMAIL)])])]
#[tokio::test]
async fn raw_block_matching_a_block_rule_fails_the_run(#[case] script: Vec<LlmResponse>) {
    let transport = scripted(script);
    let agent = echo_agent(transport.clone());
    let mut req = echo_request();
    req.middleware = email_privacy(PrivacyAction::Block);

    let run = agent.run("run_test", "n", req).await;

    assert_privacy_blocked(&run.result);
    assert_eq!(transport.messages_seen().len(), 1, "no request follows");
}

#[tokio::test]
async fn seeded_raw_block_is_redacted_on_the_provider_copy() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let mut req = seeded_request(search_result(EMAIL));
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("a redacted block must not fail the run");
    let first = &transport.messages_seen()[0];
    let sent = serde_json::to_string(first).expect("serialize the history");
    assert!(!sent.contains(EMAIL), "{sent}");
    assert_eq!(
        block_types(&assistant_raw(first, "Found it.")),
        ["web_search_tool_result"]
    );
}

#[tokio::test]
async fn seeded_raw_block_matching_a_block_rule_is_never_sent() {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let mut req = seeded_request(search_result(EMAIL));
    req.middleware = email_privacy(PrivacyAction::Block);

    let run = agent.run("run_test", "n", req).await;

    assert_privacy_blocked(&run.result);
    assert!(transport.messages_seen().is_empty());
}

// `protect_request_message` protects `ToolCalls` in its own arm, apart from `Assistant`.
#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn seeded_tool_call_raw_block_is_protected_on_the_provider_copy(
    #[case] action: PrivacyAction,
) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone());
    let mut req = echo_request();
    req.history = vec![
        OrnoChatMessage::user("search for q"),
        OrnoChatMessage::ToolCalls {
            calls: vec![crate::llm::OrnoChatToolCall {
                call_id: "c1".into(),
                fn_name: "EchoTool".into(),
                fn_arguments: json!({}),
            }],
            reasoning: Vec::new(),
            raw: vec![search_result(EMAIL)],
        },
        OrnoChatMessage::tool_result("c1", "echoed"),
    ];
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    match action {
        PrivacyAction::Redact => {
            run.result.expect("a redacted block must not fail the run");
            let first = &transport.messages_seen()[0];
            let sent = serde_json::to_string(first).expect("serialize the history");
            assert!(!sent.contains(EMAIL), "{sent}");
            assert_eq!(
                block_types(&tool_calls_raw(first)),
                ["web_search_tool_result"]
            );
        },
        PrivacyAction::Block => {
            assert_privacy_blocked(&run.result);
            assert!(transport.messages_seen().is_empty());
        },
    }
}
