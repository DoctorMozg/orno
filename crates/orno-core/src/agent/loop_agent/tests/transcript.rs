//! `AgentRequest.history` in, `AgentRun.transcript` out: what a call adds to
//! the conversation, on success and on failure.

mod custom_transport;
mod pinned_task;
mod reasoning;
mod recording;
mod seeded;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rstest::rstest;
use serde_json::{Value, json};

use crate::agent::loop_agent::turns::check_seeded_history;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::output_schema::missing_respond_feedback;
use crate::agent::{Agent, AgentRequest, INTERRUPTED_TOOL_RESULT, RESPOND_ACCEPTED_RESULT};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, Redactor};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, ReasoningPart};
use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings, wire_input_bytes};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::middleware::{MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    EchoTool, FailingTransport, LongOutputTool, RecordingScriptedTransport, agent_with_tools,
    request, text_response, tool_calls_response,
};
use crate::tool::{ToolEffect, ToolHandler};

/// One line per message, so whole conversations compare with `assert_eq!`.
fn turns(messages: &[OrnoChatMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } => format!("user: {content}"),
            OrnoChatMessage::Assistant { content, .. } => format!("assistant: {content}"),
            OrnoChatMessage::ToolCalls { calls, .. } => {
                let calls: Vec<String> = calls
                    .iter()
                    .map(|c| format!("{}={}", c.call_id, c.fn_name))
                    .collect();
                format!("calls: {}", calls.join(", "))
            },
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } => format!("result {call_id}: {content}"),
        })
        .collect()
}

fn interrupted(call_id: &str) -> String {
    format!("result {call_id}: {INTERRUPTED_TOOL_RESULT}")
}

fn echo_call(call_id: &str) -> OrnoChatToolCall {
    OrnoChatToolCall {
        call_id: call_id.into(),
        fn_name: "EchoTool".into(),
        fn_arguments: json!({}),
    }
}

fn echo(call_id: &str) -> (&str, &'static str, Value) {
    (call_id, "EchoTool", json!({}))
}

fn echo_agent(transport: Arc<dyn LlmTransport>, sink: Arc<InMemorySink>) -> impl Agent {
    let tool: Arc<dyn ToolHandler> = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"));
    agent_with_tools(transport, sink, vec![tool])
}

fn echo_request(max_iterations: u32, max_tool_calls: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = max_iterations;
    req.policy.max_tool_calls = max_tool_calls;
    req.allowed_tools = vec!["EchoTool".into()];
    req
}

fn seeded_request(history: Vec<OrnoChatMessage>) -> AgentRequest {
    let mut req = request();
    req.history = history;
    req
}

fn scripted(script: Vec<LlmResponse>) -> Arc<RecordingScriptedTransport> {
    Arc::new(RecordingScriptedTransport::new(script))
}

fn assert_tool_call_budget_exceeded<T: std::fmt::Debug>(result: &Result<T, AgentError>) {
    assert!(
        matches!(
            result,
            Err(AgentError::BudgetExceeded {
                kind: BudgetKind::ToolCalls
            })
        ),
        "{result:?}",
    );
}

fn long_call(call_id: &str) -> LlmResponse {
    tool_calls_response(&[(call_id, "LongOutputTool", json!({}))])
}

fn long_output_agent(transport: Arc<dyn LlmTransport>, len: usize) -> LoopAgent {
    let tool: Arc<dyn ToolHandler> = Arc::new(LongOutputTool::new(len));
    agent_with_tools(transport, Arc::new(InMemorySink::new()), vec![tool])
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

fn verdict_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "verdict": { "type": "string" } },
        "required": ["verdict"],
    })
}

fn signature(value: &str) -> ReasoningPart {
    ReasoningPart::Signature {
        signature: value.into(),
    }
}

fn thought(text: &str) -> ReasoningPart {
    ReasoningPart::Text { text: text.into() }
}

const PROSE: &str = "Let me check the notes first.";
const ANSWER: &str = "Готово ✓ — ship on Friday";

fn tool_reasoning() -> Vec<ReasoningPart> {
    vec![thought("I should open the notes"), signature("sig-tool")]
}

fn final_reasoning() -> Vec<ReasoningPart> {
    vec![thought("the notes say Friday"), signature("sig-final")]
}

fn anthropic_block(data: Value) -> crate::llm::RawBlock {
    crate::llm::RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data,
    }
}

fn search_call_block() -> crate::llm::RawBlock {
    anthropic_block(json!({
        "type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {"query": "q"},
    }))
}

fn search_result_block() -> crate::llm::RawBlock {
    anthropic_block(
        json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1", "content": []}),
    )
}

/// A tool turn with prose, reasoning and a raw block, then a reasoned UTF-8 answer.
fn conversation_script() -> Vec<LlmResponse> {
    let mut tool = tool_calls_response(&[echo("c1")]);
    tool.content = PROSE.into();
    tool.reasoning = tool_reasoning();
    tool.raw_blocks = vec![search_call_block()];
    let mut answer = text_response(ANSWER);
    answer.reasoning = final_reasoning();
    answer.raw_blocks = vec![search_result_block()];
    vec![tool, answer]
}

fn expected_transcript() -> Value {
    json!([
        {"role": "user", "content": "say hi"},
        {
            "role": "tool_calls",
            "calls": [{"call_id": "c1", "fn_name": "EchoTool", "fn_arguments": {}}],
            "content": PROSE,
            "reasoning": tool_reasoning(),
            "raw": [search_call_block()],
        },
        {"role": "tool_result", "call_id": "c1", "content": "echoed"},
        {
            "role": "assistant",
            "content": ANSWER,
            "reasoning": final_reasoning(),
            "raw": [search_result_block()],
        },
    ])
}

/// An embedder's own transport: `complete` only, so `stream` is the trait default.
struct HouseTransport(crate::llm::ScriptedTransport);

#[async_trait::async_trait]
impl LlmTransport for HouseTransport {
    async fn complete(&self, req: crate::llm::LlmRequest) -> Result<LlmResponse, LlmError> {
        self.0.complete(req).await
    }
}

#[derive(Debug, Clone, Copy)]
enum Provider {
    Scripted,
    House,
}

/// The transport and the directory its request sink writes to.
fn content_transport(
    provider: Provider,
    script: Vec<LlmResponse>,
) -> (Arc<dyn LlmTransport>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let scripted = crate::llm::ScriptedTransport::new(script)
        .with_request_sink(dir.path().join("requests.jsonl"));
    let transport: Arc<dyn LlmTransport> = match provider {
        Provider::Scripted => Arc::new(scripted),
        Provider::House => Arc::new(HouseTransport(scripted)),
    };
    (transport, dir)
}

/// Every request the transport received, in order.
fn seen_requests(dir: &tempfile::TempDir) -> Vec<crate::llm::LlmRequest> {
    std::fs::read_to_string(dir.path().join("requests.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn content_request(provider: Provider) -> AgentRequest {
    let mut req = echo_request(3, 1);
    if matches!(provider, Provider::House) {
        req.provider = Arc::from("mycorp");
        req.model = Arc::from("house-model");
    }
    req
}

fn observe(req: &mut AgentRequest) -> Arc<crate::test_support::observer::RecordingObserver> {
    let observer = Arc::new(crate::test_support::observer::RecordingObserver::default());
    let as_dyn: Arc<dyn crate::llm::StreamObserver> = observer.clone();
    req.stream = Some(as_dyn);
    observer
}
