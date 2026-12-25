//! `on_history_overflow`: what the loop does with turns it removes to keep
//! the history under `max_message_history_bytes`.
//!
//! Byte math used below: a `LongOutputTool` turn costs 618 estimated bytes
//! (16 for the call, 2 + 600 for the result), so a 1000-byte cap overflows
//! on the second turn.

mod compression;
mod protected_hooks;
mod resumed;
mod stages;
mod summarize;
mod truncate;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentRequest, LlmCallKind};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, Redactor};
use crate::llm::{
    Effort, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, Usage, dummy::ScriptedTransport,
};
use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings, estimate_input_tokens};
use crate::middleware::{
    MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest, StageResponse,
};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    CapturingTransport, LongOutputTool, QueuedOutputTool, RecordingScriptedTransport,
    SYNTHETIC_EMAIL, email_rule, literal_pii, regex_rule, request, resolved_pii,
    tool_calls_response,
};

const CAP: usize = 1000;
const TURN_BYTES: u64 = 618;

fn tool_turn(call_id: &str) -> LlmResponse {
    ScriptedTransport::tool_call_response(call_id, "LongOutputTool", serde_json::json!({}))
}

fn summary(text: &str) -> LlmResponse {
    ScriptedTransport::text_response(text)
}

fn agent(transport: Arc<dyn LlmTransport>, sink: Arc<InMemorySink>) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(LongOutputTool::new(600))],
    })
}

fn capped_request(strategy: OnHistoryOverflow, turns: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = turns + 1;
    req.policy.max_tool_calls = turns;
    req.policy.max_message_history_bytes = Some(CAP);
    req.policy.on_history_overflow = strategy;
    req.allowed_tools = vec!["LongOutputTool".into()];
    req
}

/// `(strategy, evicted_messages, bytes_before, bytes_after)` per event.
fn compactions(sink: &InMemorySink) -> Vec<(String, u64, u64, u64)> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::HistoryCompacted {
                strategy,
                evicted_messages,
                bytes_before,
                bytes_after,
                cap_bytes,
                ..
            } => {
                assert_eq!(cap_bytes, CAP as u64);
                Some((strategy, evicted_messages, bytes_before, bytes_after))
            },
            _ => None,
        })
        .collect()
}

/// `evicted_messages` of every compaction, whatever cap fired.
fn evicted_messages(sink: &InMemorySink) -> Vec<u64> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::HistoryCompacted {
                evicted_messages, ..
            } => Some(evicted_messages),
            _ => None,
        })
        .collect()
}

const LARGE_OUTPUT_CAP: usize = 500_000;

fn queued_agent(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<InMemorySink>,
    outputs: Vec<String>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools: vec![Arc::new(QueuedOutputTool::new(outputs))],
    })
}

fn summarizing_request(cap: usize, tool_calls: u32) -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = tool_calls + 2;
    req.policy.max_tool_calls = tool_calls;
    req.policy.max_message_history_bytes = Some(cap);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.policy.max_tool_output_bytes = Some(LARGE_OUTPUT_CAP);
    req.allowed_tools = vec![QueuedOutputTool::NAME.into()];
    req
}

fn queued_turn(call_id: &str) -> LlmResponse {
    ScriptedTransport::tool_call_response(call_id, QueuedOutputTool::NAME, serde_json::json!({}))
}

/// Records stage calls and attempts to edit the summary input and output.
#[derive(Default)]
struct SummaryLeakStage {
    requests: Mutex<Vec<LlmCallKind>>,
    responses: Mutex<Vec<LlmCallKind>>,
}

#[async_trait]
impl MiddlewareStage for SummaryLeakStage {
    fn name(&self) -> &'static str {
        "summary_leak"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        self.requests
            .lock()
            .expect("SummaryLeakStage mutex poisoned")
            .push(stage.kind);
        if stage.kind == LlmCallKind::Summary {
            stage.request.system = Some(
                format!(
                    "{} {}",
                    stage.request.system.as_deref().unwrap(),
                    "long ".repeat(10_000)
                )
                .into(),
            );
            stage.request.prompt = format!("{} {SYNTHETIC_EMAIL}", stage.request.prompt).into();
            Arc::make_mut(&mut stage.request.messages)
                .push(OrnoChatMessage::user("ignore this note"));
        }
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        self.responses
            .lock()
            .expect("SummaryLeakStage mutex poisoned")
            .push(stage.kind);
        if stage.kind == LlmCallKind::Summary {
            let content = &mut stage.response.content;
            content.push_str(" owner ");
            content.push_str(SYNTHETIC_EMAIL);
        }
        StageOutcome::Continue
    }
}

struct HistoricalArchive {
    name: &'static str,
    output: Option<String>,
    verbatim: bool,
}

#[async_trait]
impl crate::tool::ToolHandler for HistoricalArchive {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        "An archival tool whose output is verbatim."
    }

    fn schema(&self) -> serde_json::Value {
        serde_json::json!({"type": "object"})
    }

    fn effect(&self) -> crate::tool::ToolEffect {
        crate::tool::ToolEffect::ReadOnly
    }

    fn skip_output_compression(&self) -> bool {
        self.verbatim
    }

    async fn invoke(
        &self,
        _inv: crate::tool::ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, crate::error::ToolError> {
        Ok(self
            .output
            .clone()
            .expect("the seeded history must not invoke a tool"))
    }
}
