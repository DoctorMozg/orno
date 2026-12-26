//! Agent requests, transports and tools for tests that drive the agent loop.

mod result_log;
mod tools;
mod transports;

use std::sync::Arc;

use async_trait::async_trait;

use crate::agent::AgentRequest;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::events::{EventSink, Redactor};
use crate::llm::{LlmResponse, LlmTransport, OrnoChatMessage};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::middleware::{MiddlewareConfig, ResolvedMiddleware};
use crate::pipeline::{AgentPolicy, OnHistoryOverflow, RetryPolicy};
use crate::tool::ToolHandler;
use crate::tool::net_guard::HostResolver;

pub(crate) use result_log::ResultLog;
pub(crate) use tools::{
    AlwaysInvalid, COUNTED, CountingTool, DottedEchoTool, DottedMutationTool, EchoTool,
    LongOutputTool, QueuedOutputTool,
};
pub(crate) use transports::{
    CapturingTransport, FailingTransport, HighEffortTransport, RecordingScriptedTransport,
};

pub(crate) fn policy() -> AgentPolicy {
    AgentPolicy {
        max_iterations: 1,
        max_total_tokens: 1000,
        max_output_tokens: None,
        max_cost_usd: None,
        max_tool_calls: 0,
        max_subagent_depth: 0,
        max_tool_output_bytes: None,
        allow_mutations: false,
        allow_network: false,
        allow_context_writes: false,
        allowed_domains: Vec::new(),
        blocked_domains: Vec::new(),
        max_parse_retries: 0,
        on_tool_denied: Default::default(),
        on_unknown_tool: Default::default(),
        max_output_corrections: None,
        on_iteration_limit: Default::default(),
        roots: Vec::new(),
        search: Default::default(),
        bash_env: Default::default(),
        max_message_history_bytes: None,
        on_history_overflow: OnHistoryOverflow::Truncate,
        unconfined_shell: false,
        sandbox: None,
    }
}

/// Agent with no secrets to redact and the default 256-byte excerpt cap.
pub(crate) fn agent_with_tools(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<dyn EventSink>,
    tools: Vec<Arc<dyn ToolHandler>>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools,
    })
}

pub(crate) fn request() -> AgentRequest {
    AgentRequest {
        agent_name: "greeter".into(),
        initial_prompt: Arc::from("say hi"),
        history: Vec::new(),
        system: None,
        provider: Arc::from("openai"),
        model: Arc::from("gpt-5"),
        effort: None,
        policy: policy(),
        middleware: Arc::default(),
        allowed_tools: Vec::new(),
        depth: 0,
        parent_budget: None,
        ancestor_roots: Vec::new(),
        output_schema: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        price: None,
        cancel: None,
        stream: None,
        workspace: None,
    }
}

/// Synthetic address used wherever a test needs personal data.
pub(crate) const SYNTHETIC_EMAIL: &str = "jane.doe@example.test";

pub(crate) fn email_rule() -> Recognizer {
    Recognizer::Email {
        id: "synthetic_email".into(),
        action: PrivacyAction::Redact,
    }
}

pub(crate) fn regex_rule(id: &str, pattern: &str) -> Recognizer {
    Recognizer::Regex {
        id: id.into(),
        action: PrivacyAction::Redact,
        pattern: pattern.into(),
    }
}

/// Built as a struct literal, the way an embedder can, without going through resolution.
pub(crate) fn literal_pii(recognizers: Vec<Recognizer>) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers,
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

/// Resolved through the declaration path a pipeline uses, so compilation happens where it would.
pub(crate) fn resolved_pii(recognizers: &[Recognizer]) -> Arc<ResolvedMiddleware> {
    let config: MiddlewareConfig =
        serde_json::from_value(serde_json::json!({"pii": {"recognizers": recognizers}}))
            .expect("valid pii declaration");
    Arc::new(config.resolve(None))
}

/// Resolver that answers every hostname with one fixed public address,
/// so gate tests never touch real DNS.
#[derive(Debug)]
pub(crate) struct FixedResolver(pub(crate) std::net::IpAddr);

impl FixedResolver {
    pub(crate) fn public() -> Arc<Self> {
        Arc::new(Self(std::net::IpAddr::from([93, 184, 216, 34])))
    }
}

#[async_trait]
impl HostResolver for FixedResolver {
    async fn resolve(&self, _host: &str) -> std::io::Result<Vec<std::net::IpAddr>> {
        Ok(vec![self.0])
    }
}

/// Response asking for one or more tool calls, each given as
/// `(call_id, tool name, args)`.
pub(crate) fn tool_calls_response(calls: &[(&str, &str, serde_json::Value)]) -> LlmResponse {
    LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        tool_calls: calls
            .iter()
            .map(|(id, name, args)| crate::llm::OrnoChatToolCall {
                call_id: (*id).into(),
                fn_name: (*name).into(),
                fn_arguments: args.clone(),
            })
            .collect(),
        ..LlmResponse::default()
    }
}

pub(crate) fn text_response(content: &str) -> LlmResponse {
    LlmResponse {
        content: content.into(),
        finish_reason: Some("stop".to_string()),
        ..LlmResponse::default()
    }
}

/// Projects failed delegation events in sink order, checking the caller identity.
pub(crate) fn failed_descendant_lifecycle<'a>(
    events: &'a [crate::events::EventEnvelope],
    expected_run: &str,
    expected_node: &str,
) -> Vec<(&'static str, &'a str, usize)> {
    use crate::events::Event;

    let mut observed = Vec::new();
    for env in events {
        let (kind, run_id, node, agent, depth) = match &env.event {
            Event::SubagentStarted {
                run_id,
                parent_node_id,
                child_agent,
                depth,
            } => ("start", run_id, parent_node_id, child_agent, depth),
            Event::SubagentFailed {
                run_id,
                parent_node_id,
                child_agent,
                depth,
                ..
            } => ("failure", run_id, parent_node_id, child_agent, depth),
            Event::SubagentCompleted { child_agent, .. } => panic!("{child_agent} completed"),
            _ => continue,
        };
        assert_eq!(
            (run_id.as_str(), node.as_str()),
            (expected_run, expected_node)
        );
        observed.push((kind, agent.as_str(), *depth as usize));
    }
    observed
}

/// Checks exactly one reply per started model request at the expected caller.
pub(crate) fn assert_paired_agent_replies(
    events: &[crate::events::EventEnvelope],
    expected_run: &str,
    expected_node: &str,
    calls: usize,
) {
    use crate::events::Event;

    let llm: Vec<_> = events
        .iter()
        .filter_map(|env| {
            let (phase, run, node) = match &env.event {
                Event::LlmRequestStarted {
                    run_id, node_id, ..
                } => ("start", run_id, node_id),
                Event::LlmResponseReceived {
                    run_id, node_id, ..
                } => ("response", run_id, node_id),
                Event::LlmRequestFailed {
                    run_id, node_id, ..
                } => ("failure", run_id, node_id),
                _ => return None,
            };
            assert_eq!((run.as_str(), node.as_str()), (expected_run, expected_node));
            Some(phase)
        })
        .collect();
    assert_eq!(llm, ["start", "response"].repeat(calls));
}

/// One line per message, so transcripts compare with `assert_eq!`.
pub(crate) fn turns(messages: &[OrnoChatMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } => format!("user: {content}"),
            OrnoChatMessage::Assistant { content, .. } => format!("assistant: {content}"),
            OrnoChatMessage::ToolCalls { calls, .. } => {
                let ids: Vec<&str> = calls.iter().map(|c| c.call_id.as_str()).collect();
                format!("calls: {}", ids.join(", "))
            },
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } => format!("result {call_id}: {content}"),
        })
        .collect()
}
