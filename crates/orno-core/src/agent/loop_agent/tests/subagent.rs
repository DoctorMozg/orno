mod budgets;
mod cancel;
mod depth;
mod isolation;
mod root_modes;

use super::cost_budget::{CACHE_PRICE, cache_hit, response_total_tokens};
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, INTERRUPTED_TOOL_RESULT};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, EventSink, InMemorySink, Redactor, ToolDenialCode};
use crate::llm::{
    Effort, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, Usage,
    dummy::ScriptedTransport,
};
use crate::pipeline::{AgentConfig, AgentPolicy, OnHistoryOverflow, Root};
use crate::test_support::agent::CountingTool;
use crate::test_support::agent::{
    AlwaysInvalid, DottedEchoTool, RecordingScriptedTransport, request, text_response,
    tool_calls_response,
};
use crate::tool::ToolHandler;
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

pub(super) fn child_agent_config() -> AgentConfig {
    AgentConfig {
        model: "gpt-5".into(),
        effort: None,
        provider: "openai".into(),
        system: None,
        allowed_tools: Vec::new(),
        output_schema: None,
        base_url: None,
        headers: std::collections::BTreeMap::new(),
        price: None,
        retry: None,
        middleware: crate::middleware::MiddlewareConfig::default(),
        policy: AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 1_000,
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
            roots: Vec::new(),
            search: Default::default(),
            bash_env: Default::default(),
            max_parse_retries: 0,
            on_tool_denied: Default::default(),
            on_unknown_tool: Default::default(),
            max_output_corrections: None,
            on_iteration_limit: Default::default(),
            max_message_history_bytes: None,
            on_history_overflow: OnHistoryOverflow::Truncate,
            unconfined_shell: false,
            sandbox: None,
        },
    }
}

/// Parent loop wired with a `SubagentHandler` per `(name, config)` pair, the
/// same way the CLI does it.
pub(super) fn agent_with_subagents(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<dyn EventSink>,
    children: Vec<(&'static str, AgentConfig)>,
    extra_tools: Vec<Arc<dyn ToolHandler>>,
) -> Arc<LoopAgent> {
    Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let mut tools = extra_tools;
        for (name, config) in children {
            tools.push(Arc::new(crate::tool::SubagentHandler::new(
                format!("subagent.{name}"),
                name.into(),
                config,
                weak.clone(),
                sink.clone(),
            )));
        }
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            tools,
        })
    })
}

fn completed_depth(events: &[crate::events::EventEnvelope], child: &str) -> Option<u32> {
    events.iter().find_map(|e| match &e.event {
        Event::SubagentCompleted {
            child_agent, depth, ..
        } if child_agent == child => Some(*depth),
        _ => None,
    })
}

fn child_started(events: &[crate::events::EventEnvelope], child: &str) -> bool {
    events.iter().any(
        |e| matches!(&e.event, Event::SubagentStarted { child_agent, .. } if child_agent == child),
    )
}

/// Checks identity and nesting order as well as multiplicity.
pub(super) fn assert_failed_descendants(events: &[crate::events::EventEnvelope], names: &[&str]) {
    let observed = crate::test_support::agent::failed_descendant_lifecycle(events, "run_test", "n");
    let expected = names
        .iter()
        .enumerate()
        .map(|(i, name)| ("start", *name, i + 1))
        .chain(
            names
                .iter()
                .enumerate()
                .rev()
                .map(|(i, name)| ("failure", *name, i + 1)),
        )
        .collect::<Vec<_>>();
    assert_eq!(observed, expected);
}

pub(super) fn assert_paired_replies(events: &[crate::events::EventEnvelope], calls: usize) {
    crate::test_support::agent::assert_paired_agent_replies(events, "run_test", "n", calls);
}
