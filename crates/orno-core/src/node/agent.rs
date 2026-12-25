//! Adapter between the `NodeExecutor` seam and the [`Agent`] seam.
//!
//! `AgentExecutor` translates `NodeRequest::Agent` into an `AgentRequest`,
//! delegates to an `Arc<dyn Agent>`, and packages the `AgentOutput` back
//! into `NodeResponse` JSON. All loop behavior — LLM dispatch, event
//! emission, policy checks — lives inside the injected `Agent` impl
//! (`LoopAgent` today).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use serde_json::json;
use tracing::instrument;

#[cfg(test)]
use crate::agent::LoopAgent;
use crate::agent::{Agent, AgentOutput, AgentRequest};
use crate::error::{AgentError, NodeError};
#[cfg(test)]
use crate::events::EventSink;
#[cfg(test)]
use crate::llm::LlmTransport;
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::pipeline::RetryPolicy;

use super::{AgentNodeRequest, NodeExecutor, NodeRequest, NodeResponse};

pub struct AgentExecutor {
    agent: Arc<dyn Agent>,
    middleware: BTreeMap<String, Arc<ResolvedMiddleware>>,
    retry: BTreeMap<String, RetryPolicy>,
    run_deadline: Option<Instant>,
}

impl AgentExecutor {
    /// Construct an adapter backed by a caller-supplied `Agent`. Primary
    /// construction point for embedders and tests that want to swap in
    /// a fake agent implementation.
    #[must_use]
    pub fn from_agent(agent: Arc<dyn Agent>) -> Self {
        Self {
            agent,
            middleware: BTreeMap::new(),
            retry: BTreeMap::new(),
            run_deadline: None,
        }
    }

    /// Use the pipeline's resolved policies when constructing root agent requests.
    #[must_use]
    pub fn with_middleware(
        mut self,
        middleware: BTreeMap<String, Arc<ResolvedMiddleware>>,
    ) -> Self {
        self.middleware = middleware;
        self
    }

    /// Use each agent's effective retry policy for its root calls; an agent
    /// missing from `retry` gets [`RetryPolicy::default`].
    #[must_use]
    pub fn with_retry(mut self, retry: BTreeMap<String, RetryPolicy>) -> Self {
        self.retry = retry;
        self
    }

    /// Cap every root call's LLM retry waits at the run's wall-clock end, besides
    /// the call's own timeout.
    #[must_use]
    pub fn with_run_deadline(mut self, deadline: Instant) -> Self {
        self.run_deadline = Some(deadline);
        self
    }

    /// Construct a test adapter with the default body-excerpt cap.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_defaults(
        transport: Arc<dyn LlmTransport>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        Self::from_agent(Arc::new(LoopAgent::with_defaults(transport, sink)))
    }
}

#[async_trait]
impl NodeExecutor for AgentExecutor {
    #[instrument(
        skip(self, req),
        fields(node.id = %node_id, node.kind = "agent", pipeline.run_id = %run_id),
    )]
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(agent_node) = req else {
            return Err(NodeError::Execution {
                id: node_id.to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "AgentExecutor received non-agent NodeRequest",
                )
                .into(),
            });
        };
        let AgentNodeRequest {
            agent,
            initial_prompt,
            history,
            system,
            provider,
            model,
            effort,
            policy,
            allowed_tools,
            output_schema,
            endpoint,
            price,
            parent_budget,
            deadline,
            workspace,
            controls,
        } = *agent_node;

        let middleware = self.middleware.get(&agent).cloned().unwrap_or_default();
        let retry = self.retry.get(&agent).copied().unwrap_or_default();
        let agent_req = AgentRequest {
            middleware: Arc::clone(&middleware),
            agent_name: agent,
            initial_prompt: Arc::from(initial_prompt),
            history,
            system: system.map(Arc::from),
            provider: Arc::from(provider),
            model: Arc::from(model),
            effort,
            policy,
            allowed_tools,
            // Root agent calls always enter at depth 0. A
            // subagent tool call from depth N dispatches the child at
            // `N + 1`; see `LoopAgent::run` for the recursion gate.
            depth: 0,
            // A root call has no parent loop to charge; it charges the
            // run-level scope. Children get theirs from `SubagentHandler`.
            parent_budget,
            ancestor_roots: Vec::new(),
            output_schema: output_schema.map(|schema| *schema),
            endpoint,
            retry,
            deadline: earliest(deadline, self.run_deadline),
            price,
            // Only SDK and embedder calls carry a cancel signal; JS script calls never do and
            // stop through SIGINT and per-call timeouts instead.
            cancel: controls.cancel,
            // A caller opts in because streaming uses a different transport path.
            stream: controls.stream,
            workspace,
        };

        let run = self.agent.run(run_id, node_id, agent_req).await;
        let output = run
            .result
            .map_err(|err| agent_error_to_node(node_id, err))?;

        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: agent_output_to_json(&output, &run.transcript, middleware.pii.is_some()),
        })
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The agent error stays reachable through the `source()` chain.
fn agent_error_to_node(id: &str, err: AgentError) -> NodeError {
    NodeError::Execution {
        id: id.to_string(),
        source: Box::new(err),
    }
}

/// Shape `AgentOutput` into the object the script receives as the agent
/// result. The wire shape carries `output` for the final LLM
/// text, `state` for the `SetState`-written object and `json` for the
/// validated `output_schema` answer. `state` and `json` are only present
/// when the agent produced them so other pipelines see no shape change.
/// `usage` is the last turn's; `total_usage` is the whole call including
/// subagents, its total the weighted budget spend. `transcript` is always present.
/// The agent already zeroes cache counts under `pii`; `total_usage` then also drops their keys.
fn agent_output_to_json(
    out: &AgentOutput,
    transcript: &[OrnoChatMessage],
    pii: bool,
) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("output".to_string(), json!(out.content));
    if let Some(state) = &out.state {
        obj.insert("state".to_string(), state.clone());
    }
    if let Some(json) = &out.json {
        obj.insert("json".to_string(), json.clone());
    }
    obj.insert("finish_reason".to_string(), json!(out.finish_reason));
    obj.insert("usage".to_string(), json!(out.usage));
    let mut total = json!({
        "input_tokens": out.input_tokens,
        "output_tokens": out.output_tokens,
        "total_tokens": out.budget_tokens,
    });
    if !pii {
        total["cache_read_tokens"] = json!(out.cache_read_tokens);
        total["cache_write_tokens"] = json!(out.cache_write_tokens);
    }
    obj.insert("total_usage".to_string(), total);
    if let Some(effort) = &out.effort {
        obj.insert("effort".to_string(), json!(effort));
    }
    if let Some(cost) = out.total_cost_usd {
        obj.insert("cost_usd".to_string(), json!(cost));
    }
    obj.insert("transcript".to_string(), json!(transcript));
    serde_json::Value::Object(obj)
}

#[cfg(test)]
mod tests;
