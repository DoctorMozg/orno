//! `Subagent` tool — delegate a sub-task to a child agent loop.
//! One handler instance is registered per
//! `subagent.<child-agent-name>` entry in the parent agent's
//! `allowed_tools` list. `invoke` recursively dispatches back into the
//! shared [`Agent`] with a child [`AgentRequest`] carrying the
//! child's own provider / model / policy / `allowed_tools` and a depth
//! counter `caller_depth + 1`.
//!
//! The handler holds a `Weak<dyn Agent>` back-pointer to break the
//! `Arc` cycle (`LoopAgent` → tools → `SubagentHandler` → `LoopAgent`).
//! The weak ref is upgraded per call; failure to upgrade means the
//! parent was dropped mid-dispatch, which is a caller bug — we surface
//! it as a `ToolError::Invocation` rather than panicking.
//!
//! Depth enforcement lives in `LoopAgent` (where policy lives), not
//! here — the handler is a single-purpose dispatcher. A parent that
//! gates a subagent call on `max_subagent_depth` (the remaining levels of
//! delegation; a call is allowed while it is >= 1) emits
//! `Event::SubagentDepthExceeded` and never reaches
//! [`SubagentHandler::invoke`].

mod feedback;
mod roots;

use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Instant;

use async_trait::async_trait;
use serde_json::{Value, json};
use tracing::{debug, instrument};

use super::{Agent, AgentPublications, AgentRequest, CancelSignal, finish_delegation};
use crate::error::{AgentError, ToolError};
use crate::events::{Event, EventSink};
use crate::middleware::ResolvedMiddleware;
use crate::pipeline::{AgentConfig, AgentPolicy, RetryPolicy};
use crate::tool::{ToolEffect, ToolEffects, ToolHandler, ToolInvocation, ToolOutput};

const SUBAGENT_DIAGNOSTIC_BYTES: usize = 2048;

/// Dispatches a named agent as a tool and records the child's lifecycle.
#[derive(Clone)]
pub struct SubagentHandler {
    /// declared tool name, e.g. `subagent.contributor_vibes`. This
    /// is what `ToolHandler::name()` returns and what appears in a
    /// parent agent's `allowed_tools` list. `LoopAgent` translates to
    /// the wire-safe form (dots → underscores) when presenting the
    /// tool schema to the LLM.
    tool_name: String,
    /// Name of the child agent — the key in `Pipeline.agents` this
    /// handler delegates to. Carried separately from `tool_name` so
    /// `Event::SubagentStarted / Completed / Failed` can surface the
    /// raw agent identifier without re-parsing the dotted form.
    child_agent_name: String,
    /// Configuration the child loop runs under. Cloned from
    /// `Pipeline.agents.<child>` at pipeline-load time; the handler
    /// owns its copy so a mid-run pipeline mutation cannot change
    /// the child's policy.
    child_config: AgentConfig,
    child_middleware: Arc<ResolvedMiddleware>,
    /// Retry policy of the child's LLM calls; [`Self::with_retry`] sets the plan-resolved one.
    child_retry: RetryPolicy,
    /// Run's wall-clock end, capping the child's LLM retry waits; set by [`Self::with_run_deadline`].
    run_deadline: Option<Instant>,
    /// Effect class derived once from `child_config.policy` at
    /// construction. Pipeline-load compose-down already guarantees
    /// child.policy ≤ parent.policy on both axes, so returning the
    /// child's declared effect — rather than a conservative
    /// `MutationsAndNetwork` union — lets a read-only parent
    /// legitimately delegate to a read-only child.
    declared_effect: ToolEffect,
    /// Weak back-pointer to the parent [`Agent`]. Upgraded per
    /// call. Using `Weak` — rather than `Arc` — breaks the cycle that
    /// would otherwise leak `LoopAgent` forever (the parent's `tools`
    /// vector keeps an `Arc<SubagentHandler>` alive, and an `Arc`
    /// back-pointer would complete the cycle).
    parent: Weak<dyn Agent>,
    /// Shared sink used to emit `Subagent*` lifecycle events so the
    /// parent's audit trail records the child's dispatch without
    /// requiring the child's own run to surface it through
    /// `NodeFinished`.
    sink: Arc<dyn EventSink>,
}

impl std::fmt::Debug for SubagentHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `child_config` and `sink` are intentionally omitted — the
        // first carries the full AgentConfig tree (noise in logs) and
        // the second is a trait-object with no useful `Debug`. The
        // `finish_non_exhaustive` form says so explicitly.
        f.debug_struct("SubagentHandler")
            .field("tool_name", &self.tool_name)
            .field("child_agent_name", &self.child_agent_name)
            .field("parent_alive", &(self.parent.strong_count() > 0))
            .finish_non_exhaustive()
    }
}

impl SubagentHandler {
    /// Build a handler that dispatches to the named child agent
    /// through the supplied `Agent`. `tool_name` must match the
    /// `allowed_tools` entry exactly — the CLI builds it as
    /// `format!("subagent.{child_agent_name}")` so the two forms stay
    /// aligned.
    #[must_use]
    pub fn new(
        tool_name: String,
        child_agent_name: String,
        child_config: AgentConfig,
        parent: Weak<dyn Agent>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
        let declared_effect = effect_from_policy(&child_config.policy);
        let child_middleware = Arc::new(child_config.middleware.resolve(None));
        let child_retry = child_config.retry.unwrap_or_default();
        Self {
            tool_name,
            child_agent_name,
            child_config,
            child_middleware,
            child_retry,
            run_deadline: None,
            declared_effect,
            parent,
            sink,
        }
    }

    /// Attach the child's policy resolved against pipeline defaults.
    #[must_use]
    pub fn with_middleware(mut self, middleware: Arc<ResolvedMiddleware>) -> Self {
        self.child_middleware = middleware;
        self
    }

    /// Attach the child's retry policy resolved against the plan's.
    #[must_use]
    pub fn with_retry(mut self, retry: RetryPolicy) -> Self {
        self.child_retry = retry;
        self
    }

    /// Cap the child's LLM retry waits at the run's wall-clock end.
    #[must_use]
    pub fn with_run_deadline(mut self, deadline: Instant) -> Self {
        self.run_deadline = Some(deadline);
        self
    }

    fn cancelled(&self) -> ToolError {
        ToolError::Invocation {
            name: self.tool_name.clone(),
            source: Box::new(AgentError::Cancelled),
        }
    }

    #[instrument(
        name = "invoke",
        skip(self, args),
        fields(
            tool.name = %self.tool_name,
            subagent.child = %self.child_agent_name,
            subagent.depth = inv.depth + 1,
            tool.call_id = %inv.call_id,
        ),
    )]
    async fn run_child(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        let prompt =
            args.get("prompt")
                .and_then(Value::as_str)
                .ok_or_else(|| ToolError::InvalidArgs {
                    name: self.tool_name.clone(),
                    message: "missing or non-string `prompt`".to_string(),
                })?;
        let parent = self.parent.upgrade().ok_or_else(|| ToolError::Invocation {
            name: self.tool_name.clone(),
            source: Box::new(std::io::Error::other(
                "parent LoopAgent was dropped before subagent dispatch — this is a construction bug",
            )),
        })?;
        let child_req = self.child_request(&inv, Arc::from(prompt)).await?;
        let child_depth = child_req.depth;
        AgentPublications::record(
            &self.sink,
            Event::SubagentStarted {
                run_id: inv.run_id.to_string(),
                parent_node_id: inv.node_id.to_string(),
                child_agent: self.child_agent_name.clone(),
                depth: child_depth,
            },
            inv.cancel.as_ref(),
        )
        .await;

        debug!(
            subagent.child = %self.child_agent_name,
            subagent.depth = child_depth,
            "entering subagent loop",
        );

        // The child's transcript stays private: the parent sees only its answer.
        let child_result = if inv.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            Err(AgentError::Cancelled)
        } else {
            let child = parent.run(inv.run_id, inv.node_id, child_req);
            finish_delegation(inv.cancel.as_ref(), child)
                .await
                .map_or(Err(AgentError::Cancelled), |run| run.result)
        };
        match child_result {
            Ok(output) => {
                self.record_completion(&inv, &output).await;
                self.parent_feedback(&inv, output, model_cap)
                    .map(ToolOutput::from)
            },
            Err(err) => self.failure_feedback(&inv, err).await,
        }
    }

    async fn child_request(
        &self,
        inv: &ToolInvocation<'_>,
        prompt: Arc<str>,
    ) -> Result<AgentRequest, ToolError> {
        let root_check = self.check_child_roots_blocking(inv);
        let ancestor_roots = if let Some(cancel) = &inv.cancel {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(self.cancelled()),
                roots = root_check => roots?,
            }
        } else {
            root_check.await?
        };
        let endpoint = self
            .child_config
            .endpoint()
            .map_err(|e| ToolError::Invocation {
                name: self.tool_name.clone(),
                source: Box::new(e),
            })?;

        Ok(AgentRequest {
            agent_name: self.child_agent_name.clone(),
            initial_prompt: prompt,
            history: Vec::new(),
            system: self.child_config.system.clone().map(Arc::from),
            provider: Arc::from(self.child_config.provider.as_str()),
            model: Arc::from(self.child_config.model.as_str()),
            effort: self.child_config.effort,
            policy: self.child_config.policy.clone(),
            middleware: Arc::clone(&self.child_middleware),
            allowed_tools: self.child_config.allowed_tools.clone(),
            depth: inv.depth + 1,
            // Charging the parent's scope is what makes token and tool-call
            // limits hold across the whole subagent tree.
            parent_budget: inv.budget.clone(),
            ancestor_roots,
            output_schema: self.child_config.output_schema.clone(),
            endpoint,
            retry: self.child_retry,
            // The child may not outlive the parent call nor the run, whichever ends first.
            deadline: earliest(inv.deadline, self.run_deadline),
            price: self.child_config.price,
            cancel: inv.cancel.clone(),
            // The parent receives the child's answer as a tool result, never its deltas.
            stream: None,
            // A child of a workspace-bound call runs its commands in the same worktree.
            workspace: inv.workspace.map(Path::to_path_buf),
        })
    }
}

#[async_trait]
impl ToolHandler for SubagentHandler {
    fn name(&self) -> &str {
        &self.tool_name
    }
    fn description(&self) -> &str {
        // Static phrasing keeps the prompt-surface deterministic. The
        // child agent name is captured in the tool identifier the
        // LLM already sees, so it does not need to be repeated here.
        "Delegate a sub-task to a child agent. Provide `prompt` describing the task."
    }
    fn schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "The task to delegate to the sub-agent.",
                }
            },
            "required": ["prompt"]
        })
    }
    fn effect(&self) -> ToolEffect {
        // Derived from the child agent's policy at construction.
        // Pipeline-load compose-down already guarantees child ≤ parent,
        // so the parent's gate never has to over-approximate with
        // `MutationsAndNetwork`.
        self.declared_effect
    }

    fn effects(&self) -> ToolEffects {
        ToolEffects::from_policy(&self.child_config.policy)
    }

    fn gate_network_arguments(&self) -> bool {
        false
    }

    fn delegated_agent(&self) -> Option<&str> {
        Some(&self.child_agent_name)
    }

    fn reserved_tool_calls(&self) -> u32 {
        u32::from(self.child_config.output_schema.is_some())
    }

    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        self.invoke_output(inv, args, usize::MAX)
            .await
            .map(|output| output.text)
    }

    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        AgentPublications::run(self.run_child(inv, args, model_cap)).await
    }
}

/// Map a child agent's `(allow_mutations, allow_network)` pair to the
/// `ToolEffect` variant the parent's policy gate should evaluate. Any
/// future `AgentPolicy` boolean that gates an effect class must surface
/// here, never silently.
fn effect_from_policy(policy: &AgentPolicy) -> ToolEffect {
    match (policy.allow_mutations, policy.allow_network) {
        (false, false) => ToolEffect::ReadOnly,
        (true, false) => ToolEffect::Mutations,
        (false, true) => ToolEffect::Network,
        (true, true) => ToolEffect::MutationsAndNetwork,
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests;
