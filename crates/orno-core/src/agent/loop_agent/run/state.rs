//! Per-run state, request classification, cancellation, and turn-limit helpers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::agent::{AgentPublications, AgentRequest, BudgetScope};
use crate::error::{AgentError, ToolError};
use crate::llm::output_schema::{OutputContract, final_turn_notice};
use crate::llm::{EffortResolution, OrnoChatMessage, OrnoChatTool};
use crate::middleware::budget::ContextFit;
use crate::pipeline::OnIterationLimit;
use crate::tool::CallbackFailure;

use super::super::history::History;
use super::super::hooks::{HookContext, LlmCallKind};
use super::super::policy::ArgumentValidators;

macro_rules! run_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::INFO, $($tt)*)
    };
}

/// Appended to the last tool result before the final turn under `wrap_up`.
const WRAP_UP_NOTICE: &str = "This is your last turn: calling a tool on it fails the task. \
     Answer now in plain text with what you have and say what is left unfinished.";

/// Per-call cap on tool output appended to the history when the policy
/// sets none.
const DEFAULT_MAX_TOOL_OUTPUT_BYTES: usize = 256 * 1024;

/// What a model request is for. Only conversation turns move the context cut.
#[derive(Debug, Clone, Copy)]
pub(in crate::agent::loop_agent) enum RequestKind {
    Turn { require_respond: bool },
    Summary,
}

impl RequestKind {
    pub(super) fn require_respond(self) -> bool {
        matches!(
            self,
            Self::Turn {
                require_respond: true
            }
        )
    }

    pub(super) fn call_kind(self) -> LlmCallKind {
        match self {
            Self::Turn { .. } => LlmCallKind::Turn,
            Self::Summary => LlmCallKind::Summary,
        }
    }
}

/// Inputs fixed for the whole `run` plus the history that grows with it.
pub(in crate::agent::loop_agent) struct RunState<'a> {
    pub(in crate::agent::loop_agent) run_id: &'a str,
    pub(in crate::agent::loop_agent) node_id: &'a str,
    pub(in crate::agent::loop_agent) req: &'a AgentRequest,
    pub(super) state_buffer: &'a Mutex<Value>,
    pub(super) declared_tools: Arc<Vec<OrnoChatTool>>,
    pub(super) wire_to_declared: HashMap<String, &'a str>,
    pub(in crate::agent::loop_agent) history: History,
    /// Seeded messages precede new calls, whose tool names come from this run's schemas.
    pub(in crate::agent::loop_agent) seeded_prefix_len: usize,
    /// Messages this call added to the conversation; compaction never touches it.
    pub(in crate::agent::loop_agent) transcript: Vec<OrnoChatMessage>,
    /// Calibration and eviction cut for `context_budget`, kept across turns.
    pub(in crate::agent::loop_agent) context: ContextFit,
    pub(super) budget: Arc<BudgetScope>,
    /// Spent `max_parse_retries` allowance: counted per run, not per turn.
    pub(super) parse_retries_used: u8,
    /// `Some` when the request carries an `output_schema`.
    pub(super) output: Option<OutputContract>,
    /// Zero-based index of the iteration in progress.
    pub(super) iteration: u32,
    /// The effort the last conversation turn resolved to; `send_llm` only borrows the state.
    pub(super) last_effort: Mutex<Option<EffortResolution>>,
    pub(super) validators: ArgumentValidators,
}

impl RunState<'_> {
    pub(super) fn hook_context(&self) -> HookContext<'_> {
        HookContext {
            run_id: self.run_id,
            node_id: self.node_id,
            agent_name: &self.req.agent_name,
            depth: self.req.depth,
            iteration: self.iteration,
        }
    }

    /// Every checkpoint returns this error at once, so the cancel is logged once per call.
    pub(super) fn cancelled(&self) -> AgentError {
        run_info!(
            node.id = %self.node_id,
            agent.iteration = self.iteration,
            "agent call cancelled by the embedder",
        );
        AgentError::Cancelled
    }

    pub(super) fn check_cancel(&self) -> Result<(), AgentError> {
        if AgentPublications::cancel_requested(self.req.cancel.as_ref()) {
            return Err(self.cancelled());
        }
        Ok(())
    }

    pub(super) fn tool_failure(&self, error: AgentError) -> AgentError {
        match error {
            AgentError::Cancelled => self.cancelled(),
            AgentError::Tool {
                source: ToolError::HookAborted { hook, reason },
                ..
            } => self
                .check_cancel()
                .err()
                .unwrap_or(AgentError::HookAborted { hook, reason }),
            AgentError::Tool {
                source: ToolError::Invocation { ref source, .. },
                ..
            } if matches!(
                source.downcast_ref::<AgentError>(),
                Some(AgentError::Cancelled)
            ) =>
            {
                self.cancelled()
            },
            // The hub can retire a callback, directly or below a subagent, after the select
            // polled the signal.
            AgentError::Tool {
                source: ToolError::Invocation { ref source, .. },
                ..
            } if matches!(
                source.downcast_ref::<CallbackFailure>(),
                Some(CallbackFailure::Retired)
            ) =>
            {
                self.check_cancel().err().unwrap_or(error)
            },
            other => other,
        }
    }

    pub(super) fn model_output_cap(&self) -> usize {
        self.req
            .policy
            .max_tool_output_bytes
            .unwrap_or(DEFAULT_MAX_TOOL_OUTPUT_BYTES)
    }

    /// Under `output_schema` the last iteration and the last tool call are
    /// kept for `Respond`, so a run that explored too long still answers.
    fn respond_only_at(&self, iteration: u32) -> bool {
        self.output.is_some()
            && (iteration.saturating_add(1) >= self.req.policy.max_iterations
                || self.budget.tool_calls_free(false) == Some(0))
    }

    /// Whether `iteration` is the last one and `on_iteration_limit` asks the
    /// model to answer on it instead of calling more tools.
    fn wraps_up_at(&self, iteration: u32) -> bool {
        self.req.policy.on_iteration_limit == OnIterationLimit::WrapUp
            && iteration.saturating_add(1) == self.req.policy.max_iterations
    }

    /// The notice for the turn before `next` when `next` is the last one.
    pub(super) fn last_turn_notice(&self, next: u32) -> Option<String> {
        if self.respond_only_at(next) {
            Some(final_turn_notice())
        } else if self.wraps_up_at(next) {
            Some(WRAP_UP_NOTICE.to_owned())
        } else {
            None
        }
    }

    /// Whether a call that would itself hold back `held` calls must not run,
    /// so every loop on the chain keeps a call for its answer. A call the
    /// plain budget cannot fit still fails with `BudgetExceeded`.
    pub(super) fn kept_for_answers(&self, held: u32) -> bool {
        if self.respond_only_at(self.iteration) {
            return true;
        }
        let fits = self
            .budget
            .tool_calls_remaining()
            .is_none_or(|left| left > 0);
        fits && self
            .budget
            .tool_calls_free(false)
            .is_some_and(|free| free <= held)
    }
}
