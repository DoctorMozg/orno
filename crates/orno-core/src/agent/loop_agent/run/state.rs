//! Per-run immutable context, conversation state, turn progress, and cancellation helpers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::agent::{AgentPublications, AgentRequest, BudgetScope};
use crate::error::{AgentError, ToolError};
use crate::llm::output_schema::OutputContract;
use crate::llm::{EffortResolution, OrnoChatMessage, OrnoChatTool};
use crate::middleware::budget::ContextFit;
use crate::tool::CallbackFailure;

use super::super::history::History;
use super::super::hooks::{HookContext, LlmCallKind};
use super::super::policy::ArgumentValidators;
use super::usage::{TurnBudget, UsageCharger};

macro_rules! run_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::INFO, $($tt)*)
    };
}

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

/// Inputs fixed for the whole `run`, shared immutably across turns and calls.
pub(in crate::agent::loop_agent) struct RunCtx<'a> {
    pub(in crate::agent::loop_agent) run_id: &'a str,
    pub(in crate::agent::loop_agent) node_id: &'a str,
    pub(in crate::agent::loop_agent) req: &'a AgentRequest,
    pub(super) state_buffer: &'a Mutex<Value>,
    pub(super) declared_tools: Arc<Vec<OrnoChatTool>>,
    pub(super) wire_to_declared: HashMap<String, &'a str>,
    pub(super) budget: Arc<BudgetScope>,
    pub(super) charger: UsageCharger,
    pub(super) validators: ArgumentValidators,
}

impl RunCtx<'_> {
    fn hook_context(&self, iteration: u32) -> HookContext<'_> {
        HookContext {
            run_id: self.run_id,
            node_id: self.node_id,
            agent_name: &self.req.agent_name,
            depth: self.req.depth,
            iteration,
        }
    }

    /// Every checkpoint returns this error at once, so the cancel is logged once per call.
    pub(super) fn cancelled(&self, iteration: u32) -> AgentError {
        run_info!(
            node.id = %self.node_id,
            agent.iteration = iteration,
            "agent call cancelled by the embedder",
        );
        AgentError::Cancelled
    }

    fn check_cancel(&self, iteration: u32) -> Result<(), AgentError> {
        if AgentPublications::cancel_requested(self.req.cancel.as_ref()) {
            return Err(self.cancelled(iteration));
        }
        Ok(())
    }

    pub(super) fn tool_failure(&self, iteration: u32, error: AgentError) -> AgentError {
        match error {
            AgentError::Cancelled => self.cancelled(iteration),
            AgentError::Tool {
                source: ToolError::HookAborted { hook, reason },
                ..
            } => self
                .check_cancel(iteration)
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
                self.cancelled(iteration)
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
                self.check_cancel(iteration).err().unwrap_or(error)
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

    fn turn_budget(&self, has_output_contract: bool) -> TurnBudget<'_> {
        TurnBudget::new(&self.budget, &self.req.policy, has_output_contract)
    }
}

/// Conversation messages and context-window state accumulated across turns.
pub(in crate::agent::loop_agent) struct Conversation {
    pub(in crate::agent::loop_agent) history: History,
    /// Seeded messages precede new calls, whose tool names come from this run's schemas.
    pub(in crate::agent::loop_agent) seeded_prefix_len: usize,
    /// Messages this call added to the conversation; compaction never touches it.
    pub(in crate::agent::loop_agent) transcript: Vec<OrnoChatMessage>,
    /// Calibration and eviction cut for `context_budget`, kept across turns.
    pub(in crate::agent::loop_agent) context: ContextFit,
}

/// Mutable per-turn counters and active contract for one run.
pub(super) struct RunProgress {
    /// Spent `max_parse_retries` allowance: counted per run, not per turn.
    pub(super) parse_retries_used: u8,
    /// `Some` when the request carries an `output_schema`.
    pub(super) output: Option<OutputContract>,
    /// Zero-based index of the iteration in progress.
    pub(super) iteration: u32,
    /// The effort the last conversation turn resolved to.
    pub(super) last_effort: Option<EffortResolution>,
}

/// Disjoint immutable context, conversation state, and turn progress for one run.
pub(in crate::agent::loop_agent) struct RunState<'a> {
    pub(in crate::agent::loop_agent) ctx: RunCtx<'a>,
    pub(in crate::agent::loop_agent) conversation: Conversation,
    pub(super) progress: RunProgress,
}

impl RunState<'_> {
    pub(super) fn hook_context(&self) -> HookContext<'_> {
        self.ctx.hook_context(self.progress.iteration)
    }

    pub(super) fn cancelled(&self) -> AgentError {
        self.ctx.cancelled(self.progress.iteration)
    }

    pub(super) fn check_cancel(&self) -> Result<(), AgentError> {
        self.ctx.check_cancel(self.progress.iteration)
    }

    pub(in crate::agent::loop_agent) fn turn_budget(&self) -> TurnBudget<'_> {
        self.ctx.turn_budget(self.progress.output.is_some())
    }
}
