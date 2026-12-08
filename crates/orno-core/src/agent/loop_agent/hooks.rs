//! Awaited hooks an embedder attaches to a [`super::LoopAgent`] to see each
//! model call, assistant turn and tool result before the loop moves on.
//!
//! Unlike `EventSink` excerpts, hooks get the whole messages the loop
//! records, and any hook can stop the run.

use async_trait::async_trait;

use crate::llm::{OrnoChatMessage, OrnoChatToolCall, ReasoningPart};

/// Embedder callbacks awaited inside the agent loop, for the root agent and
/// every subagent alike. A hook runs without a timeout; returning
/// [`HookAbort`] ends the run with `AgentError::HookAborted`.
#[async_trait]
pub trait LoopHooks: Send + Sync {
    /// Runs before every paid model request, once its provider copy is ready
    /// and before it is sent. An abort sends nothing.
    async fn before_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        _kind: LlmCallKind,
    ) -> Result<(), HookAbort> {
        Ok(())
    }

    /// Runs once per tool-call turn, before any of its calls runs. An abort
    /// runs none of them; the transcript closes them as interrupted.
    async fn before_dispatch(
        &self,
        _ctx: &HookContext<'_>,
        _turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        Ok(())
    }

    /// Runs after each tool result the loop produces, with the exact
    /// `ToolResult` message the history and transcript receive. Results
    /// closing interrupted calls never reach it. An abort skips later calls.
    async fn after_result(
        &self,
        _ctx: &HookContext<'_>,
        _call: &OrnoChatToolCall,
        _result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        Ok(())
    }
}

/// Where in a run a hook fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookContext<'a> {
    /// Run the agent call belongs to.
    pub run_id: &'a str,
    /// Node id of the agent call.
    pub node_id: &'a str,
    /// Agent name from the request; a subagent reports its own name.
    pub agent_name: &'a str,
    /// Subagent depth; `0` for the root agent.
    pub depth: u32,
    /// Zero-based loop iteration in progress.
    pub iteration: u32,
}

/// What a model request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LlmCallKind {
    /// A conversation turn.
    Turn,
    /// The history-compaction summary request.
    Summary,
}

/// An assistant turn that called tools, as the loop received it.
#[derive(Debug, Clone, Copy)]
pub struct AssistantTurn<'a> {
    /// Text the model sent alongside its tool calls.
    pub content: &'a str,
    /// Every tool call of the turn, in call order.
    pub calls: &'a [OrnoChatToolCall],
    /// Provider reasoning, as it is sent back to the model.
    pub reasoning: &'a [ReasoningPart],
}

/// A hook's refusal to let the run go on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookAbort {
    /// Why the hook stopped the run; carried into `AgentError::HookAborted`.
    pub reason: String,
}

impl HookAbort {
    /// An abort with the given reason.
    #[must_use]
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

/// Hooks that never abort; what a [`super::LoopAgent`] uses until
/// [`super::LoopAgent::with_hooks`] replaces them.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopHooks;

#[async_trait]
impl LoopHooks for NoopHooks {}
