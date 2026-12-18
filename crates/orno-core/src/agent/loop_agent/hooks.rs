//! Awaited hooks an embedder attaches to a [`super::LoopAgent`] to see each
//! model call, assistant turn and tool result before the loop moves on.
//!
//! `before_dispatch` sees tool arguments as the model sent them and reasoning
//! verbatim; `after_result` sees each result as the loop records it. Any hook
//! at any depth can stop the whole run.

use async_trait::async_trait;

use crate::llm::{
    LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart,
};

/// Embedder callbacks awaited without a timeout, for the root agent and every subagent.
/// An already-set cancel skips a root hook. Once waiting, a ready answer is polled before cancel.
/// A [`HookAbort`] ends the root run with `AgentError::HookAborted` once it reaches root dispatch.
/// A subagent observes the root cancellation signal and settles its outstanding events.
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

    /// Receives the protected provider request without its transport-only endpoint credentials.
    async fn before_llm_request(
        &self,
        _ctx: &HookContext<'_>,
        _kind: LlmCallKind,
        _req: &LlmRequest,
    ) -> Result<(), HookAbort> {
        Ok(())
    }

    /// Receives the protected reply after usage accounting and response middleware.
    async fn after_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        _kind: LlmCallKind,
        _resp: &LlmResponse,
    ) -> Result<(), HookAbort> {
        Ok(())
    }

    /// Runs before a turn's calls, with arguments as the model sent them and reasoning verbatim;
    /// the transcript records protected arguments and filtered reasoning. An abort runs no call.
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
    /// Text sent alongside the tool calls, after the response privacy check; history and the
    /// transcript do not record it.
    pub content: &'a str,
    /// Every tool call of the turn, in call order, with arguments as the model sent them; call
    /// names and ids pass the same privacy check.
    pub calls: &'a [OrnoChatToolCall],
    /// Provider reasoning verbatim, as it is sent back to the model.
    pub reasoning: &'a [ReasoningPart],
    /// Provider blocks orno does not model, after the response privacy check, as history and
    /// the transcript record them.
    pub raw: &'a [RawBlock],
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
