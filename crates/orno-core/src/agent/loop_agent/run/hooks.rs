//! Embedder loop hooks and middleware-stage request/response gates.

use std::future::Future;
use std::sync::Arc;

use crate::control::{answer_unless_cancelled, unless_cancelled};
use crate::error::AgentError;
use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatToolCall};
use crate::middleware::pipeline::{StageAbort, check_response};
use crate::middleware::privacy::Boundary;

use super::super::LoopAgent;
use super::super::hooks::{AssistantTurn, HookAbort};
use super::state::{RequestKind, RunState};

macro_rules! run_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::WARN, $($tt)*)
    };
}

/// Turns a hook's refusal into the run's terminal error.
fn hook_outcome(
    st: &RunState<'_>,
    hook: &'static str,
    outcome: Result<(), HookAbort>,
) -> Result<(), AgentError> {
    outcome.map_err(|abort| {
        run_warn!(
            node.id = %st.ctx.node_id,
            agent.depth = st.ctx.req.depth,
            hook.name = hook,
            // Host-supplied text, unredacted: only its size reaches the logs.
            hook.reason_len = abort.reason.len(),
            "embedder hook aborted the agent run",
        );
        AgentError::HookAborted {
            hook: hook.to_owned(),
            reason: abort.reason,
        }
    })
}

/// Turns a middleware stage's refusal into the run's terminal error.
fn stage_outcome<T>(st: &RunState<'_>, outcome: Result<T, StageAbort>) -> Result<T, AgentError> {
    outcome.map_err(|abort| {
        run_warn!(
            node.id = %st.ctx.node_id,
            agent.depth = st.ctx.req.depth,
            middleware.stage = %abort.stage,
            // Stage-supplied text, unredacted: only its size reaches the logs.
            stage.reason_len = abort.reason.len(),
            "middleware stage aborted the model call",
        );
        AgentError::HookAborted {
            hook: abort.stage,
            reason: abort.reason,
        }
    })
}

/// Awaits a hook answer; a cancel already set or arriving while it is pending ends the call.
async fn await_hook(
    st: &RunState<'_>,
    hook: &'static str,
    answer: impl Future<Output = Result<(), HookAbort>>,
) -> Result<(), AgentError> {
    st.check_cancel()?;
    let outcome = if st.ctx.req.depth == 0 {
        answer_unless_cancelled(st.ctx.req.cancel.as_ref(), answer).await
    } else {
        unless_cancelled(st.ctx.req.cancel.as_ref(), answer).await
    };
    let Some(outcome) = outcome else {
        return Err(st.cancelled());
    };
    hook_outcome(st, hook, outcome)
}

impl LoopAgent {
    pub(super) async fn hook_before_llm_call(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.before_llm_call(&ctx, kind.call_kind());
        await_hook(st, "before_llm_call", answer).await?;
        st.check_cancel()
    }

    pub(super) async fn hook_before_dispatch(
        &self,
        st: &RunState<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.before_dispatch(&ctx, turn);
        await_hook(st, "before_dispatch", answer).await?;
        st.check_cancel()
    }

    /// `responded` marks the result of an accepted `Respond`: its answer already
    /// exists, so a cancel set once the hook allowed no longer fails the call.
    pub(super) async fn hook_after_result(
        &self,
        st: &RunState<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
        responded: bool,
    ) -> Result<(), AgentError> {
        let ctx = st.hook_context();
        let answer = self.hooks.after_result(&ctx, call, result);
        await_hook(st, "after_result", answer).await?;
        if responded {
            return Ok(());
        }
        st.check_cancel()
    }

    pub(super) async fn hook_before_llm_request(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        request: &LlmRequest,
    ) -> Result<(), AgentError> {
        let mut observed = LlmRequest {
            endpoint: None,
            ..request.clone()
        };
        let middleware = &st.ctx.req.middleware;
        if middleware.pii.is_some() {
            for (index, message) in request.messages.iter().enumerate() {
                let (OrnoChatMessage::Assistant { reasoning, .. }
                | OrnoChatMessage::ToolCalls { reasoning, .. }) = message
                else {
                    continue;
                };
                let protected =
                    self.guard
                        .transcript_reasoning(middleware, st.ctx.node_id, reasoning);
                if protected != *reasoning {
                    let (OrnoChatMessage::Assistant { reasoning, .. }
                    | OrnoChatMessage::ToolCalls { reasoning, .. }) =
                        &mut Arc::make_mut(&mut observed.messages)[index]
                    else {
                        unreachable!("the request copy preserves message variants");
                    };
                    *reasoning = protected;
                }
            }
        }
        let ctx = st.hook_context();
        let answer = self
            .hooks
            .before_llm_request(&ctx, kind.call_kind(), &observed);
        await_hook(st, "before_llm_request", answer).await?;
        st.check_cancel()
    }

    pub(super) async fn hook_after_llm_call(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        response: &LlmResponse,
    ) -> Result<(), AgentError> {
        let mut observed = response.clone();
        let middleware = &st.ctx.req.middleware;
        for call in &mut observed.tool_calls {
            self.guard
                .protect_denied_arguments(middleware, &mut call.fn_arguments);
        }
        observed.reasoning =
            self.guard
                .transcript_reasoning(middleware, st.ctx.node_id, &response.reasoning);
        observed.usage = st.ctx.charger.event_usage(response);
        let ctx = st.hook_context();
        let answer = self.hooks.after_llm_call(&ctx, kind.call_kind(), &observed);
        await_hook(st, "after_llm_call", answer).await?;
        st.check_cancel()
    }

    /// Validate the request chain and protect its new text before fitting or dispatch.
    pub(super) async fn stage_request(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        request: &mut LlmRequest,
    ) -> Result<(), AgentError> {
        if self.stages.is_empty() {
            return Ok(());
        }
        let before = request.clone();
        let staged = self.stages.on_request(kind.call_kind(), request);
        let Some(outcome) = unless_cancelled(st.ctx.req.cancel.as_ref(), staged).await else {
            return Err(st.cancelled());
        };
        stage_outcome(st, outcome)?;
        stage_outcome(
            st,
            self.stages.check_request(
                kind.call_kind(),
                !st.ctx.req.history.is_empty(),
                &before,
                request,
            ),
        )?;
        let middleware = &st.ctx.req.middleware;
        if middleware.pii.is_some() {
            if request.prompt != before.prompt {
                self.guard.protect_request_string(
                    middleware,
                    &mut request.prompt,
                    Boundary::Content,
                )?;
            }
            if request.system != before.system
                && let Some(system) = &mut request.system
            {
                self.guard
                    .protect_request_string(middleware, system, Boundary::Content)?;
            }
            let history_len = before.messages.len();
            drop(before);
            self.guard
                .protect_messages(middleware, &mut request.messages, history_len)?;
        }
        Ok(())
    }

    /// Runs registered stages on a protected reply, then final egress on what they hand back.
    pub(super) async fn stage_response(
        &self,
        st: &RunState<'_>,
        kind: RequestKind,
        response: &mut LlmResponse,
    ) -> Result<(), AgentError> {
        if self.stages.is_empty() {
            return Ok(());
        }
        let before = response.clone();
        let staged = self.stages.on_response(kind.call_kind(), response);
        let Some(outcome) = unless_cancelled(st.ctx.req.cancel.as_ref(), staged).await else {
            return Err(st.cancelled());
        };
        stage_outcome(st, outcome)?;
        stage_outcome(st, check_response(&before, response))?;
        let middleware = &st.ctx.req.middleware;
        if middleware.pii.is_some() {
            self.guard.protect_text(middleware, &mut response.content)?;
        }
        Ok(())
    }
}
