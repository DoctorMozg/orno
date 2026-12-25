//! Model transport dispatch, effort resolution, streaming, and failure pairing.

use std::future::Future;
use std::sync::Arc;

use crate::agent::AgentPublications;
use crate::control::unless_cancelled;
use crate::error::{AgentError, LlmError};
use crate::events::{Event, LlmFailure};
use crate::llm::{
    DestinationPolicy, EffortResolution, LlmRequest, LlmResponse, PreparedCompletion,
};

use super::super::LoopAgent;
use super::state::{RequestKind, RunCtx, RunState};
use super::usage::UsageMeter;

macro_rules! run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::DEBUG, $($tt)*)
    };
}

macro_rules! run_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::WARN, $($tt)*)
    };
}

/// With an output contract, the loop corrects an empty reply like any reply
/// that skipped `Respond`; without one there is nothing to use.
fn reject_empty_reply(kind: RequestKind, response: &LlmResponse) -> Result<(), AgentError> {
    if kind.require_respond() || !response.content.is_empty() || !response.tool_calls.is_empty() {
        return Ok(());
    }
    let finish_reason = response.finish_reason.as_deref().unwrap_or("unknown");
    run_warn!(finish_reason, "provider returned an empty reply");
    Err(AgentError::Llm(LlmError::ParseError(format!(
        "provider returned no text content (finish_reason: {finish_reason})"
    ))))
}

impl LoopAgent {
    pub(super) async fn request_llm(
        &self,
        st: &mut RunState<'_>,
    ) -> Result<LlmResponse, AgentError> {
        let llm_req = Self::build_llm_request(st)?;
        let kind = RequestKind::Turn {
            require_respond: st.progress.output.is_some(),
        };
        self.send_llm(st, llm_req, kind).await
    }

    /// Prepares the provider copy, pairs started requests with a terminal event,
    /// and accounts for every paid response.
    pub(in crate::agent::loop_agent) async fn send_llm(
        &self,
        st: &mut RunState<'_>,
        llm_req: LlmRequest,
        kind: RequestKind,
    ) -> Result<LlmResponse, AgentError> {
        let (llm_req, estimated_input_tokens) = self.prepare_llm_request(st, llm_req, kind).await?;
        self.hook_before_llm_call(st, kind).await?;
        self.hook_before_llm_request(st, kind, &llm_req).await?;
        let req = st.ctx.req;
        let prompt_excerpt = self.prompt_excerpt(req, &llm_req)?;
        let system_excerpt = llm_req.system.as_deref().map(|s| self.excerpt_for_wire(s));
        let effort_req = llm_req.effort.is_some().then(|| llm_req.clone());
        let owned_meter = UsageMeter::for_stream(req.stream.as_ref());
        let meter = owned_meter.as_ref();
        let iteration = st.progress.iteration;
        let completion = self
            .prepare_completion(&st.ctx, llm_req, (iteration, kind), meter)
            .await?;
        let effort = self
            .resolve_effort(&st.ctx, iteration, effort_req.as_ref())
            .await?;
        if matches!(kind, RequestKind::Turn { .. }) {
            st.progress.last_effort.clone_from(&effort);
        }
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestStarted {
                run_id: st.ctx.run_id.to_string(),
                node_id: st.ctx.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                prompt_excerpt,
                system_excerpt,
                effort,
            },
            req.cancel.as_ref(),
        )
        .await;

        let mut response = self
            .await_completion(&st.ctx, iteration, completion, meter)
            .await?;

        if let (Some(estimated), Some(usage)) = (estimated_input_tokens, &response.usage) {
            st.conversation
                .context
                .observe(estimated, usage.input_tokens);
        }
        // A received reply can be billable even when privacy blocks its payload.
        let charged = st.ctx.charger.charge_reply(meter, &response);
        let protection = self
            .guard
            .protect_llm_response(&req.middleware, &mut response);
        self.record_llm_response(&st.ctx, &response, protection.is_ok())
            .await;
        protection?;
        charged?;
        self.stage_response(st, kind, &mut response).await?;
        self.hook_after_llm_call(st, kind, &response).await?;
        reject_empty_reply(kind, &response)?;
        Ok(response)
    }

    async fn record_llm_response(&self, ctx: &RunCtx<'_>, response: &LlmResponse, protected: bool) {
        let req = ctx.req;
        let (finish_reason, content_excerpt) = if protected {
            (
                response.finish_reason.clone(),
                self.excerpt_for_wire(&response.content),
            )
        } else {
            (None, String::new())
        };
        AgentPublications::record(
            &self.config.sink,
            Event::LlmResponseReceived {
                run_id: ctx.run_id.to_string(),
                node_id: ctx.node_id.to_string(),
                finish_reason,
                usage: ctx.charger.event_usage(response),
                reported_usage: req.middleware.cache_telemetry.and(response.reported_usage),
                cost_usd: ctx.charger.response_cost(response),
                content_excerpt,
            },
            req.cancel.as_ref(),
        )
        .await;
    }

    /// Called after `prepare_completion`, so a protected call resolves through its
    /// checked discovery. A turn's resolution becomes `AgentOutput.effort`.
    async fn resolve_effort(
        &self,
        ctx: &RunCtx<'_>,
        iteration: u32,
        llm_req: Option<&LlmRequest>,
    ) -> Result<Option<EffortResolution>, AgentError> {
        let Some(llm_req) = llm_req else {
            return Ok(None);
        };
        let policy = DestinationPolicy::from_middleware(Arc::clone(&ctx.req.middleware));
        let discovery = self.config.transport.resolve_effort(llm_req, &policy);
        // No request has started yet, so a cancel here has no `LlmRequestFailed` to pair.
        let Some(effort) = unless_cancelled(ctx.req.cancel.as_ref(), discovery).await else {
            return Err(ctx.cancelled(iteration));
        };
        Ok(effort)
    }

    /// Starts the model call; a turn streams through `meter` to the request's
    /// observer unless `pii` is set.
    async fn prepare_completion<'a>(
        &'a self,
        ctx: &'a RunCtx<'_>,
        llm_req: LlmRequest,
        (iteration, kind): (u32, RequestKind),
        meter: Option<&'a UsageMeter>,
    ) -> Result<PreparedCompletion<'a>, AgentError> {
        let req = ctx.req;
        let transport = &self.config.transport;
        if req.middleware.pii.is_some() {
            if req.stream.is_some() && matches!(kind, RequestKind::Turn { .. }) {
                // Redaction works on whole replies, so it cannot span stream chunks.
                run_debug!(node.id = %ctx.node_id, "pii middleware set, not streaming the turn");
            }
            // Preparation can probe the endpoint; no request has started, so a
            // cancel here has no `LlmRequestFailed` to pair.
            let policy = DestinationPolicy::from_middleware(Arc::clone(&req.middleware));
            let preparation = transport.prepare_protected(llm_req, &policy);
            return unless_cancelled(req.cancel.as_ref(), preparation)
                .await
                .unwrap_or_else(|| Err(ctx.cancelled(iteration)));
        }
        Ok(match (meter, kind) {
            (Some(meter), RequestKind::Turn { .. }) => transport.stream(llm_req, meter),
            _ => transport.complete(llm_req),
        })
    }

    /// Every exit but a reply pairs the started request with `LlmRequestFailed`
    /// and charges what the stream reported. A breach there shows through
    /// `over_limit`; the call keeps its transport or cancel error.
    async fn await_completion(
        &self,
        ctx: &RunCtx<'_>,
        iteration: u32,
        completion: impl Future<Output = Result<LlmResponse, LlmError>> + Send,
        meter: Option<&UsageMeter>,
    ) -> Result<LlmResponse, AgentError> {
        let outcome = unless_cancelled(ctx.req.cancel.as_ref(), completion).await;
        if let Some(Ok(response)) = outcome {
            return Ok(response);
        }
        if let Some((mut spent, latest)) = meter.map(UsageMeter::spent) {
            spent.extend(latest);
            if let Err(breach) = ctx.charger.charge_spent(&spent) {
                run_debug!(node.id = %ctx.node_id, error = %breach, "an unfinished stream's usage breached the budget");
            }
        }
        match outcome {
            Some(Err(err)) => Err(self.report_llm_error(ctx, err).await),
            _ => Err(self.report_llm_cancel(ctx, iteration).await),
        }
    }

    /// Pairs the started request with a failure, since its completion was dropped.
    async fn report_llm_cancel(&self, ctx: &RunCtx<'_>, iteration: u32) -> AgentError {
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestFailed {
                run_id: ctx.run_id.to_string(),
                node_id: ctx.node_id.to_string(),
                provider: ctx.req.provider.to_string(),
                model: ctx.req.model.to_string(),
                failure: LlmFailure::Other {
                    message: "cancelled".to_owned(),
                },
            },
            ctx.req.cancel.as_ref(),
        )
        .await;
        ctx.cancelled(iteration)
    }

    async fn report_llm_error(&self, ctx: &RunCtx<'_>, error: LlmError) -> AgentError {
        let req = ctx.req;
        let error = self.guard.protect_llm_error(&req.middleware, error);
        let failure = LlmFailure::from_llm_error(
            &error,
            &self.config.redactor,
            self.config.body_excerpt_max_bytes,
        );
        AgentPublications::record(
            &self.config.sink,
            Event::LlmRequestFailed {
                run_id: ctx.run_id.to_string(),
                node_id: ctx.node_id.to_string(),
                provider: req.provider.to_string(),
                model: req.model.to_string(),
                failure,
            },
            req.cancel.as_ref(),
        )
        .await;
        // The body becomes the node failure message, and providers can echo
        // request headers back in it.
        let error = match error {
            LlmError::ApiError {
                provider,
                status,
                body,
            } => LlmError::ApiError {
                provider,
                status,
                body: self.config.redactor.redact(&body).into_owned(),
            },
            other => other,
        };
        AgentError::from(error)
    }
}
