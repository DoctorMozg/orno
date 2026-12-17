//! Embedder middleware stages and the pipeline that runs them between the built-in phases.
//!
//! The agent loop runs the built-in phases of [`super::STAGE_ORDER`]. A request reaches
//! registered stages after `request_privacy`. Permitted edits pass input privacy before
//! `context_budget` and dispatch. Reply text edits pass `final_egress` before release.

use std::sync::Arc;

use async_trait::async_trait;

use crate::agent::LlmCallKind;
use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage};

/// A stage an embedder adds to every model call of a `LoopAgent`, summaries included.
#[async_trait]
pub trait MiddlewareStage: Send + Sync {
    /// Short label for logs and for `AgentError::HookAborted::hook`.
    fn name(&self) -> &str;

    /// Edits prompts, appends plain user text, or tightens limits within the [stage boundary](StageRequest).
    /// History edits fail with `HookAborted` (`middleware.request`) before dispatch.
    async fn on_request(&self, _stage: StageRequest<'_>) -> StageOutcome {
        StageOutcome::Continue
    }

    /// Edits reply text before final egress. Other edits fail with `HookAborted`
    /// (`middleware.response`) before tool dispatch.
    async fn on_response(&self, _stage: StageResponse<'_>) -> StageOutcome {
        StageOutcome::Continue
    }
}

/// The protected provider request. Stages can change system text, unseeded turn prompts,
/// append plain user text, and tighten limits. Summaries allow only tighter limits.
#[derive(Debug)]
pub struct StageRequest<'a> {
    /// Whether this is a conversation turn or the history summary.
    pub kind: LlmCallKind,
    /// The provider copy. After the chain, the loop restores other fields and checks text edits.
    pub request: &'a mut LlmRequest,
}

/// The reply a stage may rewrite, before final egress.
#[derive(Debug)]
pub struct StageResponse<'a> {
    /// Whether this is a conversation turn or the history summary.
    pub kind: LlmCallKind,
    /// The reply, after the built-in response privacy check.
    pub response: &'a mut LlmResponse,
}

/// What a stage decided.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StageOutcome {
    /// Hand the call to the next stage.
    Continue,
    /// End the agent call with `AgentError::HookAborted`; nothing later runs or is sent.
    Abort {
        /// Carried into the error; keep personal data out of it.
        reason: String,
    },
}

/// A refusal with the hook name carried into the error.
#[derive(Debug)]
pub(crate) struct StageAbort {
    pub(crate) stage: String,
    pub(crate) reason: String,
}

/// Registered stages, run in registration order.
#[derive(Default)]
pub(crate) struct MiddlewarePipeline {
    stages: Vec<Arc<dyn MiddlewareStage>>,
}

impl MiddlewarePipeline {
    pub(crate) fn push(&mut self, stage: Arc<dyn MiddlewareStage>) {
        self.stages.push(stage);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.stages.is_empty()
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.stages.iter().map(|stage| stage.name())
    }

    /// Runs every stage on `request`.
    pub(crate) async fn on_request(
        &self,
        kind: LlmCallKind,
        request: &mut LlmRequest,
    ) -> Result<(), StageAbort> {
        for stage in &self.stages {
            let outcome = stage
                .on_request(StageRequest {
                    kind,
                    request: &mut *request,
                })
                .await;
            settle(stage.as_ref(), outcome)?;
        }
        Ok(())
    }

    /// Runs every stage on `response`.
    pub(crate) async fn on_response(
        &self,
        kind: LlmCallKind,
        response: &mut LlmResponse,
    ) -> Result<(), StageAbort> {
        for stage in &self.stages {
            let outcome = stage
                .on_response(StageResponse {
                    kind,
                    response: &mut *response,
                })
                .await;
            settle(stage.as_ref(), outcome)?;
        }
        Ok(())
    }

    /// Settles the entire request chain against the protected request it received.
    pub(crate) fn check_request(
        &self,
        kind: LlmCallKind,
        seeded: bool,
        before: &LlmRequest,
        request: &mut LlmRequest,
    ) -> Result<(), StageAbort> {
        self.restore_fields(before, request);
        self.restore_limits(before, request);
        if kind == LlmCallKind::Summary {
            self.restore("system", &mut request.system, &before.system);
            self.restore("prompt", &mut request.prompt, &before.prompt);
            self.restore("messages", &mut request.messages, &before.messages);
            return Ok(());
        }
        if seeded {
            self.restore("prompt", &mut request.prompt, &before.prompt);
        }

        if Arc::ptr_eq(&before.messages, &request.messages) {
            return Ok(());
        }
        if let Some((prefix, appended)) = request.messages.split_at_checked(before.messages.len())
            && prefix == before.messages.as_slice()
            && appended.iter().all(|message| {
                matches!(message, OrnoChatMessage::User { images, .. } if images.is_empty())
            })
        {
            return Ok(());
        }
        Err(StageAbort {
            stage: "middleware.request".into(),
            reason: "stages must preserve history and may append only user text".into(),
        })
    }

    fn restore_fields(&self, before: &LlmRequest, req: &mut LlmRequest) {
        self.restore("provider", &mut req.provider, &before.provider);
        self.restore("model", &mut req.model, &before.model);
        self.restore("endpoint", &mut req.endpoint, &before.endpoint);
        if !Arc::ptr_eq(&req.tools, &before.tools) {
            self.restore("tools", &mut req.tools, &before.tools);
        }
        self.restore("effort", &mut req.effort, &before.effort);
        if req.temperature.map(f32::to_bits) != before.temperature.map(f32::to_bits) {
            self.log_reset("temperature");
            req.temperature = before.temperature;
        }
        self.restore("prompt_cache", &mut req.prompt_cache, &before.prompt_cache);
        self.restore(
            "cache_telemetry",
            &mut req.cache_telemetry,
            &before.cache_telemetry,
        );
    }

    fn restore_limits(&self, before: &LlmRequest, req: &mut LlmRequest) {
        if req
            .max_tokens
            .is_none_or(|cap| cap == 0 || before.max_tokens.is_some_and(|old| cap > old))
        {
            self.restore("max_tokens", &mut req.max_tokens, &before.max_tokens);
        }
        if before
            .deadline
            .is_some_and(|old| req.deadline.is_none_or(|new| new > old))
        {
            self.restore("deadline", &mut req.deadline, &before.deadline);
        }
        let limits = before.retry;
        let retry = &mut req.retry;
        if retry.max_attempts == 0 || retry.max_attempts > limits.max_attempts {
            self.restore(
                "retry.max_attempts",
                &mut retry.max_attempts,
                &limits.max_attempts,
            );
        }
        if retry.base_delay_ms < limits.base_delay_ms {
            self.restore(
                "retry.base_delay_ms",
                &mut retry.base_delay_ms,
                &limits.base_delay_ms,
            );
        }
        if retry.max_delay_ms < limits.max_delay_ms {
            self.restore(
                "retry.max_delay_ms",
                &mut retry.max_delay_ms,
                &limits.max_delay_ms,
            );
        }
        retry.max_delay_ms = retry.max_delay_ms.max(retry.base_delay_ms);
    }

    fn restore<T: PartialEq + Clone>(&self, field: &str, current: &mut T, before: &T) {
        if *current != *before {
            self.log_reset(field);
            current.clone_from(before);
        }
    }

    fn log_reset(&self, field: &str) {
        tracing::warn!(
            middleware.stages = ?self.names().collect::<Vec<_>>(),
            request.field = field,
            "restored loop-owned middleware request field",
        );
    }
}

pub(crate) fn check_response(before: &LlmResponse, after: &LlmResponse) -> Result<(), StageAbort> {
    let LlmResponse {
        content: _,
        finish_reason,
        usage,
        reported_usage,
        tool_calls,
        reasoning,
        raw_blocks,
    } = before;
    if *finish_reason == after.finish_reason
        && *usage == after.usage
        && *reported_usage == after.reported_usage
        && *tool_calls == after.tool_calls
        && *reasoning == after.reasoning
        && *raw_blocks == after.raw_blocks
    {
        return Ok(());
    }
    Err(StageAbort {
        stage: "middleware.response".into(),
        reason: "stages may change only reply text".into(),
    })
}

fn settle(stage: &dyn MiddlewareStage, outcome: StageOutcome) -> Result<(), StageAbort> {
    match outcome {
        StageOutcome::Continue => Ok(()),
        StageOutcome::Abort { reason } => Err(StageAbort {
            stage: stage.name().to_owned(),
            reason,
        }),
    }
}

#[cfg(test)]
pub(crate) mod counters {
    use std::cell::Cell;

    /// Work the privacy middleware did on this thread since the last `reset`.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub(crate) struct Counts {
        pub(crate) regex_compiles: u64,
        pub(crate) validator_compiles: u64,
        pub(crate) message_clones: u64,
        pub(crate) tool_clones: u64,
    }

    thread_local! {
        static COUNTS: Cell<Counts> = Cell::new(Counts::default());
    }

    pub(crate) fn reset() {
        COUNTS.set(Counts::default());
    }

    pub(crate) fn snapshot() -> Counts {
        COUNTS.get()
    }

    pub(crate) fn record(update: impl FnOnce(&mut Counts)) {
        let mut counts = COUNTS.get();
        update(&mut counts);
        COUNTS.set(counts);
    }
}
