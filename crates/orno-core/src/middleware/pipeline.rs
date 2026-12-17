//! Embedder middleware stages and the pipeline that runs them between the built-in phases.
//!
//! The agent loop runs the built-in phases of [`super::STAGE_ORDER`]. A request reaches
//! registered stages after `request_privacy`, and what they hand back passes the identity and
//! input privacy checks again before `context_budget` and dispatch. A reply reaches them after
//! the response privacy check, and `final_egress` checks what they hand back before release.

use std::sync::Arc;

use async_trait::async_trait;

use crate::agent::LlmCallKind;
use crate::llm::{LlmRequest, LlmResponse};

/// A stage an embedder adds to every model call of a `LoopAgent`, summaries included.
#[async_trait]
pub trait MiddlewareStage: Send + Sync {
    /// Short label for logs and for `AgentError::HookAborted::hook`.
    fn name(&self) -> &str;

    /// Rewrites the provider copy of a model request; the loop's own history is untouched.
    async fn on_request(&self, _stage: StageRequest<'_>) -> StageOutcome {
        StageOutcome::Continue
    }

    /// Rewrites a model reply before final egress releases it.
    async fn on_response(&self, _stage: StageResponse<'_>) -> StageOutcome {
        StageOutcome::Continue
    }
}

/// The request a stage may rewrite, after the built-in input checks.
#[derive(Debug)]
pub struct StageRequest<'a> {
    /// Whether this is a conversation turn or the history summary.
    pub kind: LlmCallKind,
    /// The provider copy; the built-in checks run again on whatever the stage leaves here.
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

/// A stage's refusal, named after the stage.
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
