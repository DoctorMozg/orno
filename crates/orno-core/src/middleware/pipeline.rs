//! Embedder middleware stages and the pipeline that runs them between the built-in phases.
//!
//! The agent loop runs the built-in phases of [`super::STAGE_ORDER`]. A request reaches
//! registered stages after `request_privacy`, and what they hand back passes the identity and
//! input privacy checks again before `context_budget` and dispatch. A reply reaches them after
//! the response privacy check, and `final_egress` checks what they hand back before release.

use std::sync::Arc;

use async_trait::async_trait;

use crate::agent::LlmCallKind;
use crate::error::AgentError;
use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage};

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
}

/// The changed history window between an equal prefix and suffix.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HistoryShift {
    start: usize,
    input_end: usize,
    staged_end: usize,
}

impl HistoryShift {
    pub(crate) fn between(before: &[OrnoChatMessage], after: &[OrnoChatMessage]) -> Self {
        let start = before.iter().zip(after).take_while(|(a, b)| a == b).count();
        let suffix = before[start..]
            .iter()
            .rev()
            .zip(after[start..].iter().rev())
            .take_while(|(a, b)| a == b)
            .count();
        Self {
            start,
            input_end: before.len() - suffix,
            staged_end: after.len() - suffix,
        }
    }

    pub(crate) fn is_simple(self) -> bool {
        self.start == self.input_end
            || self.start == self.staged_end
            || (self.input_end == self.start + 1 && self.staged_end == self.start + 1)
    }

    pub(crate) fn unmappable() -> AgentError {
        AgentError::HookAborted {
            hook: "middleware.request".into(),
            reason: "stage history edits prevent safe context fitting".into(),
        }
    }

    fn inverse(self) -> Self {
        Self {
            start: self.start,
            input_end: self.staged_end,
            staged_end: self.input_end,
        }
    }

    pub(crate) fn staged_index(self, index: usize) -> Option<usize> {
        if index < self.start {
            Some(index)
        } else {
            index
                .checked_sub(self.input_end)
                .map(|offset| self.staged_end + offset)
        }
    }

    pub(crate) fn staged_cut(self, cut: usize) -> Option<usize> {
        if cut <= self.start {
            Some(cut)
        } else {
            self.staged_index(cut)
        }
    }

    pub(crate) fn input_cut(self, cut: usize) -> Option<usize> {
        self.inverse().staged_cut(cut)
    }

    pub(crate) fn input_index(self, index: usize) -> Option<usize> {
        self.inverse().staged_index(index)
    }

    pub(crate) fn changed_input(self, input: &[OrnoChatMessage]) -> &[OrnoChatMessage] {
        &input[self.start..self.input_end]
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

#[cfg(test)]
mod tests {
    use super::HistoryShift;
    use crate::llm::OrnoChatMessage;

    #[test]
    fn history_shift_maps_indexes_and_cuts_across_an_insert() {
        let before = ["a", "b", "c"].map(OrnoChatMessage::user);
        let mut after = before.to_vec();
        after.insert(1, OrnoChatMessage::user("note"));

        let shift = HistoryShift::between(&before, &after);

        assert_eq!(
            [0, 1, 2].map(|i| shift.staged_index(i)),
            [Some(0), Some(2), Some(3)]
        );
        assert_eq!(
            [0, 1, 2, 3].map(|i| shift.input_index(i)),
            [Some(0), None, Some(1), Some(2)]
        );
        assert_eq!(
            [0, 1, 2, 3].map(|cut| shift.staged_cut(cut)),
            [Some(0), Some(1), Some(3), Some(4)]
        );
        assert_eq!(
            [0, 1, 2, 3, 4].map(|cut| shift.input_cut(cut)),
            [Some(0), Some(1), Some(1), Some(2), Some(3)]
        );
    }
}
