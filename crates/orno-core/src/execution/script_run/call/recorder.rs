//! Call-level event replay, budget charging, timeout reporting, and tape recording.

use std::sync::Arc;
use std::time::Duration;

use crate::agent::{AgentPublications, BudgetScope};
use crate::events::{Event, EventSink};

use super::super::tape::{CallEntry, CallResult, CallUsage, FinishedCall, TapeRecorder};
use super::super::{Running, TerminalOutcome};

/// Owns event emission, replay charging, and finished-call recording for one run.
pub(in crate::execution::script_run) struct CallRecorder {
    run_id: String,
    sink: Arc<dyn EventSink>,
    budget: Arc<BudgetScope>,
    recorder: Option<Arc<TapeRecorder>>,
}

impl CallRecorder {
    pub(super) fn new(
        run_id: String,
        sink: Arc<dyn EventSink>,
        budget: Arc<BudgetScope>,
        recorder: Option<Arc<TapeRecorder>>,
    ) -> Self {
        Self {
            run_id,
            sink,
            budget,
            recorder,
        }
    }

    pub(in crate::execution::script_run) fn is_recording(&self) -> bool {
        self.recorder.is_some()
    }

    pub(in crate::execution::script_run) fn allows_external_settlement(&self) -> bool {
        self.recorder.as_ref().is_none_or(|r| !r.has_inner())
    }

    /// Re-emit what a recorded call emitted and spend what it spent.
    pub(in crate::execution::script_run) async fn replay(&self, entry: &CallEntry) {
        for event in &entry.events {
            self.sink.record(event.clone()).await;
        }
        self.replay_charge(entry.usage);
    }

    pub(in crate::execution::script_run) fn replay_charge(&self, usage: CallUsage) {
        self.budget
            .record_split(usage.input_tokens, usage.output_tokens);
        self.budget
            .record_cache(usage.cache_read_tokens, usage.cache_write_tokens);
        self.budget.record_raw_tokens(
            usage
                .raw_total_tokens
                .unwrap_or_else(|| usage.implied_raw_total()),
        );
        // A breach shows through `over_limit` once the call settles.
        let _ = self.budget.charge_tokens(usage.total_tokens);
        if let Some(cost) = usage.cost_usd {
            let _ = self.budget.charge_cost(cost);
        }
    }

    pub(in crate::execution::script_run) fn record_result(
        &self,
        running: &Running,
        outcome: TerminalOutcome<'_>,
        result: CallResult,
        usage: CallUsage,
    ) {
        let Some(recorder) = &self.recorder else {
            return;
        };
        recorder.complete(FinishedCall {
            node_id: running.node_id.clone(),
            metadata: running.metadata.clone(),
            request_hash: running.request_hash.clone(),
            failure: outcome.failure.cloned(),
            result,
            usage,
            terminal_succeeded: outcome.succeeded_before_refusal,
        });
    }

    pub(in crate::execution::script_run) async fn record_timeout(
        &self,
        node_id: &str,
        limit: Duration,
        elapsed: Duration,
    ) {
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        AgentPublications::record(
            &self.sink,
            Event::NodeTimedOut {
                run_id: self.run_id.clone(),
                node_id: node_id.to_string(),
                limit_secs: limit.as_secs(),
                elapsed_ms,
            },
            AgentPublications::runner_cancel().as_ref(),
        )
        .await;
        tracing::event!(
            target: "orno_core::execution::script_run::call",
            tracing::Level::WARN,
            node.id = %node_id,
            limit_secs = limit.as_secs(),
            elapsed_ms,
            "call timed out"
        );
    }
}
