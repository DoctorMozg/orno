//! External settlement tracking, abandoned publications, and `NodeFinished` recording.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::time::Instant;

use super::super::tape::{CallResult, CallUsage};
use super::super::{End, Running, TerminalOutcome};
use super::Driver;
use crate::agent::{BudgetScope, CancelSignal};
use crate::events::{BudgetKind, Event, NodeFailure};
use crate::script::{
    ExternalSettlement, HostCall, HostKind, SettlementDisposition, SettlementGate, SettlementNotice,
};
use crate::tool::CutoffPublication;

pub(in crate::execution::script_run) struct PendingSettlement {
    pub(super) key: u64,
    pub(super) running: Running,
    pub(super) failure: Option<NodeFailure>,
    pub(super) usage: CallUsage,
    pub(super) worktree: Option<String>,
    pub(super) _cutoff_publication: Option<CutoffPublication>,
}

pub(super) struct PublishedAbandoned {
    key: u64,
    running: Running,
    failure: Option<NodeFailure>,
    usage: CallUsage,
}

pub(super) type SettlementPublication = Pin<Box<dyn Future<Output = PublishedAbandoned> + Send>>;

pub(in crate::execution::script_run) struct Settlements {
    pub(super) gate: Arc<SettlementGate>,
    pub(in crate::execution::script_run) notices:
        tokio::sync::mpsc::UnboundedReceiver<SettlementNotice>,
    pub(in crate::execution::script_run) pending: BTreeMap<u64, PendingSettlement>,
    abandoned: VecDeque<PendingSettlement>,
    pub(super) publishing: Option<SettlementPublication>,
    pub(super) budget_trigger_key: Option<u64>,
    pub(super) next_key: u64,
}

impl Settlements {
    pub(super) fn new(budget: Arc<BudgetScope>, deadline: Instant) -> Self {
        let (notices, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self {
            gate: SettlementGate::new(notices, budget, deadline),
            notices: receiver,
            pending: BTreeMap::new(),
            abandoned: VecDeque::new(),
            publishing: None,
            budget_trigger_key: None,
            next_key: 0,
        }
    }
}

impl Drop for Settlements {
    fn drop(&mut self) {
        self.gate.close();
    }
}

impl Driver<'_> {
    pub(in crate::execution::script_run) fn account_settlement(
        &mut self,
        notice: &SettlementNotice,
    ) {
        let Some(mut pending) = self.settlements.pending.remove(&notice.key) else {
            return;
        };
        if matches!(
            notice.disposition,
            Some(SettlementDisposition::PrivacyBlocked)
        ) {
            pending.failure = Some(NodeFailure::PrivacyBlocked);
        }
        if matches!(pending.failure, Some(NodeFailure::PrivacyBlocked))
            && let Some(worktree) = pending.worktree.take()
        {
            self.refused_worktrees.insert(worktree);
        }
        if notice.disposition.is_none() {
            self.settlements.abandoned.push_back(pending);
        } else if pending.failure.is_some() {
            self.failed.push(pending.running.node_id);
        }
    }

    pub(super) fn start_abandoned_publication(&mut self) {
        if self.settlements.publishing.is_none()
            && let Some(mut pending) = self.settlements.abandoned.pop_front()
        {
            let mut event = self.node_finished(&pending.running, pending.failure.as_ref());
            self.env.redactor.with_snapshot(|snapshot| {
                ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
            });
            // Carry the pre-await scrubbed fields forward so eviction of an OAuth
            // pattern while `sink.record` awaits cannot restore redacted text.
            if let Event::NodeFinished {
                metadata, failure, ..
            } = &event
            {
                pending.running.metadata.clone_from(metadata);
                pending.failure.clone_from(failure);
            }
            let sink = Arc::clone(&self.runner.sink);
            self.settlements.publishing = Some(Box::pin(async move {
                sink.record(event).await;
                let PendingSettlement {
                    key,
                    running,
                    failure,
                    usage,
                    ..
                } = pending;
                PublishedAbandoned {
                    key,
                    running,
                    failure,
                    usage,
                }
            }));
        }
    }

    pub(super) fn finish_abandoned_publication(
        &mut self,
        published: &PublishedAbandoned,
        end: Option<&End>,
    ) {
        if published.failure.is_some() {
            self.failed.push(published.running.node_id.clone());
        }
        let result = self.abandoned_call_result(published.key, &published.running.node_id, end);
        let (protected_running, protected_failure) =
            self.protect_terminal_record(&published.running, published.failure.as_ref());
        self.env.record_result(
            &protected_running,
            TerminalOutcome {
                failure: protected_failure.as_ref(),
                succeeded_before_refusal: false,
            },
            result,
            published.usage,
        );
    }

    pub(super) fn cutoff_call_result(
        &mut self,
        end: &End,
        node_id: &str,
        fallback_key: Option<u64>,
    ) -> CallResult {
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled) {
            return CallResult::Unsettled;
        }
        match end {
            End::Breach(kind) if *kind != BudgetKind::WallClock => {
                self.claim_budget_cause(*kind, node_id, fallback_key)
            },
            _ => CallResult::Unsettled,
        }
    }

    fn abandoned_call_result(&mut self, key: u64, node_id: &str, end: Option<&End>) -> CallResult {
        if let Some(end) = end {
            return self.cutoff_call_result(end, node_id, Some(key));
        }
        if self.cancel.as_ref().is_some_and(CancelSignal::is_cancelled)
            || Instant::now() >= self.deadline_at
        {
            return CallResult::Unsettled;
        }
        match self.budget.over_limit() {
            Some(kind @ (BudgetKind::Tokens | BudgetKind::Cost)) => {
                self.claim_budget_cause(kind, node_id, Some(key))
            },
            _ => CallResult::Unsettled,
        }
    }

    pub(super) fn claim_budget_cause(
        &mut self,
        budget_kind: BudgetKind,
        node_id: &str,
        fallback_key: Option<u64>,
    ) -> CallResult {
        if budget_kind == BudgetKind::WallClock
            || self.recorded_budget_cause
            || self.replays_during_script_interruption()
        {
            return CallResult::Unsettled;
        }
        let is_cause = match (budget_kind, self.budget.first_breach_node()) {
            (BudgetKind::Tokens | BudgetKind::Cost, Some(offender)) => offender == node_id,
            _ => fallback_key.is_none_or(|key| {
                self.settlements
                    .budget_trigger_key
                    .is_none_or(|trigger| trigger == key)
            }),
        };
        if is_cause {
            self.recorded_budget_cause = true;
            CallResult::BudgetExceeded { budget_kind }
        } else {
            CallResult::Unsettled
        }
    }

    fn protect_terminal_record(
        &self,
        running: &Running,
        failure: Option<&NodeFailure>,
    ) -> (Running, Option<NodeFailure>) {
        let mut event = self.node_finished(running, failure);
        self.env.redactor.with_snapshot(|snapshot| {
            ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
        });
        let Event::NodeFinished {
            metadata, failure, ..
        } = event
        else {
            unreachable!("node_finished always produces Event::NodeFinished");
        };
        let mut protected = running.clone();
        protected.metadata = metadata;
        (protected, failure)
    }

    pub(super) fn retain_refused_worktree(
        &mut self,
        call: &HostCall,
        failure: Option<&NodeFailure>,
    ) {
        if call.kind == HostKind::Worktree
            && matches!(failure, Some(NodeFailure::PrivacyBlocked))
            && let Some(name) = call.payload["name"].as_str()
        {
            self.refused_worktrees.insert(name.to_string());
        }
    }

    pub(in crate::execution::script_run) async fn finish_node(
        &mut self,
        running: &Running,
        failure: Option<&NodeFailure>,
        protect_terminal_fields: bool,
    ) {
        let mut event = self.node_finished(running, failure);
        if protect_terminal_fields {
            self.env.redactor.with_snapshot(|snapshot| {
                ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
            });
        }
        self.runner.sink.record(event).await;
        if failure.is_some() {
            self.failed.push(running.node_id.clone());
        }
    }

    pub(super) fn node_finished(&self, running: &Running, failure: Option<&NodeFailure>) -> Event {
        Event::NodeFinished {
            run_id: self.run_id.clone(),
            node_id: running.node_id.clone(),
            node_kind: running.node_kind.clone(),
            metadata: running.metadata.clone(),
            ok: failure.is_none(),
            failure: failure.cloned(),
        }
    }

    pub(in crate::execution::script_run) async fn finish_unsettled(
        &mut self,
        running: &Running,
        outcome: TerminalOutcome<'_>,
        result: CallResult,
        usage: CallUsage,
    ) {
        self.finish_node(running, outcome.event_failure(), true)
            .await;
        let (protected_running, protected_failure) =
            self.protect_terminal_record(running, outcome.failure);
        self.env.record_result(
            &protected_running,
            TerminalOutcome {
                failure: protected_failure.as_ref(),
                succeeded_before_refusal: outcome.succeeded_before_refusal,
            },
            result,
            usage,
        );
    }
}
