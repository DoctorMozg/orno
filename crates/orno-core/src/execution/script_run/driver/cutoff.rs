//! In-flight call cancellation, settlement draining, and cutoff teardown.

use std::time::Duration;

use tokio::task::{Id, JoinError};
use tokio::time::Instant;

use super::super::call::{self, CallEnv, CallOutput, custom_panic_failure};
use super::super::custom_timing::{CompletedCall, CustomCompletion};
use super::super::tape::{CallResult, CallUsage};
use super::super::{Divergence, End, ReplayTape, Running, TerminalOutcome, custom_tape_key};
use super::Driver;
use crate::events::{BudgetKind, NodeFailure};
use crate::script::{HostKind, SettlementNotice};

impl Driver<'_> {
    /// Abort whatever is still running, so every `node_started` gets its
    /// `node_finished`. A call that finished at the same moment keeps its
    /// own outcome.
    pub(in crate::execution::script_run) async fn cancel_in_flight(&mut self, end: &End) {
        if matches!(end, End::Breach(BudgetKind::WallClock)) {
            self.wall_clock_at.get_or_insert_with(Instant::now);
        }
        let reason = end.reason();
        let replay_unsettled = self.replay.as_ref().is_none_or(|tape| {
            !tape.has_after_script_queue()
                || (matches!(end, End::Script(..))
                    && tape.reached_after_script_queue()
                    && tape.next_queued_call().is_none())
        });
        self.settlements.gate.close();
        self.drain_settlements(end).await;
        if let Some(undispatched) = self.undispatched.take() {
            let (running, failure) = *undispatched;
            self.finish_unsettled(
                &running,
                TerminalOutcome {
                    failure: Some(&failure),
                    succeeded_before_refusal: false,
                },
                CallResult::Unsettled,
                CallUsage::default(),
            )
            .await;
        }
        // The interruption marker alone does not prove the recorded cutoff.
        let cutoff_proven = replay_unsettled
            && (matches!(end, End::ProtocolFailure(_) | End::Breach(_))
                || self
                    .replay
                    .as_ref()
                    .is_some_and(ReplayTape::has_after_script_queue));
        self.cancel_ordered(&reason, replay_unsettled, cutoff_proven)
            .await;
        self.cancel_legacy_cutoffs(&reason, replay_unsettled).await;
        self.agent_cutoff.send_replace(Some(reason.clone()));
        for task in self
            .running
            .values()
            .filter_map(|running| running.abort_on_cutoff.as_ref())
        {
            task.abort();
        }
        self.queued_cancels.shutdown().await;
        if !self.tasks.is_empty() || !self.pending_publications.is_empty() {
            self.diverge(Divergence::Synthesized);
        }
        while let Some(joined) = self.tasks.join_next_with_id().await {
            self.finish_task_at_cutoff(joined, end).await;
        }
        while let Some(joined) = self.pending_publications.join_next_with_id().await {
            self.finish_task_at_cutoff(joined, end).await;
        }
        if matches!(end, End::Interrupted(_))
            && self.replay.as_ref().is_none_or(|tape| !tape.is_offline())
        {
            self.finish_queued_at_cutoff(&reason).await;
        }
    }

    async fn cancel_legacy_cutoffs(&mut self, reason: &str, replay_unsettled: bool) {
        if self.legacy_cutoffs.is_empty() {
            return;
        }
        let failure = NodeFailure::Cancelled {
            reason: reason.to_string(),
        };
        let mut cutoffs = std::mem::take(&mut self.legacy_cutoffs);
        cutoffs.sort_by_key(|(order, _, _)| *order);
        for (_, running, line) in cutoffs {
            if replay_unsettled {
                let entry = &line.entry;
                self.env.replay(entry).await;
                self.finish_unsettled(
                    &running,
                    TerminalOutcome {
                        failure: entry.failure.as_ref(),
                        succeeded_before_refusal: line.terminal_succeeded,
                    },
                    entry.result.clone(),
                    entry.usage,
                )
                .await;
            } else {
                self.diverge(Divergence::Synthesized);
                self.finish_node(&running, Some(&failure), false).await;
            }
        }
    }

    async fn finish_queued_at_cutoff(&mut self, reason: &str) {
        while let Some((_, pending)) = self.pending.by_id.pop_first() {
            let Some(pending) = self.refresh_pending_call(pending) else {
                continue;
            };
            let Ok(start) = self.prepare_admitted_call(&pending.call, pending.admission, None)
            else {
                continue;
            };
            if start.identity_blocked {
                self.retain_refused_worktree(&pending.call, Some(&NodeFailure::PrivacyBlocked));
            }
            self.start_node(&start.running).await;
            let failure = if start.identity_blocked {
                NodeFailure::PrivacyBlocked
            } else {
                NodeFailure::Cancelled {
                    reason: reason.to_owned(),
                }
            };
            self.finish_unsettled(
                &start.running,
                TerminalOutcome {
                    failure: Some(&failure),
                    succeeded_before_refusal: false,
                },
                CallResult::Unsettled,
                CallUsage::default(),
            )
            .await;
        }
    }

    pub(super) fn custom_wall_clock(&mut self, kind: HostKind) -> Option<End> {
        if kind != HostKind::Custom {
            return None;
        }
        let observed_at = Instant::now();
        if observed_at < self.deadline_at {
            return None;
        }
        self.diverge(Divergence::StoppedLocally);
        self.wall_clock_at.get_or_insert(observed_at);
        Some(End::Breach(BudgetKind::WallClock))
    }

    async fn drain_settlements(&mut self, end: &End) {
        while let Ok(notice) = self.settlements.notices.try_recv() {
            self.account_settlement(&notice);
        }
        while let Some((&key, _)) = self.settlements.pending.first_key_value() {
            self.account_settlement(&SettlementNotice {
                key,
                disposition: None,
            });
        }
        self.start_abandoned_publication();
        while let Some(publication) = self.settlements.publishing.take() {
            let published = publication.await;
            self.finish_abandoned_publication(&published, Some(end));
            self.start_abandoned_publication();
        }
    }

    pub(super) async fn finish_task_at_cutoff(
        &mut self,
        mut joined: Result<(Id, CompletedCall), JoinError>,
        end: &End,
    ) {
        let id = match &joined {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let Some(mut running) = self.running.remove(&id) else {
            return;
        };
        let aborted;
        let failure = match joined {
            Ok((_, completed)) if completed.call.kind == HostKind::Custom => {
                Self::prepare_completed_custom(&self.env, &mut running, completed.custom).await;
                self.finish_custom_at_cutoff(&running, completed.output, end)
                    .await;
                return;
            },
            Ok((_, ref mut completed)) => {
                std::mem::take(&mut completed.publications).settle().await;
                self.retain_refused_worktree(&completed.call, completed.output.failure.as_ref());
                completed.output.failure.as_ref()
            },
            Err(error) if running.custom_timing.is_some() && error.is_panic() => {
                let output = self.env.custom_panic_output(custom_panic_failure());
                self.finish_custom_at_cutoff(&running, output, end).await;
                return;
            },
            Err(error) => {
                aborted = if let (Some(timing), Some(at)) =
                    (running.custom_timing, self.wall_clock_at)
                    && error.is_cancelled()
                {
                    let elapsed = at.saturating_duration_since(timing.started_at);
                    Self::record_custom_timeout(&self.env, &running, Some(elapsed)).await;
                    timing.failure()
                } else {
                    NodeFailure::Cancelled {
                        reason: end.reason(),
                    }
                };
                Some(&aborted)
            },
        };
        let usage = call::usage_of(running.call_budget.as_deref(), running.pii);
        let result = self.cutoff_call_result(end, &running.node_id, None);
        let outcome = TerminalOutcome {
            failure,
            succeeded_before_refusal: false,
        };
        self.finish_unsettled(&running, outcome, result, usage)
            .await;
    }

    pub(super) async fn finish_custom_at_cutoff(
        &mut self,
        running: &Running,
        output: CallOutput,
        end: &End,
    ) {
        let terminal_succeeded = output.failure.is_none();
        self.finish_node(running, output.failure.as_ref(), true)
            .await;
        if self.env.recorder.is_some() {
            let result = self.cutoff_call_result(end, &running.node_id, None);
            self.env.redactor.with_snapshot(|snapshot| {
                let output = self.env.recheck_custom_output(output, snapshot);
                self.record_immediate_settlement(
                    running,
                    &output,
                    Some(result),
                    terminal_succeeded,
                );
            });
        }
    }

    pub(super) async fn prepare_completed_custom(
        env: &CallEnv,
        running: &mut Running,
        completed: Option<CustomCompletion>,
    ) {
        let Some(completed) = completed else {
            return;
        };
        if let Some(input_hash) = completed.input_hash {
            running.request_hash = custom_tape_key(&running.request_hash, input_hash);
        }
        Self::record_custom_timeout(env, running, completed.timeout_elapsed).await;
    }

    async fn record_custom_timeout(env: &CallEnv, running: &Running, elapsed: Option<Duration>) {
        if let (Some(timing), Some(elapsed)) = (running.custom_timing, elapsed) {
            env.record_timeout(&running.node_id, timing.limit, elapsed)
                .await;
        }
    }
}
