//! Call task completion, immediate settlement, and external settlement handoff.

use std::sync::Arc;

use serde_json::Value;
use tokio::task::{Id, JoinError};

use super::super::call::{CallOutput, custom_panic_failure};
use super::super::custom_timing::CompletedCall;
use super::super::tape::{CallResult, CallUsage};
use super::super::{End, ReplayTape, Running, TerminalOutcome, attach_node_id};
use super::Driver;
use super::settlements::PendingSettlement;
use crate::events::NodeFailure;
use crate::events::redactor::RedactionSnapshot;
use crate::middleware::privacy::Boundary;
use crate::script::{ExternalReply, ExternalSettlement, HostCall, HostKind, SettlementMeta};

impl Driver<'_> {
    /// Publish a finished call and answer the script if the run is within budget.
    pub(in crate::execution::script_run) async fn complete(
        &mut self,
        joined: Result<(Id, CompletedCall), JoinError>,
    ) -> Option<End> {
        let (id, mut completed) = match joined {
            Ok(done) => done,
            Err(error) => {
                if error.is_panic()
                    && self
                        .running
                        .get(&error.id())
                        .is_some_and(|running| running.custom_timing.is_some())
                {
                    let running = self.running.remove(&error.id()).expect("known custom call");
                    let failure = custom_panic_failure();
                    let message = failure.message();
                    let end = End::Internal(message);
                    let output = self.env.custom_panic_output(failure);
                    self.finish_custom_at_cutoff(&running, output, &end).await;
                    return Some(end);
                }
                if let Some(running) = self.running.remove(&error.id()) {
                    let failure = NodeFailure::ExecutorError {
                        error: format!("the call task failed: {error}"),
                    };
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
                return Some(End::Internal(format!("a call task failed: {error}")));
            },
        };
        if let Some(end) = self.custom_wall_clock(completed.call.kind) {
            self.finish_task_at_cutoff(Ok((id, completed)), &end).await;
            return Some(end);
        }
        let mut running = self.running.remove(&id)?;
        if !completed.publications.is_empty() {
            // Cancellation frees the executor slot while the terminal writes keep their order.
            let publications = std::mem::take(&mut completed.publications);
            let publisher = self.pending_publications.spawn(async move {
                publications.settle().await;
                completed
            });
            self.running.insert(publisher.id(), running);
            return self.budget.over_limit().map(End::Breach);
        }
        Self::prepare_completed_custom(&self.env, &mut running, completed.custom).await;
        self.settle(&running, completed.call, completed.output, false)
            .await
    }

    pub(in crate::execution::script_run) async fn settle(
        &mut self,
        running: &Running,
        call: HostCall,
        output: CallOutput,
        recorded_terminal_success: bool,
    ) -> Option<End> {
        let Some(mut output) = self.offer_settlement(running, &call, output) else {
            return self.budget.over_limit().map(End::Breach);
        };
        let _cutoff_publication = output.cutoff_publication.take();
        self.retain_refused_worktree(&call, output.failure.as_ref());
        let cutoff = self.custom_wall_clock(call.kind);
        let recheck = self.rechecks_custom_output(&call);
        let terminal_failure = TerminalOutcome {
            failure: output.failure.as_ref(),
            succeeded_before_refusal: recorded_terminal_success,
        }
        .event_failure();
        let terminal_succeeded = terminal_failure.is_none();
        self.finish_node(running, terminal_failure, recheck).await;
        let env = Arc::clone(&self.env);
        let publish = |snapshot: Option<&RedactionSnapshot<'_>>| {
            let output = match snapshot {
                Some(snapshot) => env.recheck_custom_output(output, snapshot),
                None => output,
            };
            let (end, withheld) = self.immediate_settlement_limit(&running.node_id, &call, cutoff);
            if self.env.recorder.is_some() {
                self.record_immediate_settlement(running, &output, withheld, terminal_succeeded);
            }
            if end.is_none() {
                if terminal_succeeded && output.failure.is_some() {
                    self.failed.push(running.node_id.clone());
                }
                match output.js {
                    Ok(value) => env.observer.deliver_reply(call, &value),
                    Err(mut detail) => {
                        let node_id = &running.node_id;
                        if snapshot.is_none_or(|snapshot| {
                            snapshot.protect_json(
                                &mut Value::String(node_id.clone()),
                                Boundary::Identity,
                            )
                        }) {
                            attach_node_id(&mut detail, node_id);
                        }
                        call.reject(&detail);
                    },
                }
            }
            end
        };
        // Tape and reply commit together, under the same current matcher.
        if recheck {
            env.redactor
                .with_snapshot(|snapshot| publish(Some(snapshot)))
        } else {
            publish(None)
        }
    }

    fn rechecks_custom_output(&self, call: &HostCall) -> bool {
        call.kind == HostKind::Custom && !self.replay.as_ref().is_some_and(ReplayTape::is_offline)
    }

    fn immediate_settlement_limit(
        &mut self,
        node_id: &str,
        call: &HostCall,
        cutoff: Option<End>,
    ) -> (Option<End>, Option<CallResult>) {
        if let Some(end) = cutoff.or_else(|| self.custom_wall_clock(call.kind)) {
            return (Some(end), Some(CallResult::Unsettled));
        }
        // Call-block replay can charge later completions first. The interruption
        // marker commits the recorded replies and the run's terminal outcome.
        if !self.replays_during_script_interruption()
            && let Some(budget_kind) = self.budget.over_limit()
        {
            let result = self.claim_budget_cause(budget_kind, node_id, None);
            return (Some(End::Breach(budget_kind)), Some(result));
        }
        (None, None)
    }

    pub(super) fn record_immediate_settlement(
        &self,
        running: &Running,
        output: &CallOutput,
        withheld: Option<CallResult>,
        terminal_succeeded: bool,
    ) {
        let outcome = TerminalOutcome {
            failure: output.failure.as_ref(),
            succeeded_before_refusal: terminal_succeeded
                && matches!(output.failure, Some(NodeFailure::PrivacyBlocked)),
        };
        let result = withheld.unwrap_or_else(|| match &output.js {
            Ok(value) => CallResult::Resolved(value.clone()),
            Err(detail) => CallResult::Rejected(detail.clone()),
        });
        self.env
            .record_result(running, outcome, result, output.usage);
    }

    fn offer_settlement(
        &mut self,
        running: &Running,
        call: &HostCall,
        output: CallOutput,
    ) -> Option<CallOutput> {
        let Some((id, candidates)) = call.settlement().filter(|_| {
            !self.is_offline_replay() && self.env.recorder.as_ref().is_none_or(|r| !r.has_inner())
        }) else {
            return Some(output);
        };
        let worktree = (call.kind == HostKind::Worktree)
            .then(|| call.payload["name"].as_str().map(str::to_owned))
            .flatten();
        let event = self.node_finished(running, output.failure.as_ref());
        let reply = ExternalReply {
            id,
            ok: output.js.is_ok(),
            value: match output.js {
                Ok(value) => value,
                Err(mut detail) => {
                    attach_node_id(&mut detail, &running.node_id);
                    detail
                },
            },
        };
        let key = self.settlements.next_key;
        self.settlements.next_key += 1;
        if self.budget.over_limit().is_some() {
            self.settlements.budget_trigger_key.get_or_insert(key);
        }
        let usage = output.usage;
        self.settlements.pending.insert(
            key,
            PendingSettlement {
                key,
                running: running.clone(),
                failure: output.failure,
                usage,
                worktree,
                _cutoff_publication: output.cutoff_publication,
            },
        );
        let candidate = ExternalSettlement::new(
            reply,
            event,
            SettlementMeta {
                request_hash: running.request_hash.clone(),
                usage,
            },
            self.settlements.gate.clone(),
            key,
        );
        // A closed publisher drops the candidate into the no-reply path.
        drop(candidates.send(candidate));
        None
    }
}
