//! Ordered schedule playback, call-block replay, and replay cutoff teardown.

use std::collections::VecDeque;

use super::super::super::call::CallOutput;
use super::super::super::tape::{
    CallEntry, CallLine, CallResult, Decision, Publication, PublicationAction,
};
use super::super::super::{Divergence, End, Running, TerminalOutcome};
use super::super::Driver;
use super::super::dispatch::CallStart;
use crate::events::{Event, NodeFailure};
use crate::script::{HostCall, HostKind};

pub(super) struct OrderedCall {
    call: HostCall,
    running: Running,
    events: VecDeque<Event>,
    pub(super) line: Box<CallLine>,
}

struct CancelOrderedState {
    failure: NodeFailure,
    replay_unsettled: bool,
    reachable: bool,
}

impl Driver<'_> {
    pub(in crate::execution::script_run::driver) async fn replay_ready(&mut self) -> Option<End> {
        loop {
            let (node_id, action) = {
                let replay = self.replay.as_ref()?;
                let next = replay.publications.front()?;
                // Leave the terminal cutoff pending until both the FIFO and VM finish are proved.
                if replay.ordered_cutoff_pending()
                    || (matches!(next.action(), PublicationAction::Start)
                        && self.admissions.is_empty())
                {
                    return None;
                }
                (next.node_id().to_owned(), next.action())
            };
            let end = match action {
                PublicationAction::Start => self.replay_ordered_start(node_id).await,
                PublicationAction::Event => self.replay_ordered_event(&node_id).await,
                PublicationAction::Finish => self.replay_ordered_finish(&node_id).await,
            };
            if end.is_some() {
                return end;
            }
        }
    }

    async fn replay_ordered_start(&mut self, node_id: String) -> Option<End> {
        let pending = self.admissions.pop_front()?;
        let call = pending.call;
        let start = match self.prepare_call(&call, pending.admission, &node_id) {
            Ok(start) => start,
            Err(miss) => return Some(End::ReplayMiss(miss)),
        };
        self.publish_before_next().await;
        let Decision::Replay(mut line) = start.decision else {
            return Some(End::Internal("ordered replay has no recorded call".into()));
        };
        self.start_node(&start.running).await;
        self.replay
            .as_mut()
            .expect("active replay")
            .ordered_calls
            .insert(
                node_id,
                OrderedCall {
                    call,
                    running: start.running,
                    events: std::mem::take(&mut line.entry.events).into(),
                    line,
                },
            );
        None
    }

    async fn replay_ordered_event(&mut self, node_id: &str) -> Option<End> {
        self.publish_before_next().await;
        let Some(event) = self
            .replay
            .as_mut()
            .and_then(|replay| replay.ordered_calls.get_mut(node_id))
            .and_then(|call| call.events.pop_front())
        else {
            return Some(
                self.replay
                    .as_ref()
                    .expect("active replay")
                    .ordered_schedule_fault("ordered replay has no recorded event"),
            );
        };
        self.runner.sink.record(event).await;
        None
    }

    async fn replay_ordered_finish(&mut self, node_id: &str) -> Option<End> {
        self.publish_before_next().await;
        let Some(call) = self
            .replay
            .as_mut()
            .and_then(|replay| replay.ordered_calls.remove(node_id))
        else {
            return Some(
                self.replay
                    .as_ref()
                    .expect("active replay")
                    .ordered_schedule_fault("ordered replay has no pending call"),
            );
        };
        self.replay_finish(call).await
    }

    /// Advance past the next publication, publishing the run events recorded before it.
    async fn publish_before_next(&mut self) {
        let Some(replay) = self.replay.as_mut() else {
            return;
        };
        let Some(publication) = replay.publications.pop_front() else {
            return;
        };
        let (_, _, before) = publication.into_parts();
        if !replay.publishes_run_events {
            if !before.is_empty() {
                replay.diverge(Divergence::Synthesized);
            }
            return;
        }
        for event in before {
            self.runner.sink.record(event).await;
        }
    }

    pub(in crate::execution::script_run::driver) async fn replay_call_block(
        &mut self,
        call: HostCall,
        start: &CallStart,
        line: &CallLine,
    ) -> Option<End> {
        let entry = &line.entry;
        if matches!(entry.result, CallResult::Unsettled)
            && self.replay.as_mut().is_some_and(|replay| {
                replay.defer_legacy_cutoff(start.legacy_line_order, &start.running, line)
            })
        {
            return None;
        }
        if matches!(
            entry.result,
            CallResult::Unsettled
                | CallResult::BudgetExceeded { .. }
                | CallResult::ProtocolFailure { .. }
        ) {
            self.env.recorder.replay(entry).await;
            self.finish_unsettled(
                &start.running,
                TerminalOutcome {
                    failure: entry.failure.as_ref(),
                    succeeded_before_refusal: line.terminal_succeeded,
                },
                entry.result.clone(),
                entry.usage,
            )
            .await;
            return self
                .replay
                .as_ref()
                .and_then(|replay| replay.unsettled_replay_end(&entry.result));
        }
        let prepared = if call.kind == HostKind::Custom
            && !start.identity_blocked
            && self
                .replay
                .as_ref()
                .is_some_and(|replay| !replay.is_offline())
        {
            self.env.guard.resume_custom(&call, entry, &start.policy)
        } else {
            CallOutput::from_entry(entry).map(|output| (output, true))
        };
        let Some((output, replay_events)) = prepared else {
            return Some(End::Internal(
                "call-block replay has no recorded reply".into(),
            ));
        };
        if replay_events {
            self.env.recorder.replay(entry).await;
        } else {
            self.env.recorder.replay_charge(output.usage);
        }
        self.settle(&start.running, call, output, line.terminal_succeeded)
            .await
    }

    async fn replay_finish(&mut self, call: OrderedCall) -> Option<End> {
        if let Some(output) = CallOutput::from_entry(&call.line.entry) {
            self.env.recorder.replay_charge(output.usage);
            return self
                .settle(
                    &call.running,
                    call.call,
                    output,
                    call.line.terminal_succeeded,
                )
                .await;
        }
        let end = self
            .replay
            .as_ref()
            .and_then(|replay| replay.unsettled_replay_end(&call.line.entry.result));
        self.replay_unsettled(call).await;
        end
    }

    async fn replay_unsettled(&mut self, call: OrderedCall) {
        let CallEntry {
            result,
            failure,
            usage,
            ..
        } = call.line.entry;
        self.env.recorder.replay_charge(usage);
        let outcome = TerminalOutcome {
            failure: failure.as_ref(),
            succeeded_before_refusal: call.line.terminal_succeeded,
        };
        self.finish_unsettled(&call.running, outcome, result, usage)
            .await;
    }

    /// Publish the recorded teardown of the remaining schedule and legacy cutoffs.
    pub(in crate::execution::script_run::driver) async fn cancel_replay(
        &mut self,
        reason: &str,
        end: &End,
    ) {
        let Some((replay_unsettled, cutoff_proven)) = self.replay.as_ref().map(|replay| {
            let replay_unsettled = replay.replays_unsettled_at_cutoff(end);
            // The interruption marker alone does not prove the recorded cutoff.
            (
                replay_unsettled,
                replay.cutoff_proven(end, replay_unsettled),
            )
        }) else {
            return;
        };
        self.cancel_ordered(reason, replay_unsettled, cutoff_proven)
            .await;
        self.cancel_legacy_cutoffs(reason, replay_unsettled).await;
    }

    async fn cancel_ordered(&mut self, reason: &str, replay_unsettled: bool, cutoff_proven: bool) {
        let mut state = CancelOrderedState {
            failure: NodeFailure::Cancelled {
                reason: reason.to_string(),
            },
            replay_unsettled,
            reachable: cutoff_proven,
        };
        while let Some(publication) = self
            .replay
            .as_mut()
            .and_then(|replay| replay.publications.pop_front())
        {
            self.cancel_ordered_step(publication, &mut state).await;
        }
        let remaining = self
            .replay
            .as_mut()
            .map(|replay| std::mem::take(&mut replay.ordered_calls))
            .unwrap_or_default();
        for (_, call) in remaining {
            self.diverge(Divergence::Synthesized);
            self.finish_node(&call.running, Some(&state.failure), false)
                .await;
        }
    }

    async fn cancel_ordered_step(
        &mut self,
        publication: Publication,
        state: &mut CancelOrderedState,
    ) {
        let (node_id, action, before) = publication.into_parts();
        let (recorded, publishes_run_events, event, finished_call) = {
            let replay = self.replay.as_mut().expect("active replay");
            let recorded_unsettled = |call: &OrderedCall| {
                state.replay_unsettled && matches!(call.line.entry.result, CallResult::Unsettled)
            };
            let recorded = match action {
                PublicationAction::Event => replay
                    .ordered_calls
                    .get(&node_id)
                    .is_some_and(|call| recorded_unsettled(call) && !call.events.is_empty()),
                PublicationAction::Finish => replay
                    .ordered_calls
                    .get(&node_id)
                    .is_some_and(recorded_unsettled),
                PublicationAction::Start => false,
            };
            state.reachable &= recorded;
            let publishes_run_events = replay.publishes_run_events;
            if !before.is_empty() && (!state.reachable || !publishes_run_events) {
                replay.diverge(Divergence::Synthesized);
            }
            if !recorded {
                replay.diverge(Divergence::Synthesized);
            }
            let event = match action {
                PublicationAction::Event if recorded => replay
                    .ordered_calls
                    .get_mut(&node_id)
                    .and_then(|call| call.events.pop_front()),
                _ => None,
            };
            let finished_call = match action {
                PublicationAction::Finish => replay.ordered_calls.remove(&node_id),
                _ => None,
            };
            (recorded, publishes_run_events, event, finished_call)
        };
        if state.reachable && publishes_run_events {
            for run_event in before {
                self.runner.sink.record(run_event).await;
            }
        }
        if let Some(event) = event {
            self.runner.sink.record(event).await;
        }
        if let Some(call) = finished_call {
            if recorded {
                self.replay_unsettled(call).await;
            } else {
                self.finish_node(&call.running, Some(&state.failure), false)
                    .await;
            }
        }
    }

    async fn cancel_legacy_cutoffs(&mut self, reason: &str, replay_unsettled: bool) {
        let Some(mut cutoffs) = self
            .replay
            .as_mut()
            .map(|replay| std::mem::take(&mut replay.legacy_cutoffs))
            .filter(|cutoffs| !cutoffs.is_empty())
        else {
            return;
        };
        let failure = NodeFailure::Cancelled {
            reason: reason.to_string(),
        };
        cutoffs.sort_by_key(|(order, _, _)| *order);
        for (_, running, line) in cutoffs {
            if replay_unsettled {
                let entry = &line.entry;
                self.env.recorder.replay(entry).await;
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
}
