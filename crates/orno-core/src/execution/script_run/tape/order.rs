//! Global publication order for strict replay.

use std::collections::VecDeque;

use crate::events::{Event, NodeFailure};
use crate::script::HostCall;
#[cfg(all(test, unix))]
use crate::util::tape::{REPLAY_LOAD_PROBE, ReplayLoadCheckpoint};

use super::super::{CallOutput, Divergence, Driver, End, Running, TerminalOutcome};
use super::{CallEntry, CallLine, CallResult, Decision};

#[derive(Debug, Clone, Copy)]
enum Action {
    Start,
    Event,
    Finish,
}

#[derive(Debug, Clone)]
pub(crate) struct Publication {
    node_id: String,
    action: Action,
    /// Recorded run events that were published just before this one.
    before: Vec<Event>,
}

impl Publication {
    /// Identify the recorded call without advancing the publication order.
    pub(in crate::execution::script_run) fn start_node_id(&self) -> Option<&str> {
        matches!(self.action, Action::Start).then_some(self.node_id.as_str())
    }

    pub(super) fn is_start(&self) -> bool {
        matches!(self.action, Action::Start)
    }

    pub(super) fn finish_node_id(&self) -> Option<&str> {
        matches!(self.action, Action::Finish).then_some(self.node_id.as_str())
    }

    pub(super) fn run_event_count(&self) -> usize {
        self.before.len()
    }

    pub(super) fn precede(&mut self, event: Event) {
        self.before.push(event);
    }

    pub(super) fn collect(
        schedule: &mut Vec<(u64, Self)>,
        node_id: &str,
        events: usize,
        positions: Vec<u64>,
    ) -> bool {
        if positions.len() != events + 2 || positions.windows(2).any(|pair| pair[0] >= pair[1]) {
            return false;
        }
        let actions = std::iter::once(Action::Start)
            .chain(std::iter::repeat_n(Action::Event, events))
            .chain(std::iter::once(Action::Finish));
        schedule.extend(
            positions
                .into_iter()
                .zip(actions)
                .map(|(position, action)| {
                    (
                        position,
                        Self {
                            node_id: node_id.to_string(),
                            action,
                            before: Vec::new(),
                        },
                    )
                }),
        );
        true
    }

    /// Sort publications whose positions `timeline::split` proved gap-free and unique.
    pub(super) fn schedule(mut positions: Vec<(u64, Self)>) -> VecDeque<Self> {
        positions.sort_unstable_by_key(|(position, _)| *position);
        Self::scheduled(
            positions
                .into_iter()
                .map(|(_, publication)| publication)
                .collect(),
        )
    }

    /// The ordered schedule, already checked to cover every position once.
    pub(super) fn scheduled(publications: VecDeque<Self>) -> VecDeque<Self> {
        #[cfg(all(test, unix))]
        let _ = REPLAY_LOAD_PROBE
            .try_with(|probe| probe(ReplayLoadCheckpoint::Scheduled(publications.len())));
        publications
    }
}

pub(crate) struct OrderedCall {
    call: HostCall,
    running: Running,
    events: VecDeque<Event>,
    line: Box<CallLine>,
}

impl Driver<'_> {
    pub(in crate::execution::script_run) fn ordered_cutoff_pending(&self) -> bool {
        !self.publications.is_empty()
            && self.replay.as_ref().is_some_and(|tape| {
                tape.has_after_script_queue() && tape.reached_after_script_queue()
            })
            && self
                .ordered_calls
                .values()
                .all(|call| !call.line.entry.result.has_reply())
    }

    pub(in crate::execution::script_run) async fn replay_ready(&mut self) -> Option<End> {
        while let Some(next) = self.publications.front() {
            // Leave the terminal cutoff pending until both the FIFO and VM finish are proved.
            if self.ordered_cutoff_pending()
                || (matches!(next.action, Action::Start) && self.pending.is_empty())
            {
                return None;
            }
            let (node_id, action) = (next.node_id.clone(), next.action);
            match action {
                Action::Start => {
                    let pending = self.pending.pop_front()?;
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
                    self.ordered_calls.insert(
                        node_id,
                        OrderedCall {
                            call,
                            running: start.running,
                            events: std::mem::take(&mut line.entry.events).into(),
                            line,
                        },
                    );
                },
                Action::Event => {
                    self.publish_before_next().await;
                    let Some(event) = self
                        .ordered_calls
                        .get_mut(&node_id)
                        .and_then(|call| call.events.pop_front())
                    else {
                        return Some(
                            self.ordered_schedule_fault("ordered replay has no recorded event"),
                        );
                    };
                    self.runner.sink.record(event).await;
                },
                Action::Finish => {
                    self.publish_before_next().await;
                    let Some(call) = self.ordered_calls.remove(&node_id) else {
                        return Some(
                            self.ordered_schedule_fault("ordered replay has no pending call"),
                        );
                    };
                    if let Some(end) = self.replay_finish(call).await {
                        return Some(end);
                    }
                },
            }
        }
        None
    }

    /// Advance past the next publication, publishing the run events recorded before it.
    async fn publish_before_next(&mut self) {
        let Some(publication) = self.publications.pop_front() else {
            return;
        };
        if !self.publishes_run_events {
            if !publication.before.is_empty() {
                self.diverge(Divergence::Synthesized);
            }
            return;
        }
        for event in publication.before {
            self.runner.sink.record(event).await;
        }
    }

    fn ordered_schedule_fault(&self, message: &str) -> End {
        if self
            .replay
            .as_ref()
            .is_some_and(super::ReplayTape::has_after_script_queue)
        {
            End::ReplayMiss(super::super::ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: super::ReplayTape::INSUFFICIENT_TIMELINE.to_owned(),
            })
        } else {
            End::Internal(message.into())
        }
    }

    async fn replay_finish(&mut self, call: OrderedCall) -> Option<End> {
        if let Some(output) = CallOutput::from_entry(&call.line.entry) {
            self.env.replay_charge(output.usage);
            return self
                .settle(
                    &call.running,
                    call.call,
                    output,
                    call.line.terminal_succeeded,
                )
                .await;
        }
        let end = match &call.line.entry.result {
            CallResult::BudgetExceeded { budget_kind }
                if !self.replays_during_script_interruption() =>
            {
                Some(End::Breach(*budget_kind))
            },
            CallResult::ProtocolFailure { message }
                if !self.replays_during_script_interruption() =>
            {
                Some(End::ProtocolFailure(message.clone()))
            },
            _ => None,
        };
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
        self.env.replay_charge(usage);
        let outcome = TerminalOutcome {
            failure: failure.as_ref(),
            succeeded_before_refusal: call.line.terminal_succeeded,
        };
        self.finish_unsettled(&call.running, outcome, result, usage)
            .await;
    }

    /// Publish the recorded teardown of the remaining schedule. Run events
    /// recorded before a publication publish only while every earlier one was
    /// replayed from the recording, starting from a proven cutoff.
    pub(in crate::execution::script_run) async fn cancel_ordered(
        &mut self,
        reason: &str,
        replay_unsettled: bool,
        cutoff_proven: bool,
    ) {
        let failure = NodeFailure::Cancelled {
            reason: reason.to_string(),
        };
        let mut reachable = cutoff_proven;
        while let Some(publication) = self.publications.pop_front() {
            let recorded_unsettled = |call: &OrderedCall| {
                replay_unsettled && matches!(call.line.entry.result, CallResult::Unsettled)
            };
            let recorded = match publication.action {
                Action::Event => self
                    .ordered_calls
                    .get(&publication.node_id)
                    .is_some_and(|call| recorded_unsettled(call) && !call.events.is_empty()),
                Action::Finish => self
                    .ordered_calls
                    .get(&publication.node_id)
                    .is_some_and(recorded_unsettled),
                Action::Start => false,
            };
            reachable &= recorded;
            if reachable && self.publishes_run_events {
                for event in publication.before {
                    self.runner.sink.record(event).await;
                }
            } else if !publication.before.is_empty() {
                self.diverge(Divergence::Synthesized);
            }
            if !recorded {
                self.diverge(Divergence::Synthesized);
            }
            match publication.action {
                Action::Event => {
                    if recorded
                        && let Some(event) = self
                            .ordered_calls
                            .get_mut(&publication.node_id)
                            .and_then(|call| call.events.pop_front())
                    {
                        self.runner.sink.record(event).await;
                    }
                },
                Action::Finish => {
                    if let Some(call) = self.ordered_calls.remove(&publication.node_id) {
                        if recorded {
                            self.replay_unsettled(call).await;
                        } else {
                            self.finish_node(&call.running, Some(&failure), false).await;
                        }
                    }
                },
                Action::Start => {},
            }
        }
        for (_, call) in std::mem::take(&mut self.ordered_calls) {
            self.diverge(Divergence::Synthesized);
            self.finish_node(&call.running, Some(&failure), false).await;
        }
    }
}
