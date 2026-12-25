//! Global publication schedule data for strict replay.

use std::collections::VecDeque;

use crate::events::Event;
#[cfg(all(test, unix))]
use crate::util::tape::{REPLAY_LOAD_PROBE, ReplayLoadCheckpoint};

#[derive(Debug, Clone, Copy)]
pub(in crate::execution::script_run) enum PublicationAction {
    Start,
    Event,
    Finish,
}

#[derive(Debug, Clone)]
pub(crate) struct Publication {
    node_id: String,
    action: PublicationAction,
    /// Recorded run events that were published just before this one.
    before: Vec<Event>,
}

impl Publication {
    /// Identify the recorded call without advancing the publication order.
    pub(in crate::execution::script_run) fn start_node_id(&self) -> Option<&str> {
        matches!(self.action, PublicationAction::Start).then_some(self.node_id.as_str())
    }

    pub(in crate::execution::script_run) fn node_id(&self) -> &str {
        &self.node_id
    }

    pub(in crate::execution::script_run) fn action(&self) -> PublicationAction {
        self.action
    }

    pub(in crate::execution::script_run) fn into_parts(
        self,
    ) -> (String, PublicationAction, Vec<Event>) {
        (self.node_id, self.action, self.before)
    }

    pub(super) fn is_start(&self) -> bool {
        matches!(self.action, PublicationAction::Start)
    }

    pub(super) fn finish_node_id(&self) -> Option<&str> {
        matches!(self.action, PublicationAction::Finish).then_some(self.node_id.as_str())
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
        let actions = std::iter::once(PublicationAction::Start)
            .chain(std::iter::repeat_n(PublicationAction::Event, events))
            .chain(std::iter::once(PublicationAction::Finish));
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
