//! Stateful replay collaborator extracted from [`Driver`](super::Driver).
//!
//! Live runs hold `None`, so all replay matching, publication scheduling,
//! strict FIFO queue checks, and divergence tracking stay off the live path.

mod admit;
mod ordered;
mod queue;
mod start;
mod strict_match;

use std::collections::{HashMap, HashSet, VecDeque};

use super::super::tape::{CallLine, Publication};
use super::super::{Divergence, End, QueuedCall, ReplayMiss, ReplayTape, Running};
use crate::script::{HostCall, HostKind};
pub(super) use admit::AfterScriptProbe;
use ordered::OrderedCall;
pub(super) use start::{StartTarget, StrictDecision};
pub(super) use strict_match::unstable_matcher;

/// Mutable replay cursor owned by [`Driver`](super::Driver) when replaying or resuming a tape.
pub(in crate::execution::script_run) struct ReplayCursor {
    tape: ReplayTape,
    managed_vm: bool,
    publications: VecDeque<Publication>,
    ordered_calls: HashMap<String, OrderedCall>,
    /// Recorded run events publish with the ordered schedule.
    publishes_run_events: bool,
    /// Set only through `diverge`; trailing shutdown events need it unset.
    diverged: Option<Divergence>,
    legacy_cutoffs: Vec<(usize, Running, Box<CallLine>)>,
    ordinary_call_names: HashMap<String, HostKind>,
    refused_call_names: HashSet<String>,
}

impl ReplayCursor {
    pub(super) fn new(mut tape: ReplayTape) -> Self {
        let publications = tape.take_publications();
        Self {
            tape,
            managed_vm: false,
            publications,
            ordered_calls: HashMap::new(),
            publishes_run_events: false,
            diverged: None,
            legacy_cutoffs: Vec::new(),
            ordinary_call_names: HashMap::new(),
            refused_call_names: HashSet::new(),
        }
    }

    pub(in crate::execution::script_run) fn configure(
        &mut self,
        managed_vm: bool,
        publishes_run_events: bool,
    ) {
        self.managed_vm = managed_vm && self.tape.is_offline();
        self.publishes_run_events = publishes_run_events;
    }

    #[cfg(test)]
    pub(in crate::execution::script_run) fn tape(&self) -> &ReplayTape {
        &self.tape
    }

    #[cfg(test)]
    pub(in crate::execution::script_run) fn front_start_node_id(&self) -> Option<&str> {
        self.publications
            .front()
            .and_then(Publication::start_node_id)
    }

    pub(in crate::execution::script_run) fn unused(&self) -> usize {
        self.tape.unused()
    }

    pub(in crate::execution::script_run) fn next_queued_call(&self) -> Option<&QueuedCall> {
        self.tape.next_queued_call()
    }

    pub(super) fn is_offline(&self) -> bool {
        self.tape.is_offline()
    }

    pub(super) fn is_managed_vm(&self) -> bool {
        self.managed_vm
    }

    pub(super) fn has_after_script_queue(&self) -> bool {
        self.tape.has_after_script_queue()
    }

    pub(super) fn resumes_calls(&self) -> bool {
        self.tape.resumes_calls()
    }

    pub(super) fn is_during_script_interruption(&self) -> bool {
        self.tape.is_during_script_interruption()
    }

    pub(super) fn is_wall_clock_breach(&self) -> bool {
        self.tape.is_wall_clock_breach()
    }

    pub(super) fn has_insufficient_after_script_timeline(&self) -> bool {
        self.tape.has_insufficient_after_script_timeline()
    }

    /// Record that the published run left the recording; the first reason is kept.
    pub(super) fn diverge(&mut self, why: Divergence) {
        if self.diverged.is_none() {
            tracing::debug!(
                target: "orno_core::execution::script_run",
                divergence = ?why,
                "replay left the recorded timeline"
            );
            self.diverged = Some(why);
        }
    }

    pub(super) fn ordered_cutoff_pending(&self) -> bool {
        !self.publications.is_empty()
            && self.tape.has_after_script_queue()
            && self.tape.reached_after_script_queue()
            && self
                .ordered_calls
                .values()
                .all(|call| !call.line.entry.result.has_reply())
    }

    pub(super) fn has_unresolved_evidence(&self) -> bool {
        self.tape.has_after_script_queue()
            && (self.tape.unused() > 0
                || self.tape.next_queued_call().is_some()
                || (!self.publications.is_empty() && !self.ordered_cutoff_pending()))
    }

    pub(super) fn has_unconsumed_on_finish(&self, script_ok: bool) -> bool {
        self.tape.is_offline()
            && if self.tape.interrupt_stage().is_some() || self.tape.is_wall_clock_breach() {
                self.tape.unused() > 0
                    || self.tape.next_queued_call().is_some()
                    || (!self.publications.is_empty() && !self.ordered_cutoff_pending())
            } else {
                script_ok && self.tape.unused() > 0
            }
    }

    pub(super) fn is_exhausted_idle(&self) -> bool {
        self.tape.unused() == 0 && self.publications.is_empty() && self.ordered_calls.is_empty()
    }

    /// The replay stopped where the recording ended, so nothing remains
    /// that the recorded trailing shutdown events could have preceded.
    pub(super) fn reached_recorded_end(&self, end: &End) -> bool {
        self.tape.is_offline()
            && self.tape.unused() == 0
            && self.tape.next_queued_call().is_none()
            && self.diverged.is_none()
            && self.publications.is_empty()
            && self.ordered_calls.is_empty()
            && !matches!(
                end,
                End::ReplayMiss(_)
                    | End::Internal(_)
                    | End::DispatchFailed(_)
                    | End::StartupDeadline
            )
    }

    pub(super) fn replays_unsettled_at_cutoff(&self, end: &End) -> bool {
        !self.tape.has_after_script_queue()
            || (matches!(end, End::Script(..))
                && self.tape.reached_after_script_queue()
                && self.tape.next_queued_call().is_none())
    }

    pub(super) fn cutoff_proven(&self, end: &End, replay_unsettled: bool) -> bool {
        replay_unsettled
            && (matches!(end, End::ProtocolFailure(_) | End::Breach(_))
                || self.tape.has_after_script_queue())
    }

    fn note_strict_identity(&mut self, call: &HostCall, refused: bool) {
        if refused {
            self.refused_call_names.insert(call.name.clone());
        } else {
            self.ordinary_call_names
                .insert(call.name.clone(), call.kind);
        }
    }

    fn ordered_schedule_fault(&self, message: &str) -> End {
        if self.tape.has_after_script_queue() {
            End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::INSUFFICIENT_TIMELINE.to_owned(),
            })
        } else {
            End::Internal(message.into())
        }
    }
}
