//! Stateful call matcher, fallback hash index, and live-resume transition decisions.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::OnceLock;

use crate::events::BudgetKind;
use crate::script::HostCall;

use super::super::order::Publication;
use super::super::{CallEntry, CallLine, CallResult, InterruptStage, QueuedCall};
use super::recording::Recording;
use super::{Decision, ReplayMode, ReplayTape};

/// Read-only context a [`ReplayMatcher`] consults when classifying a call.
#[derive(Clone, Copy)]
pub(super) struct MatchContext<'a> {
    pub(super) recording: &'a Recording,
    pub(super) mode: ReplayMode,
}

impl MatchContext<'_> {
    fn is_offline(self) -> bool {
        self.mode.is_offline()
    }

    fn is_during_script_interruption(self) -> bool {
        self.is_offline() && self.recording.interrupt_stage() == Some(InterruptStage::DuringScript)
    }

    fn is_after_script_interruption(self) -> bool {
        self.is_offline() && self.recording.interrupt_stage() == Some(InterruptStage::AfterScript)
    }

    fn is_wall_clock_breach(self) -> bool {
        self.is_offline() && self.recording.budget_breach() == Some(BudgetKind::WallClock)
    }

    fn can_replay(self, result: &CallResult) -> bool {
        result.has_reply()
            || self.is_during_script_interruption()
            || (self.is_offline()
                && matches!(
                    result,
                    CallResult::BudgetExceeded { .. } | CallResult::ProtocolFailure { .. }
                ))
            || (self.is_offline()
                && self.recording.has_terminal_call_cutoff()
                && matches!(result, CallResult::Unsettled))
            || (self.is_wall_clock_breach() && matches!(result, CallResult::Unsettled))
            || (self.mode.is_legacy_single_reply_queue() && matches!(result, CallResult::Unsettled))
    }
}

/// Key and slot attributes for one matching probe against [`ReplayMatcher`].
#[derive(Clone, Copy)]
pub(super) struct CallProbe<'a> {
    pub(super) node_id: &'a str,
    pub(super) ordered_node: Option<&'a str>,
    pub(super) hash: Option<&'a str>,
    pub(super) custom_raw: bool,
}

/// Mutable per-call matching cursor separated from immutable [`Recording`] data.
#[derive(Debug, Clone)]
pub(super) struct ReplayMatcher {
    /// Keyed by node id, with each entry's line order for tie-breaking.
    calls: HashMap<String, (usize, CallLine)>,
    /// Built on the first full-hash fallback from the remaining replayable calls.
    fallback: OnceLock<HashMap<String, VecDeque<String>>>,
    /// Resume only: recorded ids consumed by a call under another id, so still recorded.
    displaced: HashSet<String>,
    queued: VecDeque<QueuedCall>,
    publications: VecDeque<Publication>,
    closed: bool,
}

impl ReplayMatcher {
    pub(super) fn new(
        calls: HashMap<String, (usize, CallLine)>,
        queued: VecDeque<QueuedCall>,
        publications: VecDeque<Publication>,
    ) -> Self {
        Self {
            calls,
            fallback: OnceLock::new(),
            displaced: HashSet::new(),
            queued,
            publications,
            closed: false,
        }
    }

    pub(super) fn unused(&self) -> usize {
        self.calls.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed
    }

    pub(super) fn next_queued_call(&self) -> Option<&QueuedCall> {
        self.queued.front()
    }

    pub(super) fn queued_at(&self, index: usize) -> Option<&QueuedCall> {
        self.queued.get(index)
    }

    pub(super) fn pop_queued_call(&mut self) {
        drop(self.queued.pop_front());
    }

    pub(super) fn take_publications(&mut self) -> VecDeque<Publication> {
        std::mem::take(&mut self.publications)
    }

    pub(super) fn line_order(&self, node_id: &str) -> Option<usize> {
        self.calls.get(node_id).map(|(order, _)| *order)
    }

    pub(super) fn identity_refusal_hash(&self, node_id: &str, offline: bool) -> Option<&str> {
        if !offline {
            return None;
        }
        node_id
            .strip_prefix(HostCall::IDENTITY_REFUSAL_PREFIX)?
            .parse::<u64>()
            .ok()?;
        let (_, line) = self.calls.get(node_id)?;
        line.entry
            .events
            .is_empty()
            .then_some(line.entry.request_hash.as_str())
    }

    pub(super) fn has_ordinary_call(&self, node_id: &str, offline: bool) -> bool {
        self.calls.contains_key(node_id) && self.identity_refusal_hash(node_id, offline).is_none()
    }

    pub(super) fn exact_ordinary_matches(
        &self,
        node_id: &str,
        hash: &str,
        custom: bool,
        offline: bool,
    ) -> bool {
        if !self.has_ordinary_call(node_id, offline) {
            return false;
        }
        let recorded = self.calls[node_id].1.entry.request_hash.as_str();
        let recorded = if custom {
            custom_raw_hash(recorded)
        } else {
            recorded
        };
        recorded == hash
    }

    pub(super) fn matching_entry(
        &self,
        ctx: MatchContext<'_>,
        probe: CallProbe<'_>,
    ) -> Result<&CallEntry, &'static str> {
        let key = self.matching_key(ctx, probe)?;
        Ok(&self.calls[&key].1.entry)
    }

    pub(super) fn decide_matching(
        &mut self,
        ctx: MatchContext<'_>,
        probe: CallProbe<'_>,
    ) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let reason = match self.matching_key(ctx, probe) {
            Err(reason) => reason,
            Ok(key) => {
                let mut line = self.remove_call(&key).expect("matched recording entry");
                let entry = &mut line.entry;
                if entry.node_id != probe.node_id {
                    tracing::event!(
                        target: "orno_core::execution::script_run::tape::replay",
                        tracing::Level::DEBUG,
                        node.id = %probe.node_id,
                        recorded.id = %entry.node_id,
                        "replaying a call recorded under another id"
                    );
                    if !ctx.is_offline() {
                        self.displaced.insert(entry.node_id.clone());
                    }
                    entry.renumber(probe.node_id);
                }
                // Resume publishes the freshly protected result under current conditions.
                line.terminal_succeeded &= ctx.is_offline();
                return Decision::Replay(Box::new(line));
            },
        };
        if !ctx.mode.has_after_script_queue() {
            self.remove_call(probe.ordered_node.unwrap_or(probe.node_id));
        }
        match ctx.mode {
            ReplayMode::Strict { .. } => Decision::Miss(reason.to_string()),
            ReplayMode::Resume => {
                tracing::event!(
                    target: "orno_core::execution::script_run::tape::replay",
                    tracing::Level::INFO,
                    node.id = %probe.node_id,
                    %reason,
                    "recording ends here; running live"
                );
                self.closed = true;
                Decision::Live
            },
        }
    }

    fn fallback_id(&self, ctx: MatchContext<'_>, hash: &str) -> Option<String> {
        let queues = self.fallback.get_or_init(|| {
            let mut entries: Vec<_> = self
                .calls
                .values()
                .filter(|(_, line)| ctx.can_replay(&line.entry.result))
                .collect();
            entries.sort_unstable_by_key(|(order, _)| *order);
            let mut queues = HashMap::<_, VecDeque<_>>::new();
            for (_, line) in entries {
                queues
                    .entry(line.entry.request_hash.clone())
                    .or_default()
                    .push_back(line.entry.node_id.clone());
            }
            queues
        });
        queues.get(hash)?.front().cloned()
    }

    fn remove_call(&mut self, id: &str) -> Option<CallLine> {
        let (_, line) = self.calls.remove(id)?;
        if let Some(queued) = self
            .fallback
            .get_mut()
            .and_then(|queues| queues.get_mut(&line.entry.request_hash))
        {
            while queued
                .front()
                .is_some_and(|id| !self.calls.contains_key(id))
            {
                drop(queued.pop_front());
            }
        }
        Some(line)
    }

    fn matching_key(
        &self,
        ctx: MatchContext<'_>,
        probe: CallProbe<'_>,
    ) -> Result<String, &'static str> {
        let recorded_id = probe.ordered_node.unwrap_or(probe.node_id);
        if ctx.mode.has_after_script_queue() && recorded_id != probe.node_id {
            return Err(ReplayTape::MISSING_CALL);
        }
        let own = self.calls.get(recorded_id).map(|(_, line)| &line.entry);
        let matches = |recorded: &str| {
            let recorded = if probe.custom_raw {
                custom_raw_hash(recorded)
            } else {
                recorded
            };
            probe.hash == Some(recorded)
        };
        let own_matches = own.is_some_and(|entry| matches(&entry.request_hash));
        let lacks_reply = probe.ordered_node.is_none()
            && own_matches
            && own.is_some_and(|entry| {
                !(ctx.can_replay(&entry.result)
                    || (ctx.is_after_script_interruption()
                        && matches!(entry.result, CallResult::Unsettled)))
            });
        let reason = if lacks_reply {
            "the recorded call has no reply"
        } else if own.is_some() {
            ReplayTape::REQUEST_DIFFERS
        } else {
            ReplayTape::MISSING_CALL
        };
        let key = if own_matches && !lacks_reply {
            Some(recorded_id.to_string())
        } else if probe.ordered_node.is_some()
            || lacks_reply
            || ctx.mode.has_after_script_queue()
            // Resume runs a never-recorded call live rather than borrow a later equal request.
            || (own.is_none() && !ctx.is_offline() && !self.displaced.contains(recorded_id))
        {
            None
        } else {
            match probe.hash {
                Some(_) if probe.custom_raw => self
                    .calls
                    .iter()
                    .filter(|(_, (_, line))| {
                        matches(&line.entry.request_hash) && ctx.can_replay(&line.entry.result)
                    })
                    .min_by_key(|(_, (order, _))| *order)
                    .map(|(id, _)| id.clone()),
                Some(hash) => self.fallback_id(ctx, hash),
                None => None,
            }
        };
        key.ok_or(reason)
    }
}

fn custom_raw_hash(recorded: &str) -> &str {
    recorded.split_once(':').map_or(recorded, |(raw, _)| raw)
}
