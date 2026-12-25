//! Call matching, fallback hash lookup, and live-resume transition decisions.

use std::collections::{HashMap, VecDeque};

use super::super::{CallEntry, CallLine, CallResult};
use super::{Decision, OnMiss, ReplayTape};

impl ReplayTape {
    fn can_replay(&self, result: &CallResult) -> bool {
        result.has_reply()
            || self.is_during_script_interruption()
            || (self.is_offline()
                && matches!(
                    result,
                    CallResult::BudgetExceeded { .. } | CallResult::ProtocolFailure { .. }
                ))
            || (self.is_offline()
                && self.has_terminal_call_cutoff
                && matches!(result, CallResult::Unsettled))
            || (self.is_wall_clock_breach() && matches!(result, CallResult::Unsettled))
            || (self.is_legacy_single_reply_queue() && matches!(result, CallResult::Unsettled))
    }

    fn fallback_id(&self, hash: &str) -> Option<String> {
        let queues = self.fallback.get_or_init(|| {
            let mut entries: Vec<_> = self
                .calls
                .values()
                .filter(|(_, line)| self.can_replay(&line.entry.result))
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

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(
        &mut self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
    ) -> Decision {
        self.decide_matching(node_id, ordered_node, Some(hash), false)
    }

    /// Strict replay uses the historical raw key, while resume needs admitted input evidence.
    pub(crate) fn decide_custom(
        &mut self,
        node_id: &str,
        raw_hash: &str,
        admitted_key: Option<&str>,
        ordered_node: Option<&str>,
    ) -> Decision {
        if self.is_offline() {
            self.decide_matching(node_id, ordered_node, Some(raw_hash), true)
        } else {
            self.decide_matching(node_id, ordered_node, admitted_key, false)
        }
    }

    pub(super) fn custom_raw_hash(recorded: &str) -> &str {
        recorded.split_once(':').map_or(recorded, |(raw, _)| raw)
    }

    /// Match the request without consuming its eventual start position.
    pub(in crate::execution::script_run) fn matching_entry(
        &self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
        custom: bool,
    ) -> Result<&CallEntry, &'static str> {
        let key = self.matching_key(node_id, ordered_node, Some(hash), custom)?;
        Ok(&self.calls[&key].1.entry)
    }

    fn matching_key(
        &self,
        node_id: &str,
        ordered_node: Option<&str>,
        hash: Option<&str>,
        custom_raw: bool,
    ) -> Result<String, &'static str> {
        let recorded_id = ordered_node.unwrap_or(node_id);
        if self.has_after_script_queue() && recorded_id != node_id {
            return Err(Self::MISSING_CALL);
        }
        let own = self.calls.get(recorded_id).map(|(_, line)| &line.entry);
        let matches = |recorded: &str| {
            let recorded = if custom_raw {
                Self::custom_raw_hash(recorded)
            } else {
                recorded
            };
            hash == Some(recorded)
        };
        let own_matches = own.is_some_and(|entry| matches(&entry.request_hash));
        let lacks_reply = ordered_node.is_none()
            && own_matches
            && own.is_some_and(|entry| {
                !(self.can_replay(&entry.result)
                    || (self.is_after_script_interruption()
                        && matches!(entry.result, CallResult::Unsettled)))
            });
        let reason = if lacks_reply {
            "the recorded call has no reply"
        } else if own.is_some() {
            Self::REQUEST_DIFFERS
        } else {
            Self::MISSING_CALL
        };
        let key = if own_matches && !lacks_reply {
            Some(recorded_id.to_string())
        } else if ordered_node.is_some()
            || lacks_reply
            || self.has_after_script_queue()
            // Resume runs a never-recorded call live rather than borrow a later equal request.
            || (own.is_none() && !self.is_offline() && !self.displaced.contains(recorded_id))
        {
            None
        } else {
            match hash {
                Some(_) if custom_raw => self
                    .calls
                    .iter()
                    .filter(|(_, (_, line))| {
                        matches(&line.entry.request_hash) && self.can_replay(&line.entry.result)
                    })
                    .min_by_key(|(_, (order, _))| *order)
                    .map(|(id, _)| id.clone()),
                Some(hash) => self.fallback_id(hash),
                None => None,
            }
        };
        key.ok_or(reason)
    }

    fn decide_matching(
        &mut self,
        node_id: &str,
        ordered_node: Option<&str>,
        hash: Option<&str>,
        custom_raw: bool,
    ) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let reason = match self.matching_key(node_id, ordered_node, hash, custom_raw) {
            Err(reason) => reason,
            Ok(key) => {
                let mut line = self.remove_call(&key).expect("matched recording entry");
                let entry = &mut line.entry;
                if entry.node_id != node_id {
                    tracing::event!(
                        target: "orno_core::execution::script_run::tape::replay",
                        tracing::Level::DEBUG,
                        node.id = %node_id,
                        recorded.id = %entry.node_id,
                        "replaying a call recorded under another id"
                    );
                    if !self.is_offline() {
                        self.displaced.insert(entry.node_id.clone());
                    }
                    entry.renumber(node_id);
                }
                // Resume publishes the freshly protected result under current conditions.
                line.terminal_succeeded &= self.is_offline();
                return Decision::Replay(Box::new(line));
            },
        };
        if !self.has_after_script_queue() {
            self.remove_call(ordered_node.unwrap_or(node_id));
        }
        match self.on_miss {
            OnMiss::Fail => Decision::Miss(reason.to_string()),
            OnMiss::GoLive => {
                tracing::event!(
                    target: "orno_core::execution::script_run::tape::replay",
                    tracing::Level::INFO,
                    node.id = %node_id,
                    %reason,
                    "recording ends here; running live"
                );
                self.closed = true;
                Decision::Live
            },
        }
    }
}
