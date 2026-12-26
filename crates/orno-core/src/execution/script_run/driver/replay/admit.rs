//! Replay admission classification and refusal-identity matching.

use super::super::super::call::{CallEnv, ResultGuard};
use super::super::super::tape::Publication;
use super::super::super::{ReplayMiss, ReplayTape};
use super::ReplayCursor;
use crate::events::redactor::RedactionSnapshot;
use crate::script::{HostCall, HostKind};

#[derive(Clone, Copy)]
pub(in crate::execution::script_run::driver) struct AfterScriptProbe<'a> {
    pub(in crate::execution::script_run::driver) requested: &'a str,
    pub(in crate::execution::script_run::driver) claimed: Option<bool>,
    pub(in crate::execution::script_run::driver) pending_len: usize,
    pub(in crate::execution::script_run::driver) secrets: &'a RedactionSnapshot<'a>,
    pub(in crate::execution::script_run::driver) ordinary_hash: Option<&'a str>,
}

impl ReplayCursor {
    pub(in crate::execution::script_run::driver) fn compare_ordinary_on_strict_admit(
        &self,
    ) -> bool {
        self.tape.is_legacy_single_reply_queue() && self.tape.unused() != 0
    }

    pub(in crate::execution::script_run::driver) fn classify_ordinary_refusal(
        &self,
        env: &CallEnv,
        call: &HostCall,
        claimed: Option<bool>,
    ) -> (bool, Option<bool>) {
        let ordered_refusal_matches = self
            .publications
            .front()
            .and_then(Publication::start_node_id)
            .and_then(|id| self.tape.identity_refusal_hash(id))
            .map(|hash| hash == env.identity.identity_refusal_hash(call));
        // A scheduled refusal can identify this request only if its hash agrees.
        let recorded_refusal = claimed == Some(true)
            || ordered_refusal_matches.unwrap_or_else(|| {
                self.publications.is_empty()
                    && self
                        .tape
                        .identity_refusal_hash(&call.identity_refusal_id())
                        .is_some()
            });
        (recorded_refusal, ordered_refusal_matches)
    }

    pub(in crate::execution::script_run::driver) fn reached_empty_after_script_queue(
        &self,
    ) -> bool {
        self.tape.reached_after_script_queue() && self.tape.next_queued_call().is_none()
    }

    pub(in crate::execution::script_run::driver) fn classify_after_script_admission(
        &self,
        env: &CallEnv,
        call: &HostCall,
        probe: AfterScriptProbe<'_>,
    ) -> (bool, Option<ReplayMiss>) {
        let AfterScriptProbe {
            requested,
            claimed,
            pending_len,
            secrets,
            ordinary_hash,
        } = probe;
        let refusal_id = call.identity_refusal_id();
        let policy = env.guard.policy(call);
        let currently_blocked = claimed == Some(true)
            || ResultGuard::identity_blocked_in_view(call, requested, &policy, Some(secrets));
        if !self.tape.is_legacy_single_reply_queue() {
            return self.classify_ordered_after_script_refusal(env, call, &refusal_id, pending_len);
        }
        if self.tape.unused() == 0 || currently_blocked {
            return (false, None);
        }
        let refusal_matches = self
            .tape
            .identity_refusal_hash(&refusal_id)
            .is_some_and(|hash| hash == env.identity.identity_refusal_hash(call));
        let ordinary_matches = ordinary_hash.is_some_and(|hash| {
            self.tape
                .exact_ordinary_matches(requested, hash, call.kind == HostKind::Custom)
        });
        if refusal_matches && ordinary_matches {
            return (
                false,
                Some(ReplayMiss {
                    node_id: "<run>".to_owned(),
                    reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
                }),
            );
        }
        (refusal_matches, None)
    }

    fn classify_ordered_after_script_refusal(
        &self,
        env: &CallEnv,
        call: &HostCall,
        refusal_id: &str,
        pending_len: usize,
    ) -> (bool, Option<ReplayMiss>) {
        let ordered_node = self
            .publications
            .iter()
            .filter_map(Publication::start_node_id)
            .nth(pending_len);
        if let Some(recorded_id) = ordered_node
            && let Some(recorded_hash) = self.tape.identity_refusal_hash(recorded_id)
        {
            if refusal_id == recorded_id
                && env.identity.identity_refusal_hash(call) == recorded_hash
            {
                return (true, None);
            }
            let (node_id, reason) = if refusal_id == recorded_id {
                (refusal_id.to_owned(), ReplayTape::REQUEST_DIFFERS)
            } else {
                ("<run>".to_owned(), ReplayTape::MISSING_CALL)
            };
            return (
                false,
                Some(ReplayMiss {
                    node_id,
                    reason: reason.to_owned(),
                }),
            );
        }
        (false, None)
    }

    pub(in crate::execution::script_run::driver) fn missing_queued_call(
        &self,
        call: &HostCall,
        blocked: bool,
    ) -> ReplayMiss {
        let strict = self.tape.has_after_script_queue();
        let proved = self.ordinary_call_names.get(&call.name) == Some(&call.kind)
            && !self.refused_call_names.contains(&call.name);
        ReplayMiss {
            node_id: if !blocked && (!strict || proved) {
                call.node_id()
            } else {
                "<run>".to_owned()
            },
            reason: ReplayTape::MISSING_CALL.to_owned(),
        }
    }
}
