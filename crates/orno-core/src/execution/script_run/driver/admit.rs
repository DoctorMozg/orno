//! Call ingress admission, privacy identity checks, and strict-queue classification.

use std::sync::Arc;

use super::super::call::{CallEnv, CallOutput};
use super::super::tape::Publication;
use super::super::{End, ReplayMiss, ReplayTape, attach_node_id, reject_duplicate_call};
use super::Driver;
use super::admissions::{IncomingAdmission, StrictAdmission};
use super::strict_match::unstable_matcher;
use crate::error::CallAdmissionError;
use crate::events::NodeFailure;
use crate::events::redactor::RedactionSnapshot;
use crate::script::{HostCall, HostKind};

impl Driver<'_> {
    /// Count a new call against the run budget and queue it.
    pub(in crate::execution::script_run) fn admit(&mut self, call: HostCall) -> Option<End> {
        if let Err(error) = call.validate_ingress() {
            let mut output = CallOutput::rejected(NodeFailure::ExecutorError {
                error: error.to_string(),
            });
            let Err(detail) = &mut output.js else {
                unreachable!("invalid calls always reject");
            };
            attach_node_id(detail, &call.identity_refusal_id());
            call.reject(detail);
            return None;
        }
        let (rejected, incoming) = if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            let Some(admission) = self.admit_strict(&call) else {
                return Some(End::ReplayMiss(unstable_matcher()));
            };
            admission
        } else if self.env.redactor.is_noop() {
            // Secrets only accumulate, so this observation is a coherent empty view.
            (Vec::new(), self.admit_incoming(&call, None))
        } else {
            let redactor = Arc::clone(&self.env.redactor);
            redactor.with_snapshot(|secrets| {
                let rejected = self.reconcile_pending_admissions(secrets);
                let incoming = self.admit_incoming(&call, Some(secrets));
                (rejected, incoming)
            })
        };
        // Reply in queue order after releasing the matcher, including for tracing subscribers.
        for (pending, error) in rejected {
            pending.reject(&error);
        }
        let admission = match incoming {
            IncomingAdmission::Accepted(admission) => admission,
            IncomingAdmission::OverBudget(admission, kind) => {
                return Some(self.check_replay_at_call_limit(&call, &admission, kind));
            },
            IncomingAdmission::Duplicate(error) => {
                reject_duplicate_call(call, &error);
                return None;
            },
            IncomingAdmission::End(end) => return Some(end),
        };
        self.enqueue_admitted_call(call, admission);
        None
    }

    fn admit_strict(&mut self, call: &HostCall) -> Option<StrictAdmission> {
        let tape = self.replay.as_ref().expect("strict replay");
        let compare_ordinary = tape.is_legacy_single_reply_queue() && tape.unused() != 0;
        let env = Arc::clone(&self.env);
        let requested = call.node_id();
        env.redactor.with_stable_matcher(
            || {
                compare_ordinary.then(|| {
                    let input = env.prepare_strict_input(call, &env.policy(call));
                    env.request_hash(call, input.as_ref())
                })
            },
            |ordinary_hash, secrets| {
                let rejected = self.reconcile_pending_admissions(secrets);
                let claimed = self.admissions.claimed.get(&requested).copied();
                let incoming = self.admit_after_script_queue_incoming(
                    call,
                    &requested,
                    claimed,
                    (secrets, ordinary_hash.as_deref()),
                );
                (rejected, incoming)
            },
        )
    }

    fn admit_incoming(
        &mut self,
        call: &HostCall,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> IncomingAdmission {
        let requested = call.node_id();
        let claimed = self.admissions.claimed.get(&requested).copied();
        let ordered_refusal_matches = self
            .publications
            .front()
            .and_then(Publication::start_node_id)
            .and_then(|id| self.replay.as_ref()?.identity_refusal_hash(id))
            .map(|hash| hash == self.env.identity_refusal_hash(call));
        // A scheduled refusal can identify this request only if its hash agrees.
        let recorded_refusal = claimed == Some(true)
            || ordered_refusal_matches.unwrap_or_else(|| {
                self.publications.is_empty()
                    && self
                        .replay
                        .as_ref()
                        .and_then(|tape| tape.identity_refusal_hash(&call.identity_refusal_id()))
                        .is_some()
            });
        let admission = self
            .env
            .admission(call, &requested, recorded_refusal, secrets);
        if call.kind == HostKind::Custom {
            let kind = call.node_kind(false);
            // A declared built-in owns every ordinal of this name, including on replay.
            if self.env.spec.agents.contains_key(&kind)
                || self.env.spec.commands.contains_key(&kind)
            {
                return IncomingAdmission::Duplicate(CallAdmissionError::DuplicateNodeId {
                    node_id: admission.node_id,
                });
            }
        }
        if ordered_refusal_matches == Some(false)
            && !self.admissions.collides(&requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: call.identity_refusal_id(),
                reason: ReplayTape::REQUEST_DIFFERS.to_owned(),
            }));
        }
        if let Err(error) = self.admissions.claim(&requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        if self.replay.as_ref().is_some_and(|tape| {
            tape.reached_after_script_queue() && tape.next_queued_call().is_none()
        }) {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: admission.node_id,
                reason: ReplayTape::MISSING_CALL.to_owned(),
            }));
        }
        if let Some(kind) = self.charge_call(call.kind) {
            return IncomingAdmission::OverBudget(admission, kind);
        }
        IncomingAdmission::Accepted(admission)
    }

    fn admit_after_script_queue_incoming(
        &mut self,
        call: &HostCall,
        requested: &str,
        claimed: Option<bool>,
        (secrets, ordinary_hash): (&RedactionSnapshot<'_>, Option<&str>),
    ) -> IncomingAdmission {
        let (recorded_refusal, early_miss) = self.classify_after_script_admission(
            call,
            requested,
            claimed,
            (secrets, ordinary_hash),
        );
        let admission = self
            .env
            .admission(call, requested, recorded_refusal, Some(secrets));
        if call.kind == HostKind::Custom {
            let kind = call.node_kind(false);
            if self.env.spec.agents.contains_key(&kind)
                || self.env.spec.commands.contains_key(&kind)
            {
                return IncomingAdmission::Duplicate(CallAdmissionError::DuplicateNodeId {
                    node_id: admission.node_id,
                });
            }
        }
        if let Some(miss) = early_miss
            && !self.admissions.collides(requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(miss));
        }
        if let Err(error) = self.admissions.claim(requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        let tape = self.replay.as_ref().expect("after_script queue tape");
        if self.at_replay_queue(tape) && tape.next_queued_call().is_none() {
            return IncomingAdmission::End(End::ReplayMiss(
                self.missing_queued_call(call, admission.identity_blocked),
            ));
        }
        if let Some(kind) = self.charge_call(call.kind) {
            return IncomingAdmission::OverBudget(admission, kind);
        }
        IncomingAdmission::Accepted(admission)
    }

    fn classify_after_script_admission(
        &self,
        call: &HostCall,
        requested: &str,
        claimed: Option<bool>,
        (secrets, ordinary_hash): (&RedactionSnapshot<'_>, Option<&str>),
    ) -> (bool, Option<ReplayMiss>) {
        let tape = self.replay.as_ref().expect("after_script queue tape");
        let refusal_id = call.identity_refusal_id();
        let policy = self.env.policy(call);
        let currently_blocked = claimed == Some(true)
            || CallEnv::identity_blocked_in_view(call, requested, &policy, Some(secrets));
        if !tape.is_legacy_single_reply_queue() {
            let ordered_node = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .nth(self.pending.by_id.len());
            if let Some(recorded_id) = ordered_node
                && let Some(recorded_hash) = tape.identity_refusal_hash(recorded_id)
            {
                if refusal_id == recorded_id
                    && self.env.identity_refusal_hash(call) == recorded_hash
                {
                    return (true, None);
                }
                let (node_id, reason) = if refusal_id == recorded_id {
                    (refusal_id, ReplayTape::REQUEST_DIFFERS)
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
            return (false, None);
        }
        if tape.unused() == 0 || currently_blocked {
            return (false, None);
        }
        let refusal_matches = tape
            .identity_refusal_hash(&refusal_id)
            .is_some_and(|hash| hash == self.env.identity_refusal_hash(call));
        let ordinary_matches = ordinary_hash.is_some_and(|hash| {
            tape.exact_ordinary_matches(requested, hash, call.kind == HostKind::Custom)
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

    pub(super) fn missing_queued_call(&self, call: &HostCall, blocked: bool) -> ReplayMiss {
        let strict = self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue);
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
