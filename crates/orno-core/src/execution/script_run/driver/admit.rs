//! Call ingress admission, privacy identity checks, and strict-queue classification.

use std::sync::Arc;

use super::super::call::CallOutput;
use super::super::{End, ReplayMiss, ReplayTape, attach_node_id, reject_duplicate_call};
use super::admissions::{IncomingAdmission, StrictAdmission};
use super::replay::{AfterScriptProbe, unstable_matcher};
use super::{Driver, ReplayCursor};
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
            .is_some_and(ReplayCursor::has_after_script_queue)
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
                let rejected = self.admissions.reconcile(secrets, &mut self.limits);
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
                return Some(match &self.replay {
                    Some(replay) => match replay.check_at_call_limit(
                        &self.env,
                        &call,
                        &admission,
                        self.admissions.len(),
                    ) {
                        Ok(()) => End::Breach(kind),
                        Err(miss) => End::ReplayMiss(miss),
                    },
                    None => End::Breach(kind),
                });
            },
            IncomingAdmission::Duplicate(error) => {
                reject_duplicate_call(call, &error);
                return None;
            },
            IncomingAdmission::End(end) => return Some(end),
        };
        let watch_cancel = self.env.recorder.is_none() && self.replay.is_none();
        self.admissions.enqueue(call, admission, watch_cancel);
        None
    }

    fn admit_strict(&mut self, call: &HostCall) -> Option<StrictAdmission> {
        let compare_ordinary = self
            .replay
            .as_ref()
            .expect("strict replay")
            .compare_ordinary_on_strict_admit();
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
                let rejected = self.admissions.reconcile(secrets, &mut self.limits);
                let claimed = self.admissions.claims.claimed.get(&requested).copied();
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
        let claimed = self.admissions.claims.claimed.get(&requested).copied();
        let (recorded_refusal, ordered_refusal_matches) = self
            .replay
            .as_ref()
            .map_or((claimed == Some(true), None), |replay| {
                replay.classify_ordinary_refusal(&self.env, call, claimed)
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
            && !self
                .admissions
                .claims
                .collides(&requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: call.identity_refusal_id(),
                reason: ReplayTape::REQUEST_DIFFERS.to_owned(),
            }));
        }
        if let Err(error) = self.admissions.claims.claim(&requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayCursor::reached_empty_after_script_queue)
        {
            return IncomingAdmission::End(End::ReplayMiss(ReplayMiss {
                node_id: admission.node_id,
                reason: ReplayTape::MISSING_CALL.to_owned(),
            }));
        }
        if let Some(kind) = self.limits.charge(call.kind) {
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
        let replay = self.replay.as_ref().expect("after_script queue tape");
        let (recorded_refusal, early_miss) = replay.classify_after_script_admission(
            &self.env,
            call,
            AfterScriptProbe {
                requested,
                claimed,
                pending_len: self.admissions.len(),
                secrets,
                ordinary_hash,
            },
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
            && !self
                .admissions
                .claims
                .collides(requested, &admission.node_id)
        {
            return IncomingAdmission::End(End::ReplayMiss(miss));
        }
        if let Err(error) = self.admissions.claims.claim(requested, &admission.node_id) {
            return IncomingAdmission::Duplicate(error);
        }
        let replay = self.replay.as_ref().expect("after_script queue tape");
        if replay.at_replay_queue() && replay.next_queued_call().is_none() {
            return IncomingAdmission::End(End::ReplayMiss(
                replay.missing_queued_call(call, admission.identity_blocked),
            ));
        }
        if let Some(kind) = self.limits.charge(call.kind) {
            return IncomingAdmission::OverBudget(admission, kind);
        }
        IncomingAdmission::Accepted(admission)
    }
}
