//! Strict replay slot matching and call-limit verification.

use super::super::super::call::{CallAdmission, CallEnv, ResultGuard};
use super::super::super::tape::Publication;
use super::super::super::{ReplayMiss, ReplayTape};
use super::ReplayCursor;
use crate::events::redactor::RedactionSnapshot;
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

pub(super) struct StrictRequest<'a> {
    pub(super) call: &'a HostCall,
    policy: &'a ResolvedMiddleware,
    pub(super) ordinary_hash: String,
    pub(super) refusal_hash: String,
}

impl<'a> StrictRequest<'a> {
    pub(super) fn prepare(
        env: &CallEnv,
        call: &'a HostCall,
        policy: &'a ResolvedMiddleware,
    ) -> Self {
        let prepared_input = env.prepare_strict_input(call, policy);
        Self {
            call,
            policy,
            ordinary_hash: env.identity.request_hash(call, prepared_input.as_ref()),
            refusal_hash: env.identity.identity_refusal_hash(call),
        }
    }

    pub(super) fn identity_blocked(&self, secrets: &RedactionSnapshot<'_>) -> bool {
        ResultGuard::identity_blocked_in_view(
            self.call,
            &self.call.node_id(),
            self.policy,
            Some(secrets),
        )
    }
}

pub(super) struct StrictSlot<'a> {
    pub(super) node_id: String,
    pub(super) hash: &'a str,
    pub(super) refused: bool,
}

impl ReplayCursor {
    pub(in crate::execution::script_run::driver) fn check_at_call_limit(
        &self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
        pending_len: usize,
    ) -> Result<(), ReplayMiss> {
        if !(self.tape.is_offline() && self.tape.interrupt_stage().is_some()) {
            return Ok(());
        }
        if self.tape.has_after_script_queue() {
            return self.check_after_script_queue_at_call_limit(env, call, admission, pending_len);
        }
        if self.match_replay_queue(env, call, admission)?.is_some() {
            return Ok(());
        }
        let ordered_node = self
            .publications
            .iter()
            .filter_map(Publication::start_node_id)
            .nth(pending_len);
        let matched = if ordered_node.is_none() && !self.publications.is_empty() {
            Err(ReplayTape::MISSING_CALL.to_owned())
        } else {
            let hash = if admission.identity_blocked {
                env.identity.identity_refusal_hash(call)
            } else {
                let input = env.prepare_agent_input(call, &admission.policy);
                env.identity.request_hash(call, input.as_ref())
            };
            let custom = call.kind == HostKind::Custom;
            self.tape
                .matching_entry(&admission.node_id, &hash, ordered_node, custom)
                .map_err(str::to_owned)
                .and_then(|entry| {
                    if custom {
                        env.guard
                            .check_custom_replay_size(call, entry)
                            .map_err(|failure| failure.message())
                    } else {
                        Ok(())
                    }
                })
        };
        matched.map_err(|reason| ReplayMiss {
            node_id: admission.node_id.clone(),
            reason,
        })
    }

    pub(in crate::execution::script_run) fn check_after_script_queue_at_call_limit(
        &self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
        pending_len: usize,
    ) -> Result<(), ReplayMiss> {
        if !self.tape.is_legacy_single_reply_queue() {
            let remaining_starts = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .count();
            if pending_len >= remaining_starts {
                let q_offset = pending_len - remaining_starts;
                return self
                    .check_queued_call(env, call, admission, self.tape.queued_at(q_offset))
                    .map(drop);
            }
            let ordered_node = self
                .publications
                .iter()
                .filter_map(Publication::start_node_id)
                .nth(pending_len);
            return self.check_started_slot_at_call_limit(env, call, admission, ordered_node);
        }
        let remaining_started = self.tape.unused();
        if pending_len >= remaining_started {
            let q_offset = pending_len - remaining_started;
            return self
                .check_queued_call(env, call, admission, self.tape.queued_at(q_offset))
                .map(drop);
        }
        self.check_started_slot_at_call_limit(env, call, admission, None)
    }

    pub(in crate::execution::script_run) fn check_started_slot_at_call_limit(
        &self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
        ordered_node: Option<&str>,
    ) -> Result<(), ReplayMiss> {
        env.guard
            .redactor()
            .with_stable_matcher(
                || StrictRequest::prepare(env, call, &admission.policy),
                |request, secrets| {
                    self.strict_started_slot(env, &request, ordered_node, secrets)
                        .map(drop)
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))
    }

    pub(super) fn strict_started_slot<'t>(
        &'t self,
        env: &CallEnv,
        request: &'t StrictRequest<'_>,
        ordered_node: Option<&str>,
        secrets: &RedactionSnapshot<'_>,
    ) -> Result<StrictSlot<'t>, ReplayMiss> {
        let call = request.call;
        let requested = call.node_id();
        let refusal_id = call.identity_refusal_id();
        let blocked = request.identity_blocked(secrets);
        let exact_refusal = ordered_node.is_none_or(|id| id == refusal_id)
            && self.tape.identity_refusal_hash(&refusal_id) == Some(request.refusal_hash.as_str());
        let custom = call.kind == HostKind::Custom;
        if !blocked
            && exact_refusal
            && ordered_node.is_none()
            && self
                .tape
                .exact_ordinary_matches(&requested, &request.ordinary_hash, custom)
        {
            return Err(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
            });
        }
        let refused = blocked || exact_refusal;
        let (node_id, hash) = if refused {
            (refusal_id, request.refusal_hash.as_str())
        } else {
            (requested, request.ordinary_hash.as_str())
        };
        let entry = self
            .tape
            .matching_entry(&node_id, hash, ordered_node, custom)
            .map_err(|reason| {
                mask_after_script_started_miss(
                    &self.tape,
                    call,
                    refused,
                    ordered_node,
                    reason.to_owned(),
                )
            })?;
        if custom {
            env.guard
                .check_custom_replay_size(call, entry)
                .map_err(|failure| ReplayMiss {
                    node_id: node_id.clone(),
                    reason: failure.message(),
                })?;
        }
        Ok(StrictSlot {
            node_id,
            hash,
            refused,
        })
    }
}

pub(in crate::execution::script_run::driver) fn unstable_matcher() -> ReplayMiss {
    ReplayMiss {
        node_id: "<run>".to_owned(),
        reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
    }
}

fn mask_after_script_started_miss(
    tape: &ReplayTape,
    call: &HostCall,
    currently_blocked: bool,
    ordered_node: Option<&str>,
    reason: String,
) -> ReplayMiss {
    let requested = call.node_id();
    let refusal_id = call.identity_refusal_id();
    let is_known_refusal = ordered_node.is_none_or(|id| id == refusal_id)
        && tape.identity_refusal_hash(&refusal_id).is_some();
    if currently_blocked {
        return if is_known_refusal {
            ReplayMiss {
                node_id: refusal_id,
                reason,
            }
        } else {
            ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::MISSING_CALL.to_owned(),
            }
        };
    }
    let is_known_ordinary =
        ordered_node.is_none_or(|id| id == requested) && tape.has_ordinary_call(&requested);
    if is_known_ordinary {
        ReplayMiss {
            node_id: requested,
            reason,
        }
    } else if is_known_refusal {
        ReplayMiss {
            node_id: refusal_id,
            reason: ReplayTape::REQUEST_DIFFERS.to_owned(),
        }
    } else {
        ReplayMiss {
            node_id: "<run>".to_owned(),
            reason: ReplayTape::MISSING_CALL.to_owned(),
        }
    }
}
