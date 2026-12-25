//! After-script FIFO queue evidence capture and strict queue replay matching.

use std::sync::Arc;

use super::super::call::CallAdmission;
use super::super::{QueuedCall, ReplayMiss, ReplayTape};
use super::Driver;
use super::strict_match::{StrictRequest, unstable_matcher};
use crate::events::redactor::RedactionSnapshot;
use crate::script::HostCall;

impl Driver<'_> {
    pub(in crate::execution::script_run) fn queued_evidence(&self) -> Vec<QueuedCall> {
        self.pending
            .by_id
            .values()
            .map(|pending| {
                let requested = pending.call.node_id();
                let refusal_id = pending.call.identity_refusal_id();
                let (node_id, hash) = if pending.admission.identity_blocked
                    || self.env.identity_blocked(
                        &pending.call,
                        &requested,
                        &pending.admission.policy,
                    ) {
                    (refusal_id, self.env.identity_refusal_hash(&pending.call))
                } else {
                    let input = self
                        .env
                        .prepare_agent_input(&pending.call, &pending.admission.policy);
                    (
                        pending.admission.node_id.clone(),
                        self.env.request_hash(&pending.call, input.as_ref()),
                    )
                };
                QueuedCall::new(&node_id, hash)
            })
            .collect()
    }

    pub(super) fn at_replay_queue(&self, tape: &ReplayTape) -> bool {
        tape.reached_after_script_queue()
            && (self.publications.is_empty() || self.ordered_cutoff_pending())
    }

    pub(super) fn match_replay_queue(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<Option<bool>, ReplayMiss> {
        let Some(tape) = self.replay.as_ref() else {
            return Ok(None);
        };
        if self.at_replay_queue(tape) {
            let matched_refusal =
                self.check_queued_call(call, admission, tape.next_queued_call())?;
            return Ok(Some(matched_refusal));
        }
        Ok(None)
    }

    pub(super) fn commit_replay_queue(
        &mut self,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<bool, ReplayMiss> {
        if !self
            .replay
            .as_ref()
            .is_some_and(|tape| self.at_replay_queue(tape))
        {
            return Ok(false);
        }
        let env = Arc::clone(&self.env);
        let refused = env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&env, call, &admission.policy),
                |request, secrets| {
                    let tape = self.replay.as_ref().expect("offline replay");
                    let refused =
                        self.match_queued_call(&request, tape.next_queued_call(), secrets)?;
                    self.replay
                        .as_mut()
                        .expect("offline replay")
                        .pop_queued_call();
                    Ok(refused)
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, refused);
        Ok(true)
    }

    pub(super) fn check_queued_call(
        &self,
        call: &HostCall,
        admission: &CallAdmission,
        recorded: Option<&QueuedCall>,
    ) -> Result<bool, ReplayMiss> {
        self.env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&self.env, call, &admission.policy),
                |request, secrets| self.match_queued_call(&request, recorded, secrets),
            )
            .unwrap_or_else(|| Err(unstable_matcher()))
    }

    fn match_queued_call(
        &self,
        request: &StrictRequest<'_>,
        recorded: Option<&QueuedCall>,
        secrets: &RedactionSnapshot<'_>,
    ) -> Result<bool, ReplayMiss> {
        let call = request.call;
        let requested = call.node_id();
        let refusal_id = call.identity_refusal_id();
        let currently_blocked = request.identity_blocked(secrets);
        let Some(recorded) = recorded else {
            return Err(self.missing_queued_call(call, currently_blocked));
        };
        let refusal_exact =
            recorded.matches_node(&refusal_id) && recorded.request_hash() == request.refusal_hash;
        if currently_blocked {
            if refusal_exact {
                return Ok(true);
            }
            let (node_id, reason) = if recorded.matches_node(&refusal_id) {
                (refusal_id, ReplayTape::REQUEST_DIFFERS)
            } else {
                ("<run>".to_owned(), ReplayTape::MISSING_CALL)
            };
            return Err(ReplayMiss {
                node_id,
                reason: reason.to_owned(),
            });
        }
        let ordinary_exact =
            recorded.matches_node(&requested) && recorded.request_hash() == request.ordinary_hash;
        match (refusal_exact, ordinary_exact) {
            (true, false) => Ok(true),
            (false, true) => Ok(false),
            (true, true) => Err(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::AMBIGUOUS_IDENTITY.to_owned(),
            }),
            (false, false) => {
                let (node_id, reason) = if recorded.matches_node(&requested) {
                    (requested, ReplayTape::REQUEST_DIFFERS)
                } else if recorded.matches_node(&refusal_id) {
                    (refusal_id, ReplayTape::REQUEST_DIFFERS)
                } else {
                    ("<run>".to_owned(), ReplayTape::MISSING_CALL)
                };
                Err(ReplayMiss {
                    node_id,
                    reason: reason.to_owned(),
                })
            },
        }
    }
}
