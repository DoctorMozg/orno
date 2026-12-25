//! Strict after-script FIFO queue matching for [`ReplayCursor`].

use super::super::super::call::{CallAdmission, CallEnv};
use super::super::super::{QueuedCall, ReplayMiss, ReplayTape};
use super::ReplayCursor;
use super::strict_match::{StrictRequest, unstable_matcher};
use crate::events::redactor::RedactionSnapshot;
use crate::script::HostCall;

impl ReplayCursor {
    pub(in crate::execution::script_run::driver) fn at_replay_queue(&self) -> bool {
        self.tape.reached_after_script_queue()
            && (self.publications.is_empty() || self.ordered_cutoff_pending())
    }

    pub(super) fn match_replay_queue(
        &self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<Option<bool>, ReplayMiss> {
        if self.at_replay_queue() {
            let matched_refusal =
                self.check_queued_call(env, call, admission, self.tape.next_queued_call())?;
            return Ok(Some(matched_refusal));
        }
        Ok(None)
    }

    pub(in crate::execution::script_run::driver) fn commit_replay_queue(
        &mut self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
    ) -> Result<bool, ReplayMiss> {
        if !self.at_replay_queue() {
            return Ok(false);
        }
        let refused = env
            .guard
            .redactor()
            .with_stable_matcher(
                || StrictRequest::prepare(env, call, &admission.policy),
                |request, secrets| {
                    let refused =
                        self.match_queued_call(&request, self.tape.next_queued_call(), secrets)?;
                    self.tape.pop_queued_call();
                    Ok(refused)
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, refused);
        Ok(true)
    }

    pub(super) fn check_queued_call(
        &self,
        env: &CallEnv,
        call: &HostCall,
        admission: &CallAdmission,
        recorded: Option<&QueuedCall>,
    ) -> Result<bool, ReplayMiss> {
        env.guard
            .redactor()
            .with_stable_matcher(
                || StrictRequest::prepare(env, call, &admission.policy),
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
