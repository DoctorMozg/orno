//! Start-time replay decisions, custom resume checks, and legacy cutoff recording.

use super::super::super::call::{self, CallEnv};
use super::super::super::tape::{CallLine, CallResult, Decision};
use super::super::super::{End, ReplayMiss, Running, custom_tape_key};
use super::super::dispatch::CallStart;
use super::ReplayCursor;
use super::strict_match::{StrictRequest, unstable_matcher};
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

macro_rules! script_run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run", tracing::Level::DEBUG, $($tt)*)
    };
}

pub(in crate::execution::script_run::driver) struct StrictDecision {
    pub(in crate::execution::script_run::driver) node_id: String,
    pub(in crate::execution::script_run::driver) request_hash: String,
    pub(in crate::execution::script_run::driver) identity_blocked: bool,
    pub(in crate::execution::script_run::driver) legacy_line_order: Option<usize>,
    pub(in crate::execution::script_run::driver) decision: Decision,
}

#[derive(Clone, Copy)]
pub(in crate::execution::script_run::driver) struct StartTarget<'a> {
    pub(in crate::execution::script_run::driver) node_id: &'a str,
    pub(in crate::execution::script_run::driver) request_hash: &'a str,
    pub(in crate::execution::script_run::driver) ordered_node: Option<&'a str>,
}

impl ReplayCursor {
    pub(in crate::execution::script_run::driver) fn decide_start(
        &mut self,
        env: &CallEnv,
        call: &HostCall,
        target: StartTarget<'_>,
    ) -> Result<(bool, Decision), ReplayMiss> {
        let StartTarget {
            node_id,
            request_hash,
            ordered_node,
        } = target;
        let offline = self.tape.is_offline();
        let decision = if offline && call.kind == HostKind::Custom {
            self.tape
                .decide_custom(node_id, request_hash, None, ordered_node)
        } else {
            self.tape.decide(node_id, request_hash, ordered_node)
        };
        if let Decision::Miss(reason) = decision {
            return Err(ReplayMiss {
                node_id: node_id.to_owned(),
                reason,
            });
        }
        if offline
            && call.kind == HostKind::Custom
            && let Decision::Replay(line) = &decision
            && let Err(failure) = env.guard.check_custom_replay_size(call, &line.entry)
        {
            return Err(ReplayMiss {
                node_id: node_id.to_owned(),
                reason: failure.message(),
            });
        }
        Ok((offline, decision))
    }

    pub(in crate::execution::script_run::driver) fn prepare_strict_decision(
        &mut self,
        env: &CallEnv,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        ordered_node: Option<&str>,
    ) -> Result<StrictDecision, ReplayMiss> {
        let decision = env
            .guard
            .redactor()
            .with_stable_matcher(
                || StrictRequest::prepare(env, call, policy),
                |request, secrets| {
                    let slot = self.strict_started_slot(env, &request, ordered_node, secrets)?;
                    let legacy_line_order = self
                        .tape
                        .is_legacy_single_reply_queue()
                        .then(|| self.tape.line_order(&slot.node_id))
                        .flatten();
                    let node_id = slot.node_id;
                    let request_hash = slot.hash.to_owned();
                    let identity_blocked = slot.refused;
                    let decision = if call.kind == HostKind::Custom {
                        self.tape
                            .decide_custom(&node_id, &request_hash, None, ordered_node)
                    } else {
                        self.tape.decide(&node_id, &request_hash, ordered_node)
                    };
                    debug_assert!(matches!(decision, Decision::Replay(_)));
                    Ok(StrictDecision {
                        node_id,
                        request_hash,
                        identity_blocked,
                        legacy_line_order,
                        decision,
                    })
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, decision.identity_blocked);
        Ok(decision)
    }

    pub(in crate::execution::script_run::driver) fn match_custom_resume(
        &mut self,
        env: &CallEnv,
        call: &HostCall,
        start: &mut CallStart,
    ) {
        if call.kind != HostKind::Custom || start.identity_blocked || !self.tape.resumes_calls() {
            return;
        }
        let running = &mut start.running;
        // Publishing the start can let other calls register secrets.
        let key = env
            .guard
            .admit_custom_input(call, &start.policy)
            .ok()
            .map(|input| {
                custom_tape_key(&running.request_hash, call::custom_input_hash_of(&input))
            });
        start.decision = self.tape.decide_custom(
            &running.node_id,
            &running.request_hash,
            key.as_deref(),
            None,
        );
        if let Decision::Replay(line) = &start.decision {
            running.request_hash.clone_from(&line.entry.request_hash);
        }
        script_run_debug!(
            node.id = %running.node_id,
            replayed = matches!(start.decision, Decision::Replay(_)),
            "checked custom resume"
        );
    }

    pub(super) fn unsettled_replay_end(&self, result: &CallResult) -> Option<End> {
        if self.is_during_script_interruption() {
            return None;
        }
        match result {
            CallResult::BudgetExceeded { budget_kind } => Some(End::Breach(*budget_kind)),
            CallResult::ProtocolFailure { message } => Some(End::ProtocolFailure(message.clone())),
            _ => None,
        }
    }

    pub(super) fn defer_legacy_cutoff(
        &mut self,
        order: Option<usize>,
        running: &Running,
        line: &CallLine,
    ) -> bool {
        if !self.tape.is_legacy_single_reply_queue() {
            return false;
        }
        self.legacy_cutoffs.push((
            order.unwrap_or(usize::MAX),
            running.clone(),
            Box::new(line.clone()),
        ));
        true
    }
}
