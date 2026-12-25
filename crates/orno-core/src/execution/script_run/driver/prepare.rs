//! Call preparation, replay decision lookup, and `NodeStarted` emission.

use std::future::Future;
use std::sync::Arc;

use super::super::call::CallAdmission;
use super::super::tape::Decision;
use super::super::{ReplayMiss, ReplayTape, Running};
use super::Driver;
use super::dispatch::CallStart;
use super::strict_match::{StrictRequest, unstable_matcher};
use crate::agent::BudgetScope;
use crate::events::{CallMetadata, Event};
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

macro_rules! script_run_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run", tracing::Level::DEBUG, $($tt)*)
    };
}

impl<'a> Driver<'a> {
    pub(in crate::execution::script_run) fn prepare_call(
        &mut self,
        call: &HostCall,
        mut admission: CallAdmission,
        ordered_node: &str,
    ) -> Result<CallStart, ReplayMiss> {
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, Some(ordered_node));
        }
        self.admissions
            .refresh_identity(call, &mut admission, |id, policy| {
                self.env.identity_blocked(call, id, policy)
            })
            .map_err(|error| ReplayMiss {
                node_id: call.identity_refusal_id(),
                reason: error.to_string(),
            })?;
        self.prepare_admitted_call(call, admission, Some(ordered_node))
    }

    pub(super) fn prepare_admitted_call(
        &mut self,
        call: &HostCall,
        admission: CallAdmission,
        ordered_node: Option<&str>,
    ) -> Result<CallStart, ReplayMiss> {
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, ordered_node);
        }
        let prepared_input = (!admission.identity_blocked)
            .then(|| self.env.prepare_agent_input(call, &admission.policy))
            .flatten();
        let request_hash = if admission.identity_blocked {
            self.env.identity_refusal_hash(call)
        } else {
            self.env.request_hash(call, prepared_input.as_ref())
        };
        let defer_custom_resume = call.kind == HostKind::Custom
            && !admission.identity_blocked
            && self.replay.as_ref().is_some_and(ReplayTape::resumes_calls);
        let (offline, decision) = if defer_custom_resume {
            (false, Decision::Live)
        } else {
            self.decide_replay(call, &admission, &request_hash, ordered_node)?
        };
        let CallAdmission {
            policy,
            node_id,
            identity_blocked,
        } = admission;
        let running = self.build_running(
            call,
            &policy,
            (node_id, request_hash),
            (&decision, identity_blocked, offline, defer_custom_resume),
        );
        Ok(CallStart {
            running,
            decision,
            policy,
            prepared_input,
            identity_blocked,
            legacy_line_order: None,
        })
    }

    fn prepare_strict_start(
        &mut self,
        call: &HostCall,
        admission: CallAdmission,
        ordered_node: Option<&str>,
    ) -> Result<CallStart, ReplayMiss> {
        let env = Arc::clone(&self.env);
        let (node_id, request_hash, identity_blocked, legacy_line_order, decision) = env
            .redactor
            .with_stable_matcher(
                || StrictRequest::prepare(&env, call, &admission.policy),
                |request, secrets| {
                    let tape = self.replay.as_ref().expect("strict replay");
                    let slot = self.strict_started_slot(tape, &request, ordered_node, secrets)?;
                    let legacy_line_order = tape
                        .is_legacy_single_reply_queue()
                        .then(|| tape.line_order(&slot.node_id))
                        .flatten();
                    let node_id = slot.node_id;
                    let request_hash = slot.hash.to_owned();
                    let identity_blocked = slot.refused;
                    let tape = self.replay.as_mut().expect("strict replay");
                    let decision = if call.kind == HostKind::Custom {
                        tape.decide_custom(&node_id, &request_hash, None, ordered_node)
                    } else {
                        tape.decide(&node_id, &request_hash, ordered_node)
                    };
                    debug_assert!(matches!(decision, Decision::Replay(_)));
                    Ok((
                        node_id,
                        request_hash,
                        identity_blocked,
                        legacy_line_order,
                        decision,
                    ))
                },
            )
            .unwrap_or_else(|| Err(unstable_matcher()))?;
        self.note_strict_identity(call, identity_blocked);
        let policy = admission.policy;
        let running = self.build_running(
            call,
            &policy,
            (node_id, request_hash),
            (&decision, identity_blocked, true, false),
        );
        Ok(CallStart {
            running,
            decision,
            policy,
            prepared_input: None,
            identity_blocked,
            legacy_line_order,
        })
    }

    pub(super) fn note_strict_identity(&mut self, call: &HostCall, refused: bool) {
        if refused {
            self.refused_call_names.insert(call.name.clone());
        } else {
            self.ordinary_call_names
                .insert(call.name.clone(), call.kind);
        }
    }

    fn build_running(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        (node_id, request_hash): (String, String),
        flags: (&Decision, bool, bool, bool),
    ) -> Running {
        let (decision, identity_blocked, offline, defer_custom_resume) = flags;
        let node_kind = call.node_kind(identity_blocked);
        script_run_debug!(
            node.id = %node_id,
            node.kind = %node_kind,
            call.hash = %request_hash,
            replayed = (!defer_custom_resume).then_some(matches!(decision, Decision::Replay(_))),
            "host call starting"
        );
        let metadata = match decision {
            _ if identity_blocked => CallMetadata::default(),
            Decision::Replay(line) if offline => line.entry.metadata.clone(),
            _ => self.env.scrub_metadata(&call.metadata, policy),
        };
        let request_hash = match decision {
            Decision::Replay(line) if call.kind == HostKind::Custom => {
                line.entry.request_hash.clone()
            },
            _ => request_hash,
        };
        let call_budget = (!identity_blocked
            && call.kind == HostKind::Agent
            && matches!(decision, Decision::Live))
        .then(|| BudgetScope::for_node(node_id.clone(), Arc::clone(&self.budget)));
        Running {
            node_id,
            node_kind,
            metadata,
            request_hash,
            call_budget,
            pii: policy.pii.is_some(),
            custom_timing: None,
            abort_on_cutoff: None,
        }
    }

    fn decide_replay(
        &mut self,
        call: &HostCall,
        admission: &CallAdmission,
        request_hash: &str,
        ordered_node: Option<&str>,
    ) -> Result<(bool, Decision), ReplayMiss> {
        let Some(tape) = self.replay.as_mut() else {
            return Ok((false, Decision::Live));
        };
        let node_id = admission.node_id.as_str();
        let offline = tape.is_offline();
        let decision = if offline && call.kind == HostKind::Custom {
            tape.decide_custom(node_id, request_hash, None, ordered_node)
        } else {
            tape.decide(node_id, request_hash, ordered_node)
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
            && let Err(failure) = self.env.check_custom_replay_size(call, &line.entry)
        {
            return Err(ReplayMiss {
                node_id: node_id.to_owned(),
                reason: failure.message(),
            });
        }
        Ok((offline, decision))
    }

    pub(in crate::execution::script_run) fn start_node(
        &self,
        running: &Running,
    ) -> impl Future<Output = ()> + Send + use<'a> {
        self.runner.sink.record(Event::NodeStarted {
            run_id: self.run_id.clone(),
            node_id: running.node_id.clone(),
            node_kind: running.node_kind.clone(),
            metadata: running.metadata.clone(),
        })
    }
}
