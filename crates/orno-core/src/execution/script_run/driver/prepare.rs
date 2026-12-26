//! Call preparation, replay decision lookup, and `NodeStarted` emission.

use std::future::Future;
use std::sync::Arc;

use super::super::call::CallAdmission;
use super::super::tape::Decision;
use super::super::{ReplayMiss, Running};
use super::dispatch::CallStart;
use super::replay::{StartTarget, StrictDecision};
use super::{Driver, ReplayCursor};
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
    pub(super) fn prepare_call(
        &mut self,
        call: &HostCall,
        mut admission: CallAdmission,
        ordered_node: &str,
    ) -> Result<CallStart, ReplayMiss> {
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayCursor::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, Some(ordered_node));
        }
        self.admissions
            .claims
            .refresh_identity(call, &mut admission, |id, policy| {
                self.env.guard.identity_blocked(call, id, policy)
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
            .is_some_and(ReplayCursor::has_after_script_queue)
        {
            return self.prepare_strict_start(call, admission, ordered_node);
        }
        let prepared_input = (!admission.identity_blocked)
            .then(|| self.env.prepare_agent_input(call, &admission.policy))
            .flatten();
        let request_hash = if admission.identity_blocked {
            self.env.identity.identity_refusal_hash(call)
        } else {
            self.env
                .identity
                .request_hash(call, prepared_input.as_ref())
        };
        let defer_custom_resume = call.kind == HostKind::Custom
            && !admission.identity_blocked
            && self
                .replay
                .as_ref()
                .is_some_and(ReplayCursor::resumes_calls);
        let (offline, decision) = if defer_custom_resume {
            (false, Decision::Live)
        } else if let Some(replay) = &mut self.replay {
            replay.decide_start(
                &self.env,
                call,
                StartTarget {
                    node_id: &admission.node_id,
                    request_hash: &request_hash,
                    ordered_node,
                },
            )?
        } else {
            (false, Decision::Live)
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
        let StrictDecision {
            node_id,
            request_hash,
            identity_blocked,
            legacy_line_order,
            decision,
        } = self
            .replay
            .as_mut()
            .expect("strict replay")
            .prepare_strict_decision(&self.env, call, &admission.policy, ordered_node)?;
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
            _ => self.env.guard.scrub_metadata(&call.metadata, policy),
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

    pub(super) fn start_node(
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
