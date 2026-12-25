//! Pending call queue, node-ID admission claims, and cancel watches.

use std::collections::{BTreeMap, HashMap};

use tokio::task::{AbortHandle, JoinSet};

use super::super::call::{CallAdmission, CallEnv, ResultGuard};
use super::super::{End, QueuedCall, reject_duplicate_call};
use super::limits::RunLimits;
use crate::error::CallAdmissionError;
use crate::events::BudgetKind;
use crate::events::redactor::RedactionSnapshot;
use crate::middleware::ResolvedMiddleware;
use crate::script::{HostCall, HostKind};

pub(in crate::execution::script_run) struct PendingCall {
    pub(in crate::execution::script_run) call: HostCall,
    pub(in crate::execution::script_run) admission: CallAdmission,
    pub(super) cancel_watch: Option<AbortHandle>,
}

impl PendingCall {
    pub(super) fn reject(self, error: &CallAdmissionError) {
        if let Some(watch) = self.cancel_watch {
            watch.abort();
        }
        reject_duplicate_call(self.call, error);
    }
}

pub(super) type StrictAdmission = (Vec<(PendingCall, CallAdmissionError)>, IncomingAdmission);

pub(super) enum IncomingAdmission {
    Accepted(CallAdmission),
    OverBudget(CallAdmission, BudgetKind),
    Duplicate(CallAdmissionError),
    End(End),
}

#[derive(Default)]
pub(in crate::execution::script_run) struct PendingCalls {
    pub(in crate::execution::script_run) by_id: BTreeMap<u64, PendingCall>,
}

impl PendingCalls {
    pub(in crate::execution::script_run) fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    pub(in crate::execution::script_run) fn pop_front(&mut self) -> Option<PendingCall> {
        // Ordered replay reads the FIFO head and never registers a watch.
        let (_, pending) = self.by_id.pop_first()?;
        debug_assert!(pending.cancel_watch.is_none());
        Some(pending)
    }
}

#[derive(Default)]
pub(in crate::execution::script_run) struct CallAdmissions {
    /// A true entry marks a requested identity hidden by a refusal.
    pub(in crate::execution::script_run) claimed: HashMap<String, bool>,
}

impl CallAdmissions {
    pub(super) fn collides(&self, requested: &str, published: &str) -> bool {
        self.claimed.contains_key(requested) || self.claimed.contains_key(published)
    }

    pub(super) fn claim(
        &mut self,
        requested: &str,
        published: &str,
    ) -> Result<(), CallAdmissionError> {
        if self.collides(requested, published) {
            return Err(CallAdmissionError::DuplicateNodeId {
                node_id: published.to_owned(),
            });
        }
        let identity_blocked = requested != published;
        if identity_blocked {
            self.claimed.insert(published.to_owned(), false);
        }
        self.claimed.insert(requested.to_owned(), identity_blocked);
        Ok(())
    }

    pub(super) fn refresh_identity(
        &mut self,
        call: &HostCall,
        admission: &mut CallAdmission,
        identity_blocked: impl FnOnce(&str, &ResolvedMiddleware) -> bool,
    ) -> Result<(), CallAdmissionError> {
        // The shared redactor can gain secrets while a call waits for a slot.
        if !admission.identity_blocked && identity_blocked(&admission.node_id, &admission.policy) {
            self.claim_refusal(admission, call.identity_refusal_id())?;
        }
        Ok(())
    }

    fn claim_refusal(
        &mut self,
        admission: &mut CallAdmission,
        published: String,
    ) -> Result<(), CallAdmissionError> {
        if self.claimed.contains_key(&published) {
            return Err(CallAdmissionError::DuplicateNodeId { node_id: published });
        }
        self.claimed.insert(published.clone(), false);
        *self
            .claimed
            .get_mut(&admission.node_id)
            .expect("claimed on admission") = true;
        admission.node_id = published;
        admission.identity_blocked = true;
        Ok(())
    }
}

/// Owns queued calls, claimed node IDs, and per-call cancel watches.
#[derive(Default)]
pub(in crate::execution::script_run) struct AdmissionQueue {
    /// Admission order also lets a cancel notification remove its own call.
    pub(in crate::execution::script_run) pending: PendingCalls,
    pub(in crate::execution::script_run) claims: CallAdmissions,
    next_call_id: u64,
    pub(super) queued_cancels: JoinSet<u64>,
}

impl AdmissionQueue {
    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.pending.by_id.len()
    }

    pub(super) fn pop_front(&mut self) -> Option<PendingCall> {
        self.pending.pop_front()
    }

    pub(super) fn pop_first(&mut self) -> Option<PendingCall> {
        self.pending.by_id.pop_first().map(|(_, call)| call)
    }

    pub(super) fn remove(&mut self, id: u64) -> Option<PendingCall> {
        self.pending.by_id.remove(&id)
    }

    pub(super) fn enqueue(&mut self, call: HostCall, admission: CallAdmission, watch_cancel: bool) {
        let id = self.next_call_id;
        self.next_call_id += 1;
        // SDK calls can settle without a slot. Keep recorded starts in the tape's order.
        let cancel_watch = if watch_cancel
            && call.kind == HostKind::Agent
            && let Some(signal) = call.controls.cancel.clone()
        {
            Some(self.queued_cancels.spawn(async move {
                signal.cancelled().await;
                id
            }))
        } else {
            None
        };
        self.pending.by_id.insert(
            id,
            PendingCall {
                call,
                admission,
                cancel_watch,
            },
        );
    }

    pub(super) fn reconcile(
        &mut self,
        secrets: &RedactionSnapshot<'_>,
        limits: &mut RunLimits,
    ) -> Vec<(PendingCall, CallAdmissionError)> {
        let rejected: Vec<_> = self
            .pending
            .by_id
            .iter_mut()
            .filter_map(|(&id, pending)| {
                self.claims
                    .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                        ResultGuard::identity_blocked_in_view(
                            &pending.call,
                            id,
                            policy,
                            Some(secrets),
                        )
                    })
                    .err()
                    .map(|error| (id, error))
            })
            .collect();
        rejected
            .into_iter()
            .map(|(id, error)| {
                let pending = self
                    .pending
                    .by_id
                    .remove(&id)
                    .expect("queued until rejected");
                self.refund(&pending, limits);
                (pending, error)
            })
            .collect()
    }

    pub(super) fn refresh(
        &mut self,
        env: &CallEnv,
        mut pending: PendingCall,
        limits: &mut RunLimits,
    ) -> Option<PendingCall> {
        if let Err(error) =
            self.claims
                .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                    env.guard.identity_blocked(&pending.call, id, policy)
                })
        {
            self.refund(&pending, limits);
            pending.reject(&error);
            return None;
        }
        Some(pending)
    }

    fn refund(&mut self, pending: &PendingCall, limits: &mut RunLimits) {
        // A failed remap leaves the queued call holding only its original ID.
        self.claims.claimed.remove(&pending.admission.node_id);
        limits.refund(pending.call.kind);
    }

    pub(super) async fn shutdown_cancels(&mut self) {
        self.queued_cancels.shutdown().await;
    }

    pub(super) fn queued_evidence(&self, env: &CallEnv) -> Vec<QueuedCall> {
        self.pending
            .by_id
            .values()
            .map(|pending| {
                let requested = pending.call.node_id();
                let refusal_id = pending.call.identity_refusal_id();
                let (node_id, hash) = if pending.admission.identity_blocked
                    || env.guard.identity_blocked(
                        &pending.call,
                        &requested,
                        &pending.admission.policy,
                    ) {
                    (
                        refusal_id,
                        env.identity.identity_refusal_hash(&pending.call),
                    )
                } else {
                    let input = env.prepare_agent_input(&pending.call, &pending.admission.policy);
                    (
                        pending.admission.node_id.clone(),
                        env.identity.request_hash(&pending.call, input.as_ref()),
                    )
                };
                QueuedCall::new(&node_id, hash)
            })
            .collect()
    }
}
