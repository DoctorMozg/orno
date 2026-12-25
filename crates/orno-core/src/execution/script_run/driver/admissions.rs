//! Pending call queue, node-ID admission claims, and quota accounting.

use std::collections::{BTreeMap, HashMap};

use tokio::task::{AbortHandle, JoinError};

use super::super::call::{CallAdmission, CallEnv};
use super::super::{End, QueuedCall, reject_duplicate_call};
use super::Driver;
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

impl Driver<'_> {
    pub(super) fn enqueue_admitted_call(&mut self, call: HostCall, admission: CallAdmission) {
        let id = self.next_call_id;
        self.next_call_id += 1;
        // SDK calls can settle without a slot. Keep recorded starts in the tape's order.
        let cancel_watch = if call.kind == HostKind::Agent
            && self.env.recorder.is_none()
            && self.replay.is_none()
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

    pub(super) fn charge_call(&mut self, kind: HostKind) -> Option<BudgetKind> {
        let (count, limit, budget_kind) = match kind {
            HostKind::Agent => (
                &mut self.agent_calls,
                Some(self.max_agent_calls),
                BudgetKind::AgentCalls,
            ),
            HostKind::Cmd | HostKind::Custom => (
                &mut self.cmd_calls,
                self.max_cmd_calls,
                BudgetKind::CmdCalls,
            ),
            HostKind::Worktree => (
                &mut self.worktree_calls,
                Some(self.max_worktrees),
                BudgetKind::Worktrees,
            ),
            // Bounded by the spec's `merge_into` and the run's wall clock.
            HostKind::Merge => return None,
        };
        *count += 1;
        limit.is_some_and(|max| *count > max).then_some(budget_kind)
    }

    pub(super) fn reconcile_pending_admissions(
        &mut self,
        secrets: &RedactionSnapshot<'_>,
    ) -> Vec<(PendingCall, CallAdmissionError)> {
        let rejected: Vec<_> = self
            .pending
            .by_id
            .iter_mut()
            .filter_map(|(&id, pending)| {
                self.admissions
                    .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                        CallEnv::identity_blocked_in_view(&pending.call, id, policy, Some(secrets))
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
                self.refund_pending_call(&pending);
                (pending, error)
            })
            .collect()
    }

    fn refund_pending_call(&mut self, pending: &PendingCall) {
        // A failed remap leaves the queued call holding only its original ID.
        self.admissions.claimed.remove(&pending.admission.node_id);
        match pending.call.kind {
            HostKind::Agent => self.agent_calls -= 1,
            HostKind::Cmd | HostKind::Custom => self.cmd_calls -= 1,
            HostKind::Worktree => self.worktree_calls -= 1,
            HostKind::Merge => {},
        }
    }

    pub(super) async fn settle_queued_cancel(
        &mut self,
        cancelled: Result<u64, JoinError>,
    ) -> Option<End> {
        let id = match cancelled {
            Ok(id) => id,
            Err(error) if error.is_cancelled() => return None,
            Err(error) => {
                return Some(End::Internal(format!(
                    "queued cancel watch failed: {error}"
                )));
            },
        };
        // Taking the FIFO head may have already retired this watch.
        let call = self.pending.by_id.remove(&id)?;
        self.start_call(call).await
    }

    pub(super) fn refresh_pending_call(&mut self, mut pending: PendingCall) -> Option<PendingCall> {
        if let Err(error) =
            self.admissions
                .refresh_identity(&pending.call, &mut pending.admission, |id, policy| {
                    self.env.identity_blocked(&pending.call, id, policy)
                })
        {
            self.refund_pending_call(&pending);
            pending.reject(&error);
            return None;
        }
        Some(pending)
    }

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
}
