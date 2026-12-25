//! Callback call/reply routing hub and pending-call lifecycle state.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch};

use super::cutoff::{CutOffCause, DispatchCutoff, Publications};

/// One callback tool call on its way to the host.
#[derive(Debug, Clone, PartialEq)]
pub struct CallbackCall {
    /// Pairs the host's reply with this call; unique per hub.
    pub id: u64,
    /// The bare tool name, `lookup` for `callback.lookup`.
    pub tool: String,
    /// The model's arguments, always a JSON object.
    pub args: Value,
    /// Node id of the agent call that made the tool call.
    pub agent_node_id: String,
}

/// The host's answer to one [`CallbackCall`].
#[derive(Debug, Clone, PartialEq)]
pub struct CallbackReply {
    /// False when the host function failed; `content` then describes the failure.
    pub ok: bool,
    /// The function's result, or its failure text.
    pub content: Value,
}

/// Routes callback calls to the host and replies back to the waiting handler.
/// Shared by every callback handler of a run and by the session that talks to the host.
#[derive(Debug)]
pub struct CallbackHub {
    next_id: AtomicU64,
    state: Mutex<HubState>,
}

#[derive(Debug)]
pub(super) struct HubState {
    /// `None` once the hub is closed.
    calls: Option<mpsc::UnboundedSender<CallbackCall>>,
    pub(super) pending: HashMap<u64, Pending>,
    /// Agent node ids whose calls were cancelled; their callbacks are refused.
    cancelled: HashSet<String>,
    /// Retains the cause of an orderly shutdown while the runner stops its calls.
    cutoff: Option<watch::Sender<Publications>>,
}

#[derive(Debug)]
pub(super) struct Pending {
    reply: oneshot::Sender<CallbackAnswer>,
    agent_node_id: String,
    /// Set once the session wrote the call's frame to the host.
    sent: bool,
}

pub(super) type CallbackAnswer = Result<CallbackReply, CallbackFailure>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum CallbackFailure {
    #[error("callback retired because its agent call was cancelled")]
    Retired,
    #[error("the SDK host that serves callback tools disconnected")]
    HostGone,
    #[error("the SDK host that serves callback tools disconnected")]
    CutOff(CutOffCause),
}

impl CallbackHub {
    /// A hub and the receiver of the calls it sends to the host.
    #[must_use]
    pub fn new() -> (Arc<Self>, mpsc::UnboundedReceiver<CallbackCall>) {
        let (calls, receiver) = mpsc::unbounded_channel();
        let hub = Self {
            next_id: AtomicU64::new(1),
            state: Mutex::new(HubState {
                calls: Some(calls),
                pending: HashMap::new(),
                cancelled: HashSet::new(),
                cutoff: None,
            }),
        };
        (Arc::new(hub), receiver)
    }

    /// Hands `reply` to the call with `id`. A late or unknown id is ignored: its caller
    /// already timed out.
    pub fn resolve(&self, id: u64, reply: CallbackReply) {
        let Some(waiting) = self.lock().pending.remove(&id) else {
            tracing::event!(
                target: "orno_core::tool::callback",
                tracing::Level::DEBUG,
                callback.id = id,
                "ignoring a reply to no pending callback"
            );
            return;
        };
        if waiting.reply.send(Ok(reply)).is_err() {
            tracing::event!(
                target: "orno_core::tool::callback",
                tracing::Level::DEBUG,
                callback.id = id,
                "the callback caller stopped waiting"
            );
        }
    }

    /// Fails pending calls and refuses new ones, preserving an existing terminal cutoff.
    /// Cancelled agent calls stay retired.
    pub fn close(&self) {
        let mut state = self.lock();
        if state.cutoff.is_some() {
            drop(state);
            self.finish_dispatch();
            return;
        }
        state.calls = None;
        let dropped = state.pending.len();
        state.pending.clear();
        if dropped > 0 {
            tracing::warn!(
                target: "orno_core::tool::callback",
                pending = dropped,
                "callback hub closed with calls pending"
            );
        }
    }

    /// Refuses later calls and fails pending ones not yet sent to the host. Sent ones keep
    /// waiting until [`finish_dispatch`](Self::finish_dispatch), so the run ends them in order.
    pub fn close_dispatch(&self) -> DispatchCutoff {
        let (publications, _) = watch::channel(Publications::default());
        let (unsent, sent): (Vec<_>, usize) = {
            let mut state = self.lock();
            state.calls = None;
            state.cutoff = Some(publications.clone());
            let unsent = state
                .pending
                .extract_if(|_, pending| !pending.sent)
                .map(|(_, pending)| (pending.reply, CutOffCause::new(&publications)))
                .collect();
            (unsent, state.pending.len())
        };
        tracing::debug!(
            target: "orno_core::tool::callback",
            unsent = unsent.len(),
            sent,
            "callback dispatch closed"
        );
        for (reply, cause) in unsent {
            drop(reply.send(Err(CallbackFailure::CutOff(cause))));
        }
        DispatchCutoff { publications }
    }

    /// Ends callbacks still awaiting host replies and retains the terminal cutoff.
    pub fn finish_dispatch(&self) {
        let pending: Vec<_> = {
            let mut state = self.lock();
            let HubState {
                cutoff, pending, ..
            } = &mut *state;
            let Some(publications) = cutoff else { return };
            pending
                .drain()
                .map(|(_, pending)| (pending.reply, CutOffCause::new(publications)))
                .collect()
        };
        if !pending.is_empty() {
            tracing::warn!(
                target: "orno_core::tool::callback",
                pending = pending.len(),
                "callback hub closed with calls pending"
            );
        }
        for (reply, cause) in pending {
            drop(reply.send(Err(CallbackFailure::CutOff(cause))));
        }
    }

    /// Records that the frame of the pending call `id` was written to the host.
    pub fn mark_sent(&self, id: u64) {
        if let Some(pending) = self.lock().pending.get_mut(&id) {
            pending.sent = true;
        }
    }

    /// Attempts the first unbuffered, nonblocking write while the callback can still be sent.
    /// Returns `None` if retired and records dispatch only when the write accepts bytes.
    pub fn try_start_frame(
        &self,
        id: u64,
        write: impl FnOnce() -> std::io::Result<usize>,
    ) -> std::io::Result<Option<usize>> {
        let mut state = self.lock();
        let Some(pending) = state.pending.get_mut(&id) else {
            return Ok(None);
        };
        let written = write()?;
        pending.sent |= written > 0;
        Ok(Some(written))
    }

    /// Retires pending callbacks for the cancelled agent call and refuses its later callbacks.
    pub fn cancel_node(&self, agent_node_id: &str) {
        let retired: Vec<_> = {
            let mut state = self.lock();
            state.cancelled.insert(agent_node_id.to_string());
            state
                .pending
                .extract_if(|_, pending| pending.agent_node_id == agent_node_id)
                .map(|(_, pending)| pending.reply)
                .collect()
        };
        // Node ids can carry identities the privacy policy blocks, so only the count is logged.
        tracing::debug!(
            target: "orno_core::tool::callback",
            retired = retired.len(),
            "callback calls of a cancelled agent call dropped"
        );
        for reply in retired {
            drop(reply.send(Err(CallbackFailure::Retired)));
        }
    }

    /// Whether the call `id` still waits for the host's reply.
    #[must_use]
    pub fn is_pending(&self, id: u64) -> bool {
        self.lock().pending.contains_key(&id)
    }

    /// Registers `call` and sends it while its agent call and the hub are open.
    pub(super) fn send(
        &self,
        mut call: CallbackCall,
    ) -> Result<(u64, oneshot::Receiver<CallbackAnswer>), CallbackFailure> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        call.id = id;
        let (reply, waiting) = oneshot::channel();
        let mut state = self.lock();
        if state.cancelled.contains(&call.agent_node_id) {
            tracing::event!(
                target: "orno_core::tool::callback",
                tracing::Level::DEBUG,
                callback.id = id,
                "callback of a cancelled agent call refused"
            );
            return Err(CallbackFailure::Retired);
        }
        let agent_node_id = call.agent_node_id.clone();
        let Some(calls) = state.calls.as_ref() else {
            return Err(state
                .cutoff
                .as_ref()
                .map_or(CallbackFailure::HostGone, |publications| {
                    CallbackFailure::CutOff(CutOffCause::new(publications))
                }));
        };
        if calls.send(call).is_err() {
            state.calls = None;
            return Err(CallbackFailure::HostGone);
        }
        state.pending.insert(
            id,
            Pending {
                reply,
                agent_node_id,
                sent: false,
            },
        );
        Ok((id, waiting))
    }

    fn forget(&self, id: u64) {
        self.lock().pending.remove(&id);
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, HubState> {
        // No code panics while holding the lock, so a poisoned state is still consistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes a call's pending entry however its `invoke` ends, including when the future is
/// dropped mid-call; the host function itself keeps running.
pub(super) struct PendingGuard<'a> {
    pub(super) hub: &'a CallbackHub,
    pub(super) id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.hub.forget(self.id);
    }
}
