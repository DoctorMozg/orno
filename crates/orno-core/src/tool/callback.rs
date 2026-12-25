//! `callback.<name>` tools: functions of the SDK host that runs the pipeline. A call
//! goes out as a [`CallbackCall`] through a [`CallbackHub`] and waits for the host's
//! [`CallbackReply`]; the SDK session carries both over its stdio protocol.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{debug, instrument, warn};

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{RecoverableKind, ToolError};
#[cfg(feature = "script")]
use crate::events::{Event, EventSink};
use crate::pipeline::CallbackToolSpec;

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
struct HubState {
    /// `None` once the hub is closed.
    calls: Option<mpsc::UnboundedSender<CallbackCall>>,
    pending: HashMap<u64, Pending>,
    /// Agent node ids whose calls were cancelled; their callbacks are refused.
    cancelled: HashSet<String>,
    /// Retains the cause of an orderly shutdown while the runner stops its calls.
    cutoff: Option<watch::Sender<Publications>>,
}

#[derive(Debug)]
struct Pending {
    reply: oneshot::Sender<CallbackAnswer>,
    agent_node_id: String,
    /// Set once the session wrote the call's frame to the host.
    sent: bool,
}

type CallbackAnswer = Result<CallbackReply, CallbackFailure>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum CallbackFailure {
    #[error("callback retired because its agent call was cancelled")]
    Retired,
    #[error("the SDK host that serves callback tools disconnected")]
    HostGone,
    #[error("the SDK host that serves callback tools disconnected")]
    CutOff(CutOffCause),
}

/// Held by the SDK session while a terminal frame settles. Releases deferred failure
/// publication once the bridge has drained replies.
#[derive(Debug)]
#[must_use = "dropping the cutoff seals admission and releases accepted callbacks"]
pub struct DispatchCutoff {
    publications: watch::Sender<Publications>,
}

impl DispatchCutoff {
    /// Stops new publications from enrolling while retaining accepted tickets.
    pub fn seal_admission(&self) {
        self.publications
            .send_if_modified(|state| !std::mem::replace(&mut state.admission_closed, true));
    }

    /// Releases accepted callbacks and waits for their publications to settle.
    pub async fn release(self) {
        let mut publications = self.publications.subscribe();
        self.publications
            .send_if_modified(|state| !std::mem::replace(&mut state.released, true));
        drop(publications.wait_for(Publications::settled).await);
    }
}

impl Drop for DispatchCutoff {
    fn drop(&mut self) {
        self.publications.send_if_modified(|state| {
            let changed = !state.admission_closed || !state.released;
            state.admission_closed = true;
            state.released = true;
            changed
        });
    }
}

#[derive(Debug, Default)]
struct Publications {
    released: bool,
    admission_closed: bool,
    active: usize,
}

impl Publications {
    fn settled(&self) -> bool {
        self.released && self.active == 0
    }
}

/// Keeps the SDK bridge open until a classified refusal's root call is settled.
#[cfg(feature = "script")]
pub(crate) struct CutoffPublication {
    publications: watch::Sender<Publications>,
    subagent_failures: Vec<(Arc<dyn EventSink>, Event)>,
}

#[cfg(feature = "script")]
impl CutoffPublication {
    fn enroll(publications: &watch::Sender<Publications>) -> Option<Self> {
        // The zero count after release is also the seal. Issuing a refusal and
        // dropping the last ticket cannot reopen it.
        publications
            .send_if_modified(|state| {
                if state.admission_closed || state.settled() {
                    return false;
                }
                state.active += 1;
                true
            })
            .then(|| Self {
                publications: publications.clone(),
                subagent_failures: Vec::new(),
            })
    }

    /// Publishes descendant failures after release, with the ticket held for the root.
    pub(crate) async fn publish_failures(&mut self) {
        drop(
            self.publications
                .subscribe()
                .wait_for(|state| state.released)
                .await,
        );
        for (sink, event) in std::mem::take(&mut self.subagent_failures) {
            sink.record(event).await;
        }
    }
}

#[cfg(feature = "script")]
impl Drop for CutoffPublication {
    fn drop(&mut self) {
        self.publications.send_modify(|state| state.active -= 1);
    }
}

/// The cause inside the terminal `BrokenPipe` of a callback refused by closed dispatch.
#[derive(thiserror::Error)]
#[error("the SDK host that serves callback tools disconnected")]
pub(crate) struct CutOffCause {
    #[cfg(feature = "script")]
    publication: Option<CutoffPublication>,
    #[cfg(feature = "script")]
    subagent_failures: Vec<(Arc<dyn EventSink>, Event)>,
}

impl std::fmt::Debug for CutOffCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CutOffCause")
            .finish_non_exhaustive()
    }
}

impl CutOffCause {
    fn new(publications: &watch::Sender<Publications>) -> Self {
        #[cfg(not(feature = "script"))]
        let _ = publications;
        Self {
            #[cfg(feature = "script")]
            publication: CutoffPublication::enroll(publications),
            #[cfg(feature = "script")]
            subagent_failures: Vec::new(),
        }
    }

    /// The cutoff cause carried by a tool invocation error's `source`, if any.
    pub(crate) fn of<'a>(source: &'a (dyn std::error::Error + 'static)) -> Option<&'a Self> {
        source
            .downcast_ref::<std::io::Error>()?
            .get_ref()?
            .downcast_ref::<Self>()
    }

    #[cfg(feature = "script")]
    pub(crate) fn of_mut<'a>(
        source: &'a mut (dyn std::error::Error + 'static),
    ) -> Option<&'a mut Self> {
        source
            .downcast_mut::<std::io::Error>()?
            .get_mut()?
            .downcast_mut::<Self>()
    }

    #[cfg(feature = "script")]
    pub(crate) fn push_subagent_failure(&mut self, sink: Arc<dyn EventSink>, event: Event) {
        self.subagent_failures.push((sink, event));
    }

    #[cfg(feature = "script")]
    pub(crate) fn take_publication(&mut self) -> Option<CutoffPublication> {
        let mut publication = self.publication.take()?;
        publication.subagent_failures = std::mem::take(&mut self.subagent_failures);
        Some(publication)
    }

    #[cfg(feature = "script")]
    pub(crate) fn take_subagent_failures(&mut self) -> Vec<(Arc<dyn EventSink>, Event)> {
        std::mem::take(&mut self.subagent_failures)
    }

    #[cfg(all(test, feature = "script"))]
    pub(crate) fn defer_publication(&mut self) -> impl Future<Output = CutoffPublication> + use<> {
        let publication = self.take_publication();
        async move {
            let Some(mut publication) = publication else {
                // A refusal after the seal belongs to run teardown.
                return std::future::pending().await;
            };
            publication.publish_failures().await;
            publication
        }
    }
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
            debug!(callback.id = id, "ignoring a reply to no pending callback");
            return;
        };
        if waiting.reply.send(Ok(reply)).is_err() {
            debug!(callback.id = id, "the callback caller stopped waiting");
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
            warn!(pending = dropped, "callback hub closed with calls pending");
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
        debug!(unsent = unsent.len(), sent, "callback dispatch closed");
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
            warn!(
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
        debug!(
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
    fn send(
        &self,
        mut call: CallbackCall,
    ) -> Result<(u64, oneshot::Receiver<CallbackAnswer>), CallbackFailure> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        call.id = id;
        let (reply, waiting) = oneshot::channel();
        let mut state = self.lock();
        if state.cancelled.contains(&call.agent_node_id) {
            debug!(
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

    fn lock(&self) -> MutexGuard<'_, HubState> {
        // No code panics while holding the lock, so a poisoned state is still consistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes a call's pending entry however its `invoke` ends, including when the future is
/// dropped mid-call; the host function itself keeps running.
struct PendingGuard<'a> {
    hub: &'a CallbackHub,
    id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.hub.forget(self.id);
    }
}

/// A declared callback tool as the agent tool `callback.<name>`.
pub struct CallbackToolHandler {
    tool_name: String,
    bare_name: String,
    description: String,
    input_schema: Value,
    effect: ToolEffect,
    timeout: Option<Duration>,
    hub: Arc<CallbackHub>,
}

impl CallbackToolHandler {
    /// The tool `callback.<name>` for `spec`, calling the host through `hub`.
    #[must_use = "a handler does nothing until it is registered on an agent"]
    pub fn new(name: &str, spec: &CallbackToolSpec, hub: Arc<CallbackHub>) -> Self {
        Self {
            tool_name: format!("callback.{name}"),
            bare_name: name.to_string(),
            description: spec.description.clone(),
            input_schema: spec.input_schema.clone(),
            effect: spec.effect.into(),
            timeout: spec.timeout_secs.map(Duration::from_secs),
            hub,
        }
    }

    fn recoverable(&self, kind: RecoverableKind, message: String) -> ToolError {
        ToolError::Recoverable {
            name: self.tool_name.clone(),
            kind,
            message,
        }
    }

    fn hub_failure(&self, failure: CallbackFailure) -> ToolError {
        let source: Box<dyn std::error::Error + Send + Sync> = match failure {
            CallbackFailure::Retired => Box::new(failure),
            CallbackFailure::HostGone => {
                warn!(tool.name = %self.tool_name, "callback host is gone");
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    failure.to_string(),
                ))
            },
            CallbackFailure::CutOff(cutoff) => {
                warn!(tool.name = %self.tool_name, "callback host is gone");
                Box::new(std::io::Error::new(std::io::ErrorKind::BrokenPipe, cutoff))
            },
        };
        ToolError::Invocation {
            name: self.tool_name.clone(),
            source,
        }
    }
}

/// A JSON string as its text, anything else as compact JSON.
fn content_text(content: Value) -> String {
    match content {
        Value::String(text) => text,
        other => other.to_string(),
    }
}

#[async_trait]
impl ToolHandler for CallbackToolHandler {
    fn name(&self) -> &str {
        &self.tool_name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn schema(&self) -> Value {
        self.input_schema.clone()
    }

    fn effect(&self) -> ToolEffect {
        self.effect
    }

    #[instrument(
        name = "invoke",
        skip(self, inv, args),
        fields(tool.name = %self.tool_name, node.id = %inv.node_id, tool.call_id = %inv.call_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        if !args.is_object() {
            return Err(ToolError::InvalidArgs {
                name: self.tool_name.clone(),
                message: "arguments must be a JSON object".to_string(),
            });
        }
        let limit = inv.effective_timeout(&self.tool_name, self.timeout)?;
        let call = CallbackCall {
            id: 0,
            tool: self.bare_name.clone(),
            args,
            agent_node_id: inv.node_id.to_string(),
        };
        let (id, waiting) = self
            .hub
            .send(call)
            .map_err(|error| self.hub_failure(error))?;
        let _pending = PendingGuard { hub: &self.hub, id };
        debug!(
            callback.id = id,
            timeout_ms = limit.map(|limit| limit.as_millis()),
            "callback tool sent to the host"
        );
        let answer = match limit {
            Some(limit) => {
                let Ok(answer) = tokio::time::timeout(limit, waiting).await else {
                    debug!(callback.id = id, "callback tool timed out");
                    return Err(self.recoverable(
                        RecoverableKind::Timeout,
                        format!("`{}` timed out after {limit:.1?}", self.tool_name),
                    ));
                };
                answer
            },
            None => waiting.await,
        };
        let reply = answer
            .unwrap_or(Err(CallbackFailure::HostGone))
            .map_err(|error| self.hub_failure(error))?;
        if reply.ok {
            return Ok(content_text(reply.content));
        }
        debug!(callback.id = id, "callback tool reported a failure");
        Err(self.recoverable(RecoverableKind::ToolReported, content_text(reply.content)))
    }
}

/// One handler per declared callback tool, in map order, all calling the host through `hub`.
#[must_use]
pub fn callback_tool_handlers(
    tools: &BTreeMap<String, CallbackToolSpec>,
    hub: &Arc<CallbackHub>,
) -> Vec<Arc<dyn ToolHandler>> {
    tools
        .iter()
        .map(|(name, spec)| {
            Arc::new(CallbackToolHandler::new(name, spec, Arc::clone(hub))) as Arc<dyn ToolHandler>
        })
        .collect()
}

#[cfg(test)]
mod tests;
