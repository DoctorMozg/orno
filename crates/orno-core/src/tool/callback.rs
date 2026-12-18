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
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Instant;

    use rstest::rstest;
    use serde_json::{Value, json};

    use super::{
        CallbackCall, CallbackFailure, CallbackHub, CallbackReply, CallbackToolHandler,
        callback_tool_handlers,
    };
    use crate::error::{RecoverableKind, ToolError};
    use crate::pipeline::CallbackToolSpec;
    use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};

    fn spec(effect: &str, timeout_secs: Option<u64>) -> CallbackToolSpec {
        let mut value = json!({
            "description": "Look a user up by name.",
            "input_schema": {
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "required": ["q"],
            },
            "effect": effect,
        });
        if let Some(secs) = timeout_secs {
            value["timeout_secs"] = json!(secs);
        }
        serde_json::from_value(value).expect("literal callback tool spec")
    }

    fn lookup(timeout_secs: Option<u64>) -> (CallbackToolHandler, Arc<CallbackHub>, CallbackRx) {
        let (hub, rx) = CallbackHub::new();
        let handler =
            CallbackToolHandler::new("lookup", &spec("read_only", timeout_secs), Arc::clone(&hub));
        (handler, hub, rx)
    }

    type CallbackRx = tokio::sync::mpsc::UnboundedReceiver<CallbackCall>;

    fn invocation() -> ToolInvocation<'static> {
        ToolInvocation {
            node_id: "helper#1",
            ..ToolInvocation::for_test("c1")
        }
    }

    /// Invokes `handler` while a fake host answers the first call with `reply`.
    async fn answered(
        handler: &CallbackToolHandler,
        hub: &CallbackHub,
        rx: &mut CallbackRx,
        args: Value,
        reply: CallbackReply,
    ) -> (Result<String, ToolError>, CallbackCall) {
        let host = async {
            let call = rx.recv().await.expect("the handler sent a call");
            hub.resolve(call.id, reply);
            call
        };
        tokio::join!(handler.invoke(invocation(), args), host)
    }

    #[test]
    fn callback_handler_exposes_name_description_and_input_schema() {
        let (handler, _hub, _rx) = lookup(None);

        assert_eq!(handler.name(), "callback.lookup");
        assert_eq!(handler.description(), "Look a user up by name.");
        assert_eq!(
            handler.schema(),
            spec("read_only", None).input_schema,
            "the model sees the declared input_schema"
        );
    }

    #[rstest]
    #[case::read_only("read_only", ToolEffect::ReadOnly)]
    #[case::network("network", ToolEffect::Network)]
    #[case::mutations("mutations", ToolEffect::Mutations)]
    #[case::both("mutations_and_network", ToolEffect::MutationsAndNetwork)]
    fn callback_effect_is_the_declared_effect(
        #[case] declared: &str,
        #[case] expected: ToolEffect,
    ) {
        let (hub, _rx) = CallbackHub::new();
        let handler = CallbackToolHandler::new("lookup", &spec(declared, None), hub);

        assert_eq!(handler.effect(), expected);
    }

    #[tokio::test]
    async fn callback_string_content_is_returned_verbatim() {
        let (handler, hub, mut rx) = lookup(None);
        let reply = CallbackReply {
            ok: true,
            content: json!("ada: admin since 2019"),
        };

        let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

        assert_eq!(result.expect("ok reply"), "ada: admin since 2019");
    }

    #[tokio::test]
    async fn callback_non_string_content_is_compact_json() {
        let (handler, hub, mut rx) = lookup(None);
        let reply = CallbackReply {
            ok: true,
            content: json!({ "answer": 42, "tags": ["x", "y"] }),
        };

        let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

        assert_eq!(
            result.expect("ok reply"),
            r#"{"answer":42,"tags":["x","y"]}"#
        );
    }

    #[tokio::test]
    async fn callback_call_carries_the_bare_name_args_and_agent_node_id() {
        let (handler, hub, mut rx) = lookup(None);
        let reply = CallbackReply {
            ok: true,
            content: json!("x"),
        };

        let (_, call) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

        assert_eq!(call.tool, "lookup");
        assert_eq!(call.args, json!({ "q": "ada" }));
        assert_eq!(call.agent_node_id, "helper#1");
    }

    #[tokio::test]
    async fn callback_ok_false_is_a_recoverable_tool_reported_error() {
        let (handler, hub, mut rx) = lookup(None);
        let reply = CallbackReply {
            ok: false,
            content: json!("LookupError: no user named ada"),
        };

        let (result, _) = answered(&handler, &hub, &mut rx, json!({ "q": "ada" }), reply).await;

        match result {
            Err(ToolError::Recoverable {
                kind: RecoverableKind::ToolReported,
                message,
                ..
            }) => assert!(message.contains("no user named ada"), "{message}"),
            other => panic!("expected a recoverable ToolReported error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn callback_past_timeout_is_recoverable_and_a_late_reply_is_ignored() {
        let (handler, hub, mut rx) = lookup(Some(1));

        let started = Instant::now();
        let (result, first) =
            tokio::join!(handler.invoke(invocation(), json!({ "q": "a" })), async {
                rx.recv().await.expect("the handler sent a call")
            });

        assert!(
            matches!(
                result,
                Err(ToolError::Recoverable {
                    kind: RecoverableKind::Timeout,
                    ..
                })
            ),
            "{result:?}"
        );
        assert!(started.elapsed().as_secs() < 5, "the 1 s timeout held");
        hub.resolve(
            first.id,
            CallbackReply {
                ok: true,
                content: json!("late"),
            },
        );
        let fresh = CallbackReply {
            ok: true,
            content: json!("fresh"),
        };
        let (second, call) = answered(&handler, &hub, &mut rx, json!({ "q": "b" }), fresh).await;
        assert_ne!(call.id, first.id, "each call gets its own id");
        assert_eq!(second.expect("the next call still works"), "fresh");
    }

    #[tokio::test]
    async fn callback_after_the_agent_deadline_times_out_without_a_call() {
        let (handler, _hub, mut rx) = lookup(None);
        let inv = ToolInvocation {
            deadline: Some(Instant::now()),
            ..invocation()
        };

        let result = handler.invoke(inv, json!({ "q": "a" })).await;

        assert!(
            matches!(
                result,
                Err(ToolError::Recoverable {
                    kind: RecoverableKind::Timeout,
                    ..
                })
            ),
            "{result:?}"
        );
        assert!(rx.try_recv().is_err(), "no call reaches the host");
    }

    #[tokio::test]
    async fn callback_on_a_closed_hub_is_a_terminal_invocation_error() {
        let (handler, hub, _rx) = lookup(None);
        hub.close();

        let result = handler.invoke(invocation(), json!({ "q": "a" })).await;

        assert!(
            matches!(result, Err(ToolError::Invocation { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn callback_pending_when_the_host_goes_away_is_a_terminal_invocation_error() {
        let (handler, hub, mut rx) = lookup(None);

        let (result, ()) = tokio::join!(handler.invoke(invocation(), json!({ "q": "a" })), async {
            rx.recv().await.expect("the handler sent a call");
            hub.close();
        });

        let Err(ToolError::Invocation { source, .. }) = result else {
            panic!("expected host disconnect, got {result:?}");
        };
        assert!(super::CutOffCause::of(source.as_ref()).is_none());
    }

    #[tokio::test]
    async fn session_close_preserves_a_sealed_cutoff() {
        let (handler, hub, mut rx) = lookup(None);
        hub.close_dispatch().release().await;
        hub.close();

        let result = handler.invoke(invocation(), json!({"q": "late"})).await;
        let Err(ToolError::Invocation { source, .. }) = result else {
            panic!("expected a terminal refusal, got {result:?}");
        };
        let cause = super::CutOffCause::of(source.as_ref()).expect("typed cutoff after close");
        #[cfg(feature = "script")]
        assert!(cause.publication.is_none(), "close must preserve the seal");
        #[cfg(not(feature = "script"))]
        let _ = cause;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn session_close_refuses_a_sent_callback_after_interrupted_settlement() {
        let (handler, hub, mut rx) = lookup(None);
        let (result, ()) =
            tokio::join!(handler.invoke(invocation(), json!({"q": "held"})), async {
                let call = rx.recv().await.expect("the handler sent a call");
                hub.mark_sent(call.id);
                drop(hub.close_dispatch());
                hub.close();
            });

        let Err(ToolError::Invocation { source, .. }) = result else {
            panic!("expected a terminal refusal, got {result:?}");
        };
        assert!(super::CutOffCause::of(source.as_ref()).is_some());
    }

    #[cfg(feature = "script")]
    #[tokio::test]
    async fn dropping_cutoff_seals_enrollment_with_an_active_ticket() {
        let (handler, hub, _rx) = lookup(None);
        let cutoff = hub.close_dispatch();
        let accepted = handler.invoke(invocation(), json!({"q": "accepted"})).await;
        let Err(ToolError::Invocation { source, .. }) = &accepted else {
            panic!("expected a terminal refusal, got {accepted:?}");
        };
        assert!(
            super::CutOffCause::of(source.as_ref())
                .unwrap()
                .publication
                .is_some()
        );

        assert!(
            tokio::time::timeout_at(tokio::time::Instant::now(), cutoff.release())
                .await
                .is_err(),
            "the held ticket outlives the publication deadline"
        );
        let late = handler.invoke(invocation(), json!({"q": "late"})).await;
        let Err(ToolError::Invocation { source, .. }) = late else {
            panic!("expected a terminal refusal, got {late:?}");
        };
        assert!(
            super::CutOffCause::of(source.as_ref())
                .unwrap()
                .publication
                .is_none()
        );
        drop(accepted);
    }

    #[cfg(feature = "script")]
    #[tokio::test]
    async fn cutoff_waits_for_a_refusal_before_its_publisher_is_polled() {
        let (handler, hub, _rx) = lookup(None);
        let cutoff = hub.close_dispatch();
        let first = handler.invoke(invocation(), json!({"q": "first"})).await;
        let Err(ToolError::Invocation { mut source, .. }) = first else {
            panic!("expected a terminal refusal, got {first:?}");
        };
        let first = super::CutOffCause::of_mut(source.as_mut()).expect("typed cutoff");
        let mut release = std::pin::pin!(cutoff.release());
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(release.as_mut().poll(cx).is_pending())
            })
            .await,
            "the barrier must account for an issued refusal before publication begins"
        );
        drop(first.defer_publication().await);
        release.await;
    }

    #[cfg(feature = "script")]
    #[tokio::test]
    async fn cutoff_enrolls_a_late_refusal_while_a_child_event_waits_for_capacity() {
        use std::task::{Context, Poll, Waker};
        use tokio::sync::Semaphore;

        use crate::events::{Event, EventSink};

        struct BackpressuredSink(Semaphore);

        #[async_trait::async_trait]
        impl EventSink for BackpressuredSink {
            async fn record(&self, _event: Event) {
                self.0.acquire().await.expect("event slot").forget();
            }
        }

        let (hub, _rx) = CallbackHub::new();
        let cutoff = hub.close_dispatch();
        let refuse = |node: &str| {
            let result = hub.send(CallbackCall {
                id: 0,
                tool: "lookup".to_owned(),
                args: json!({}),
                agent_node_id: node.to_owned(),
            });
            let Err(CallbackFailure::CutOff(cause)) = result else {
                panic!("expected typed cutoff for {node}, got {result:?}");
            };
            cause
        };
        let mut first = refuse("first#1");
        hub.finish_dispatch();

        let sink = Arc::new(BackpressuredSink(Semaphore::new(0)));
        first.push_subagent_failure(
            Arc::<BackpressuredSink>::clone(&sink),
            Event::SubagentFailed {
                run_id: "run_test".to_owned(),
                parent_node_id: "first#1".to_owned(),
                child_agent: "child".to_owned(),
                depth: 1,
                error: "callback closed".to_owned(),
            },
        );
        let mut cx = Context::from_waker(Waker::noop());
        let mut barrier = std::pin::pin!(cutoff.release());
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        let mut first_publisher = std::pin::pin!(first.defer_publication());
        assert!(first_publisher.as_mut().poll(&mut cx).is_pending());

        let mut late = refuse("late#1");
        sink.0.add_permits(1);
        let Poll::Ready(first_root) = first_publisher.as_mut().poll(&mut cx) else {
            panic!("child publication should finish when capacity is available");
        };
        drop(first_root);
        assert!(barrier.as_mut().poll(&mut cx).is_pending());

        let mut late_publisher = std::pin::pin!(late.defer_publication());
        let Poll::Ready(late_root) = late_publisher.as_mut().poll(&mut cx) else {
            panic!("the late refusal can publish after release");
        };
        assert!(barrier.as_mut().poll(&mut cx).is_pending());
        drop(late_root);
        assert!(barrier.as_mut().poll(&mut cx).is_ready());

        let mut after_seal = refuse("sealed#1");
        let mut sealed_publisher = std::pin::pin!(after_seal.defer_publication());
        assert!(sealed_publisher.as_mut().poll(&mut cx).is_pending());
    }

    #[tokio::test]
    async fn callback_dropped_invoke_clears_its_pending_entry() {
        let (handler, hub, mut rx) = lookup(None);
        // async_trait boxes the future, so dropping it drops the in-flight call.
        let mut invoke = handler.invoke(invocation(), json!({ "q": "a" }));

        let call = tokio::select! {
            result = &mut invoke => panic!("no reply was sent, yet invoke finished: {result:?}"),
            call = rx.recv() => call.expect("the handler sent a call"),
        };
        assert!(
            hub.lock().pending.contains_key(&call.id),
            "the in-flight call is pending"
        );

        drop(invoke);

        assert!(
            hub.lock().pending.is_empty(),
            "a cancelled call leaves no pending entry"
        );
    }

    #[rstest]
    #[case::string(json!("ada"))]
    #[case::array(json!(["ada"]))]
    #[case::null(Value::Null)]
    #[tokio::test]
    async fn callback_non_object_args_are_invalid(#[case] args: Value) {
        let (handler, _hub, mut rx) = lookup(None);

        let result = handler.invoke(invocation(), args).await;

        assert!(
            matches!(result, Err(ToolError::InvalidArgs { .. })),
            "{result:?}"
        );
        assert!(rx.try_recv().is_err(), "no call reaches the host");
    }

    fn call_from(node: &str) -> CallbackCall {
        CallbackCall {
            id: 0,
            tool: "lookup".to_string(),
            args: json!({ "q": "ada" }),
            agent_node_id: node.to_string(),
        }
    }

    #[test]
    fn cancel_node_drops_a_queued_call_of_that_node() {
        let (hub, mut rx) = CallbackHub::new();
        let (id, mut waiting) = hub.send(call_from("helper#1")).expect("an open hub");

        hub.cancel_node("helper#1");

        assert!(!hub.is_pending(id), "the cancelled call is still pending");
        assert!(
            matches!(waiting.try_recv(), Ok(Err(CallbackFailure::Retired))),
            "the waiter must see cancellation retirement"
        );
        // Still queued for the bridge, which must now skip it.
        assert_eq!(rx.try_recv().expect("the call was queued").id, id);
    }

    #[test]
    fn cancel_node_refuses_later_calls_of_that_node() {
        let (hub, mut rx) = CallbackHub::new();
        hub.cancel_node("helper#1");

        assert!(matches!(
            hub.send(call_from("helper#1")),
            Err(CallbackFailure::Retired)
        ));
        assert!(rx.try_recv().is_err(), "a refused call reached the host");
    }

    #[test]
    fn cancel_node_leaves_other_nodes_calls_pending_and_callable() {
        let (hub, _rx) = CallbackHub::new();
        let (_, _cancelled) = hub.send(call_from("helper#1")).expect("an open hub");
        let (other, _other_waiting) = hub.send(call_from("helper#2")).expect("an open hub");

        hub.cancel_node("helper#1");

        assert!(hub.is_pending(other), "another node's call was dropped");
        assert!(
            hub.send(call_from("helper#2")).is_ok(),
            "another node's later call was refused"
        );
    }

    #[test]
    fn a_reply_to_a_call_dropped_by_cancel_node_is_ignored() {
        let (hub, _rx) = CallbackHub::new();
        let (dropped, _waiting) = hub.send(call_from("helper#1")).expect("an open hub");
        let (other, mut other_waiting) = hub.send(call_from("helper#2")).expect("an open hub");
        hub.cancel_node("helper#1");

        hub.resolve(
            dropped,
            CallbackReply {
                ok: true,
                content: json!("late"),
            },
        );

        assert!(!hub.is_pending(dropped));
        assert!(
            hub.is_pending(other),
            "the stray reply disturbed another call"
        );
        assert!(
            other_waiting.try_recv().is_err(),
            "the stray reply went elsewhere"
        );
    }

    #[test]
    fn callback_tool_handlers_builds_one_handler_per_declared_tool() {
        let (hub, _rx) = CallbackHub::new();
        let tools = BTreeMap::from([
            ("lookup".to_string(), spec("read_only", None)),
            ("notify".to_string(), spec("network", Some(5))),
        ]);

        let handlers = callback_tool_handlers(&tools, &hub);

        let names: Vec<&str> = handlers.iter().map(|handler| handler.name()).collect();
        assert_eq!(names, ["callback.lookup", "callback.notify"]);
        assert_eq!(handlers[1].effect(), ToolEffect::Network);
    }
}
