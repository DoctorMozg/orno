//! Private stdio protocol between SDK clients and the Rust runner.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::agent::{CancelHandle, cancel_pair};
use orno_core::error::ScriptError;
use orno_core::events::{CallMetadata, StreamingSink};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::node::CallControls;
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Number, Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::{RunFlags, max_parallel_calls};

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

/// Optional features of this protocol version, announced in the `ready` frame.
const CAPABILITIES: [&str; 1] = ["cancel"];

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    incoming: mpsc::Receiver<Result<Incoming>>,
    callbacks: Arc<CallbackHub>,
    callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
}

#[derive(Deserialize)]
pub(super) struct StartRequest {
    pub(super) plan: Value,
    pub(super) env: BTreeMap<String, String>,
    #[serde(deserialize_with = "secret_values")]
    pub(super) secrets: BTreeMap<String, String>,
    #[serde(default)]
    max_parallel: Option<Number>,
    #[serde(default)]
    excerpt_bytes: Option<Number>,
    #[serde(default)]
    max_node_output_bytes: Option<Number>,
}

impl StartRequest {
    /// The run limits this session asked for, checked like the matching
    /// `orno run` flags; unset ones take the runner defaults.
    pub(super) fn run_flags(&self) -> Result<RunFlags> {
        let defaults = RunnerConfig::default();
        let max_parallel_calls = match option_count("max_parallel", self.max_parallel.as_ref())? {
            Some(value) => max_parallel_calls(value)
                .map_err(|reason| anyhow!("SDK option `max_parallel` {reason}"))?,
            None => defaults.max_parallel_calls,
        };
        Ok(RunFlags {
            max_output_bytes: option_bytes("excerpt_bytes", self.excerpt_bytes.as_ref())?
                .unwrap_or(defaults.max_output_bytes),
            max_node_output_bytes: option_bytes(
                "max_node_output_bytes",
                self.max_node_output_bytes.as_ref(),
            )?
            .unwrap_or(defaults.max_node_output_bytes),
            max_parallel_calls,
            ..RunFlags::default()
        })
    }
}

fn option_count(option: &str, value: Option<&Number>) -> Result<Option<u64>> {
    value
        .map(|number| {
            number.as_u64().with_context(|| {
                format!("SDK option `{option}` must be a non-negative integer, got {number}")
            })
        })
        .transpose()
}

fn option_bytes(option: &str, value: Option<&Number>) -> Result<Option<usize>> {
    option_count(option, value)?
        .map(|bytes| {
            usize::try_from(bytes)
                .with_context(|| format!("SDK option `{option}` is too large, got {bytes}"))
        })
        .transpose()
}

/// Secrets arrive by value. Errors name the offending secret, never its value,
/// because they reach stderr and the SDK's exception text.
fn secret_values<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, String>, D::Error> {
    let Value::Object(entries) = Value::deserialize(d)? else {
        return Err(D::Error::custom(
            "SDK secrets must be a map of secret names to values",
        ));
    };
    entries
        .into_iter()
        .map(|(name, value)| {
            if name.is_empty() {
                return Err(D::Error::custom("an SDK secret name is empty"));
            }
            if name.contains('=') {
                return Err(D::Error::custom(format!(
                    "SDK secret name `{name}` contains `=`"
                )));
            }
            match value {
                Value::String(value) => Ok((name, value)),
                _ => Err(D::Error::custom(format!(
                    "SDK secret `{name}` must have a string value"
                ))),
            }
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Incoming {
    Start(StartRequest),
    Call(Call),
    Finish {
        #[serde(default, deserialize_with = "present_json")]
        output: Option<Value>,
    },
    Fail {
        message: String,
        #[serde(default)]
        error_type: String,
        #[serde(default)]
        stack: String,
    },
    ToolResult {
        id: u64,
        ok: bool,
        #[serde(default)]
        content: Value,
    },
    Cancel {
        id: u32,
    },
}

#[derive(Deserialize)]
struct Call {
    id: u32,
    kind: CallKind,
    name: String,
    payload: Value,
    #[serde(flatten)]
    metadata: CallMetadata,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CallKind {
    Agent,
    Cmd,
    Worktree,
    Merge,
}

impl From<CallKind> for HostKind {
    fn from(kind: CallKind) -> Self {
        match kind {
            CallKind::Agent => Self::Agent,
            CallKind::Cmd => Self::Cmd,
            CallKind::Worktree => Self::Worktree,
            CallKind::Merge => Self::Merge,
        }
    }
}

impl Session {
    /// Opens the session; callback tool calls sent through `callbacks` reach the host
    /// once the run starts, and the hub closes when the host goes away.
    pub(super) async fn open(
        callbacks: Arc<CallbackHub>,
        callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    ) -> Result<(Self, StartRequest)> {
        let (incoming, receiver) = mpsc::channel(32);
        let (connection, disconnected) = oneshot::channel();
        let reader_callbacks = Arc::clone(&callbacks);
        // A blocked stdin read cannot delay Tokio shutdown on a budget breach.
        thread::Builder::new()
            .name("orno-sdk-stdin".to_string())
            .spawn(move || {
                // After a terminal frame, the bridge owns shutdown. The host can close stdin
                // and still be reading replies from stdout.
                // Startup watches `disconnected` while MCP servers spawn; the running bridge
                // sees the closed `incoming` channel instead.
                if !read_requests(&incoming) {
                    // Nothing can answer a pending callback once stdin is gone.
                    reader_callbacks.close();
                }
                drop(connection);
            })
            .context("starting the SDK protocol reader")?;
        let mut session = Self {
            run_id: new_run_id(),
            disconnected,
            incoming: receiver,
            callbacks,
            callback_calls,
        };
        send(&json!({
            "type": "ready",
            "run_id": session.run_id,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": PROTOCOL,
            "capabilities": CAPABILITIES,
        }))?;
        match session.incoming.recv().await.transpose()? {
            Some(Incoming::Start(plan)) => Ok((session, plan)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(mut self, tasks: &mut JoinSet<()>) -> Result<ScriptRun> {
        send(&json!({"type": "started"}))?;
        let (events, receiver) = mpsc::unbounded_channel();
        // If this task is aborted, `close` never runs here and runner teardown drops the
        // pending callback invocations instead.
        tasks.spawn(async move {
            let result = bridge(&mut self, &events).await;
            self.callbacks.close();
            if events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!("the SDK run ended before its callback settled");
            }
        });
        Ok(ScriptRun::external(receiver))
    }
}

/// Forwards host frames until stdin ends; true when a `finish` or `fail` was queued.
fn read_requests(incoming: &mpsc::Sender<Result<Incoming>>) -> bool {
    let mut terminal = false;
    for line in io::stdin().lock().lines() {
        let message = line
            .context("reading an SDK run request")
            .and_then(|line| serde_json::from_str(&line).context("invalid SDK run request"));
        let invalid = message.is_err();
        let ends_run = matches!(message, Ok(Incoming::Finish { .. } | Incoming::Fail { .. }));
        if incoming.blocking_send(message).is_err() || invalid {
            break;
        }
        terminal |= ends_run;
    }
    terminal
}

async fn bridge(
    session: &mut Session,
    events: &mpsc::UnboundedSender<ScriptEvent>,
) -> Result<Option<Value>, ScriptError> {
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let mut seq = HashMap::new();
    let mut in_flight = InFlight::default();
    loop {
        tokio::select! {
            // Host frames before callbacks: a `tool_call` written after a buffered `finish` or
            // `fail` would already be on its way when settlement closes dispatch. Ready replies
            // go first so a busy host cannot starve them.
            biased;
            Some(reply) = replies.recv() => in_flight.write_reply(&reply)?,
            request = session.incoming.recv() => match request {
                Some(Ok(Incoming::Call(call))) => {
                    let id = call.id;
                    let (call, cancel) = call.prepare(&mut seq, reply_tx.clone())
                        .map_err(|err| protocol_error(&err))?;
                    if let Some(handle) = cancel {
                        in_flight.handles.insert(id, (handle, call.node_id()));
                    }
                    events.send(ScriptEvent::Call(call)).map_err(|_| ScriptError::Cancelled)?;
                },
                Some(Ok(Incoming::Finish { output })) => {
                    in_flight.settle(session, &mut replies).await?;
                    return Ok(output);
                },
                Some(Ok(Incoming::Fail { message, error_type, stack })) => {
                    in_flight.settle(session, &mut replies).await?;
                    let message = if error_type.is_empty() {
                        message
                    } else {
                        format!("{error_type}: {message}")
                    };
                    return Err(ScriptError::Exception { message, stack });
                },
                Some(Ok(Incoming::ToolResult { id, ok, content })) => {
                    session.callbacks.resolve(id, CallbackReply { ok, content });
                },
                Some(Ok(Incoming::Cancel { id })) => in_flight.cancel(id, &session.callbacks),
                Some(Ok(Incoming::Start(_))) => {
                    return Err(ScriptError::Engine("SDK run was already started".to_string()));
                },
                Some(Err(err)) => return Err(protocol_error(&err)),
                None => return Err(ScriptError::Cancelled),
            },
            Some(call) = session.callback_calls.recv() => write_callback(&session.callbacks, call)?,
        }
    }
}

/// Agent calls the host can still cancel, keyed by call id with their node ids.
#[derive(Default)]
struct InFlight {
    handles: HashMap<u32, (CancelHandle, String)>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<u32>,
}

impl InFlight {
    fn cancel(&mut self, id: u32, hub: &CallbackHub) {
        let Some((handle, node_id)) = self.handles.get(&id) else {
            tracing::debug!(
                sdk.call_id = id,
                "ignoring a cancel for no in-flight agent call"
            );
            return;
        };
        // The agent loop rechecks this signal if the hub reports callback retirement.
        handle.cancel();
        hub.cancel_node(node_id);
        self.cancelled.insert(id);
        // The node id can be an identity the privacy policy blocks, so only the call id is logged.
        tracing::debug!(sdk.call_id = id, "SDK agent call cancelled");
    }

    fn write_reply(&mut self, reply: &ExternalReply) -> Result<(), ScriptError> {
        self.handles.remove(&reply.id);
        self.cancelled.remove(&reply.id);
        send(&json!({"type": "reply", "id": reply.id, "ok": reply.ok, "value": reply.value}))
            .map_err(|err| protocol_error(&err))
    }

    /// Stops callback dispatch and gives cancelled calls time to reply before failing
    /// callbacks whose frames have already been written.
    async fn settle(
        &mut self,
        session: &mut Session,
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
    ) -> Result<(), ScriptError> {
        // The bridge stops reading host frames after `finish` or `fail`, while the host still
        // reads ours, so a `tool_call` written now would run a host function for nothing.
        // Agents whose callbacks it refuses wait on `cutoff`, also dropped if the bridge is
        // aborted, so their completion cannot overtake a cancel reply written below.
        let cutoff = session.callbacks.close_dispatch();
        // Replies already queued are written even when no cancel is tracked.
        for _ in 0..replies.len() {
            let Ok(reply) = replies.try_recv() else { break };
            self.write_reply(&reply)?;
        }
        let grace = tokio::time::sleep(CANCEL_SETTLE_GRACE);
        tokio::pin!(grace);
        while !self.cancelled.is_empty() {
            tokio::select! {
                Some(reply) = replies.recv() => self.write_reply(&reply)?,
                () = &mut grace => {
                    tracing::warn!(
                        sdk.call_ids = ?self.cancelled,
                        "cancelled SDK calls did not reply before the run ended"
                    );
                    break;
                },
            }
        }
        drop(cutoff);
        // Failing a sent callback earlier could free its agent's slot and let other calls
        // finish before a cancel the host sent first is answered.
        session.callbacks.close();
        Ok(())
    }
}

fn write_callback(hub: &CallbackHub, call: CallbackCall) -> Result<(), ScriptError> {
    let id = call.id;
    let Some(frame) = callback_frame(hub, call) else {
        return Ok(());
    };
    send(&frame).map_err(|err| protocol_error(&err))?;
    hub.mark_sent(id);
    Ok(())
}

/// The `tool_call` frame for `call`; `None` when nothing waits for it any more, as after
/// its agent call was cancelled.
fn callback_frame(hub: &CallbackHub, call: CallbackCall) -> Option<Value> {
    if !hub.is_pending(call.id) {
        tracing::debug!(
            callback.id = call.id,
            "skipping a callback nothing waits for"
        );
        return None;
    }
    Some(json!({
        "type": "tool_call",
        "id": call.id,
        "tool": Value::String(call.tool),
        "args": call.args,
        "agent_node_id": Value::String(call.agent_node_id),
    }))
}

impl Call {
    /// The host call, plus the handle that cancels it for an agent call.
    fn prepare(
        self,
        seq: &mut HashMap<String, u32>,
        replies: mpsc::UnboundedSender<ExternalReply>,
    ) -> Result<(HostCall, Option<CancelHandle>)> {
        let kind = HostKind::from(self.kind);
        ensure!(
            self.payload.is_object(),
            "SDK call payload must be an object"
        );
        if matches!(kind, HostKind::Worktree | HostKind::Merge) {
            ensure!(self.name == kind.as_str(), "invalid SDK operation name");
        }
        let ordinal = seq.entry(self.name.clone()).or_default();
        *ordinal += 1;
        let call = HostCall::external(
            self.id,
            CallRequest {
                kind,
                name: self.name,
                seq: *ordinal,
                payload: self.payload,
                metadata: self.metadata,
            },
            replies,
        )
        .context("preparing SDK host call")?;
        if kind != HostKind::Agent {
            return Ok((call, None));
        }
        let (handle, signal) = cancel_pair();
        let controls = CallControls {
            cancel: Some(signal),
        };
        Ok((call.with_controls(controls), Some(handle)))
    }
}

fn present_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

pub(super) fn send_finished(outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    send(&finished)
}

fn send(message: &Value) -> Result<()> {
    let line = serde_json::to_vec(message).context("encoding an SDK run response")?;
    write_line(&[&line]).context("writing an SDK run response")
}

pub(super) fn event_sink() -> StreamingSink {
    StreamingSink::new(Box::new(EventWriter(Vec::new())))
}

// StreamingSink assigns and serializes the envelope. Keep the whole
// frame under one stdout lock so a concurrent reply cannot split it.
struct EventWriter(Vec<u8>);

impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = write_line(&[
            br#"{"type":"event","event":"#,
            self.0.trim_ascii_end(),
            b"}",
        ]);
        self.0.clear();
        result
    }
}

fn write_line(parts: &[&[u8]]) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    for part in parts {
        stdout.write_all(part)?;
    }
    stdout.write_all(b"\n")?;
    stdout.flush()
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::Poll;
    use std::time::{Duration, Instant};

    use orno_core::agent::cancel_pair;
    use orno_core::error::{ScriptError, ToolError};
    use orno_core::pipeline::{BashEnv, CallbackToolSpec, SearchPolicy};
    use orno_core::script::{ExternalReply, ScriptEvent};
    use orno_core::tool::net_guard::DomainRules;
    use orno_core::tool::{
        CallbackCall, CallbackHub, CallbackToolHandler, ToolHandler, ToolInvocation,
    };
    use serde_json::{Value, json};
    use tokio::sync::mpsc::{self, UnboundedReceiver};
    use tokio::sync::oneshot;

    use super::{
        CANCEL_SETTLE_GRACE, InFlight, Incoming, Session, bridge, callback_frame, write_callback,
    };

    type Invoke<'a> = Pin<Box<dyn Future<Output = Result<String, ToolError>> + Send + 'a>>;

    fn lookup(hub: &Arc<CallbackHub>) -> CallbackToolHandler {
        let spec: CallbackToolSpec = serde_json::from_value(json!({
            "description": "Look a user up by name.",
            "input_schema": {"type": "object"},
            "effect": "read_only"
        }))
        .expect("callback tool spec");
        CallbackToolHandler::new("lookup", &spec, Arc::clone(hub))
    }

    fn invocation(bash_env: &BashEnv) -> ToolInvocation<'_> {
        ToolInvocation {
            run_id: "run_test",
            node_id: "helper#1",
            call_id: "c1",
            depth: 0,
            state_handle: None,
            budget: None,
            roots: &[],
            ancestor_roots: &[],
            search: SearchPolicy::default(),
            bash_env,
            domains: DomainRules::default(),
            sandbox: None,
            middleware: None,
            redactor: None,
            deadline: None,
            workspace: None,
            output_cap: None,
        }
    }

    /// The call `helper#1` queued for the host; it stays pending while `Invoke` is held unpolled.
    async fn queued_call<'a>(
        handler: &'a CallbackToolHandler,
        bash_env: &'a BashEnv,
        calls: &mut UnboundedReceiver<CallbackCall>,
    ) -> (CallbackCall, Invoke<'a>) {
        let mut invoke = handler.invoke(invocation(bash_env), json!({"q": "ada"}));
        let call = tokio::select! {
            result = &mut invoke => panic!("no reply was sent, yet invoke finished: {result:?}"),
            call = calls.recv() => call.expect("the handler sent a call"),
        };
        (call, invoke)
    }

    #[tokio::test]
    async fn callback_frame_is_the_tool_call_frame_of_a_pending_call() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
        let id = call.id;

        let frame = callback_frame(&hub, call);

        assert_eq!(
            frame,
            Some(json!({
                "type": "tool_call",
                "id": id,
                "tool": "lookup",
                "args": {"q": "ada"},
                "agent_node_id": "helper#1",
            }))
        );
    }

    #[tokio::test]
    async fn callback_frame_skips_a_call_queued_before_its_node_was_cancelled() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;

        hub.cancel_node("helper#1");

        assert_eq!(callback_frame(&hub, call), None);
    }

    /// Failure bound for one step; working settlement never comes near it.
    const STEP_BOUND: Duration = Duration::from_secs(5);

    /// A session over `hub`, fed through the returned frame sender instead of stdin.
    fn session(
        hub: &Arc<CallbackHub>,
        calls: UnboundedReceiver<CallbackCall>,
    ) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
        let (frames, incoming) = mpsc::channel(8);
        let (_connection, disconnected) = oneshot::channel();
        let session = Session {
            run_id: "run_test".to_string(),
            disconnected,
            incoming,
            callbacks: Arc::clone(hub),
            callback_calls: calls,
        };
        (session, frames)
    }

    fn frame(value: Value) -> anyhow::Result<Incoming> {
        Ok(serde_json::from_value(value).expect("valid SDK frame"))
    }

    /// Polls `invoke` once, so its call waits in the hub's queue for the session to write it.
    async fn queue(invoke: &mut Invoke<'_>) {
        tokio::select! {
            biased;
            result = invoke => panic!("the callback ended before the host saw it: {result:?}"),
            () = std::future::ready(()) => {},
        }
    }

    /// Runs `work` while `holder` keeps waiting; `holder` ending first fails the test.
    async fn beside<H, W>(holder: Pin<&mut H>, what: &str, work: W) -> W::Output
    where
        H: Future<Output: std::fmt::Debug>,
        W: Future,
    {
        let raced = async {
            tokio::select! {
                biased;
                out = work => out,
                ended = holder => panic!("{what} ended early: {ended:?}"),
            }
        };
        tokio::time::timeout(STEP_BOUND, raced)
            .await
            .unwrap_or_else(|_| panic!("a sibling callback still waits {STEP_BOUND:?} into {what}"))
    }

    /// The closed hub's terminal error, not a cancellation retirement or a tool result.
    fn assert_run_ended(result: &Result<String, ToolError>) {
        let Err(ToolError::Invocation { name, source }) = result else {
            panic!("expected the hub's terminal invocation error, got {result:?}");
        };
        assert_eq!(name, "callback.lookup");
        let io = source
            .downcast_ref::<std::io::Error>()
            .unwrap_or_else(|| panic!("expected the closed-hub failure, got `{source}`"));
        assert_eq!(io.kind(), std::io::ErrorKind::BrokenPipe, "{source}");
    }

    /// Ends the bridge with `terminal` while call 1 is cancelled and its reply is held, and
    /// checks sibling callbacks are refused before that reply ends settlement.
    async fn end_with_a_held_cancelled_reply(
        terminal: Value,
    ) -> Result<Option<Value>, ScriptError> {
        let (hub, calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (mut session, frames) = session(&hub, calls);
        let (events, mut script) = mpsc::unbounded_channel();
        let bridge = bridge(&mut session, &events);
        tokio::pin!(bridge);
        frames
            .send(frame(json!({"type": "call", "id": 1, "kind": "agent",
                "name": "drafter", "payload": {"prompt": "draft"}})))
            .await
            .expect("the bridge reads frames");
        let Some(ScriptEvent::Call(cancelled)) =
            beside(bridge.as_mut(), "the bridge", script.recv()).await
        else {
            panic!("call 1 never reached the runner");
        };
        frames
            .send(frame(json!({"type": "cancel", "id": 1})))
            .await
            .expect("the bridge reads frames");
        let mut sibling = handler.invoke(invocation(&bash_env), json!({"q": "ada"}));
        queue(&mut sibling).await;

        frames
            .send(frame(terminal))
            .await
            .expect("the bridge reads frames");
        let terminal_sent = Instant::now();

        assert_run_ended(&beside(bridge.as_mut(), "the bridge", &mut sibling).await);
        let late = handler.invoke(invocation(&bash_env), json!({"q": "grace"}));
        assert_run_ended(&beside(bridge.as_mut(), "the bridge", late).await);
        cancelled.reject(&json!({"kind": "cancelled", "reason": "cancelled by the embedder"}));
        let ended = tokio::time::timeout(STEP_BOUND, bridge)
            .await
            .expect("the bridge ends once the cancelled call replied");
        assert!(
            terminal_sent.elapsed() < CANCEL_SETTLE_GRACE,
            "the {CANCEL_SETTLE_GRACE:?} grace, not the cancelled reply, ended settlement"
        );
        ended
    }

    #[tokio::test]
    async fn finish_refuses_sibling_callbacks_while_a_cancelled_call_settles() {
        let ended =
            end_with_a_held_cancelled_reply(json!({"type": "finish", "output": "done"})).await;

        assert_eq!(ended.expect("finish ends the run"), Some(json!("done")));
    }

    #[tokio::test]
    async fn fail_refuses_sibling_callbacks_while_a_cancelled_call_settles() {
        let ended = end_with_a_held_cancelled_reply(
            json!({"type": "fail", "message": "boom", "error_type": "RuntimeError"}),
        )
        .await;

        let Err(ScriptError::Exception { message, .. }) = ended else {
            panic!("fail ends the run with the script's exception, got {ended:?}");
        };
        assert_eq!(message, "RuntimeError: boom");
    }

    #[tokio::test]
    async fn settle_drains_replies_only_and_leaves_queued_callbacks_unsent() {
        let (hub, calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (mut session, _frames) = session(&hub, calls);
        let mut in_flight = InFlight::default();
        let (handle, _signal) = cancel_pair();
        in_flight
            .handles
            .insert(1, (handle, "drafter#1".to_string()));
        in_flight.cancel(1, &hub);
        let mut sibling = handler.invoke(invocation(&bash_env), json!({"q": "ada"}));
        queue(&mut sibling).await;
        let (reply_tx, mut replies) = mpsc::unbounded_channel();

        {
            let settle = in_flight.settle(&mut session, &mut replies);
            tokio::pin!(settle);
            assert_run_ended(&beside(settle.as_mut(), "settlement", &mut sibling).await);
            let late = handler.invoke(invocation(&bash_env), json!({"q": "grace"}));
            assert_run_ended(&beside(settle.as_mut(), "settlement", late).await);
            reply_tx
                .send(ExternalReply {
                    id: 1,
                    ok: false,
                    value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
                })
                .expect("settlement reads replies");
            tokio::time::timeout(STEP_BOUND, settle)
                .await
                .expect("settlement ends once the cancelled call replied")
                .expect("the cancelled reply is written");
        }

        assert!(
            in_flight.cancelled.is_empty(),
            "the cancelled reply was written"
        );
        let queued = session
            .callback_calls
            .try_recv()
            .expect("settlement took the queued sibling callback for dispatch");
        assert_eq!(queued.agent_node_id, "helper#1");
        assert!(!hub.is_pending(queued.id));
        assert!(
            session.callback_calls.try_recv().is_err(),
            "the refused late callback was queued for the host"
        );
    }

    /// Polls `future` exactly once with the test task's waker.
    async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
    }

    #[tokio::test]
    async fn settle_keeps_a_sent_callback_pending_until_the_cancelled_reply_is_written() {
        let (hub, calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (mut session, _frames) = session(&hub, calls);
        let (holder_call, mut holder) =
            queued_call(&handler, &bash_env, &mut session.callback_calls).await;
        let holder_id = holder_call.id;
        write_callback(&hub, holder_call).expect("the holder's tool_call reaches the host");
        assert!(
            hub.is_pending(holder_id),
            "the sent callback waits for the host"
        );
        let mut in_flight = InFlight::default();
        let (handle, _signal) = cancel_pair();
        in_flight
            .handles
            .insert(1, (handle, "drafter#1".to_string()));
        in_flight.cancel(1, &hub);
        let (reply_tx, mut replies) = mpsc::unbounded_channel();

        let mut settle = Box::pin(in_flight.settle(&mut session, &mut replies));
        for round in 0..3 {
            assert!(
                poll_once(&mut settle).await.is_pending(),
                "settlement ended in round {round} while the cancel was unanswered"
            );
            if let Poll::Ready(ended) = poll_once(&mut holder).await {
                panic!(
                    "the host-sent callback ended before the cancelled reply was written: {ended:?}"
                );
            }
            tokio::task::yield_now().await;
        }
        reply_tx
            .send(ExternalReply {
                id: 1,
                ok: false,
                value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
            })
            .expect("settlement reads replies");
        assert!(
            poll_once(&mut holder).await.is_pending(),
            "the holder ended before settlement wrote the cancelled reply"
        );
        let Poll::Ready(settled) = poll_once(&mut settle).await else {
            panic!("settlement kept waiting after the cancelled reply arrived");
        };
        settled.expect("the cancelled reply is written");
        drop(settle);

        assert!(
            in_flight.cancelled.is_empty(),
            "the cancelled reply was written"
        );
        let ended = tokio::time::timeout(STEP_BOUND, holder)
            .await
            .expect("the terminal cutoff ends the sent callback once settlement is done");
        assert_run_ended(&ended);
        assert!(
            session.callback_calls.try_recv().is_err(),
            "settlement queued a callback for dispatch"
        );
    }

    #[tokio::test]
    async fn settle_releases_a_sent_callback_with_the_terminal_error_when_the_grace_expires() {
        let (hub, calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (mut session, _frames) = session(&hub, calls);
        let (holder_call, holder) =
            queued_call(&handler, &bash_env, &mut session.callback_calls).await;
        write_callback(&hub, holder_call).expect("the holder's tool_call reaches the host");
        let mut in_flight = InFlight::default();
        let (handle, _signal) = cancel_pair();
        in_flight
            .handles
            .insert(1, (handle, "drafter#1".to_string()));
        in_flight.cancel(1, &hub);
        // The sender stays alive, so only the grace can end the wait for call 1's reply.
        let (_reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
        let started = Instant::now();

        tokio::pin!(holder);
        {
            let settle = in_flight.settle(&mut session, &mut replies);
            tokio::pin!(settle);
            let settled = beside(settle.as_mut(), "settlement", async {
                tokio::time::sleep(CANCEL_SETTLE_GRACE / 2).await;
            });
            beside(holder.as_mut(), "the sent callback", settled).await;
            beside(holder.as_mut(), "the sent callback", settle)
                .await
                .expect("the grace ends settlement without a protocol error");
        }
        let ended = tokio::time::timeout(STEP_BOUND, holder)
            .await
            .expect("the terminal cutoff ends the sent callback after the grace");

        assert!(
            started.elapsed() >= CANCEL_SETTLE_GRACE,
            "settlement ended after {:?}, before the {CANCEL_SETTLE_GRACE:?} grace",
            started.elapsed()
        );
        assert_run_ended(&ended);
        assert!(
            in_flight.cancelled.contains(&1),
            "call 1 never replied, yet settlement recorded its reply"
        );
        assert!(
            session.callback_calls.try_recv().is_err(),
            "settlement queued a callback for dispatch"
        );
    }
}
