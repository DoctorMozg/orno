//! Private stdio protocol between SDK clients and the Rust runner.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{self, BufRead, Write};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::agent::{CancelHandle, cancel_pair};
use orno_core::error::ScriptError;
use orno_core::events::{CallMetadata, DeltaRedactor, Redactor, StreamingSink};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::llm::{StreamDelta, StreamObserver};
use orno_core::node::CallControls;
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Number, Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::sdk_out::SdkOut;
use super::{RunFlags, max_parallel_calls};

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

/// Optional features of this protocol version, announced in the `ready` frame.
const CAPABILITIES: [&str; 2] = ["cancel", "deltas"];

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);

/// Why the run ends when the host's stdout breaks; the drain then reports the lost output.
const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    pub(super) out: SdkOut,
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
    #[serde(default)]
    stream: bool,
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
        out: SdkOut,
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
                read_requests(&incoming);
                // Nothing can answer a pending callback once stdin is gone.
                reader_callbacks.close();
                drop(connection);
            })
            .context("starting the SDK protocol reader")?;
        let mut session = Self {
            run_id: new_run_id(),
            disconnected,
            out,
            incoming: receiver,
            callbacks,
            callback_calls,
        };
        send(
            &session.out,
            &json!({
                "type": "ready",
                "run_id": session.run_id,
                "version": env!("CARGO_PKG_VERSION"),
                "protocol": PROTOCOL,
                "capabilities": CAPABILITIES,
            }),
        )?;
        // A host that closed stdout but keeps stdin open would otherwise never send `start`.
        let request = tokio::select! {
            request = session.incoming.recv() => request,
            () = session.out.broken() => bail!(STDOUT_STOPPED),
        };
        match request.transpose()? {
            Some(Incoming::Start(plan)) => Ok((session, plan)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(
        mut self,
        tasks: &mut JoinSet<()>,
        redactor: Arc<Redactor>,
    ) -> Result<ScriptRun> {
        send(&self.out, &json!({"type": "started"}))?;
        let (events, receiver) = mpsc::unbounded_channel();
        tasks.spawn(async move {
            let result = bridge(&mut self, &events, &redactor).await;
            self.callbacks.close();
            if events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!("the SDK run ended before its callback settled");
            }
        });
        Ok(ScriptRun::external(receiver))
    }
}

fn read_requests(incoming: &mpsc::Sender<Result<Incoming>>) {
    for line in io::stdin().lock().lines() {
        let message = line
            .context("reading an SDK run request")
            .and_then(|line| serde_json::from_str(&line).context("invalid SDK run request"));
        let invalid = message.is_err();
        if incoming.blocking_send(message).is_err() || invalid {
            break;
        }
    }
}

async fn bridge(
    session: &mut Session,
    events: &mpsc::UnboundedSender<ScriptEvent>,
    redactor: &Arc<Redactor>,
) -> Result<Option<Value>, ScriptError> {
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let mut seq = HashMap::new();
    let mut in_flight = InFlight::default();
    loop {
        tokio::select! {
            request = session.incoming.recv() => match request {
                Some(Ok(Incoming::Call(call))) => {
                    // SDK clients must use distinct live call IDs because deltas, cancels, and replies share them.
                    let id = call.id;
                    let (call, agent) = call.prepare(&mut seq, reply_tx.clone(), &session.out, redactor)
                        .map_err(|err| protocol_error(&err))?;
                    if let Some(agent) = agent {
                        in_flight.agents.insert(id, agent);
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
            Some(reply) = replies.recv() => in_flight.write_reply(&session.out, &reply)?,
            Some(call) = session.callback_calls.recv() => write_callback(session, call)?,
            () = session.out.broken() => return Err(ScriptError::Engine(STDOUT_STOPPED.to_string())),
        }
    }
}

/// Agent calls whose replies have yet to be written, keyed by call id.
#[derive(Default)]
struct InFlight {
    agents: HashMap<u32, AgentCall>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<u32>,
}

struct AgentCall {
    cancel: CancelHandle,
    node_id: String,
    deltas: Option<Arc<SdkDeltas>>,
}

impl InFlight {
    fn cancel(&mut self, id: u32, hub: &CallbackHub) {
        let Some(AgentCall {
            cancel, node_id, ..
        }) = self.agents.get(&id)
        else {
            tracing::debug!(
                sdk.call_id = id,
                "ignoring a cancel for no in-flight agent call"
            );
            return;
        };
        // The agent loop rechecks this signal if the hub reports callback retirement.
        cancel.cancel();
        hub.cancel_node(node_id);
        self.cancelled.insert(id);
        tracing::debug!(sdk.call_id = id, node.id = %node_id, "SDK agent call cancelled");
    }

    fn write_reply(&mut self, out: &SdkOut, reply: &ExternalReply) -> Result<(), ScriptError> {
        if let Some(AgentCall {
            deltas: Some(deltas),
            ..
        }) = self.agents.remove(&reply.id)
        {
            deltas.finish().map_err(|err| protocol_error(&err))?;
        }
        self.cancelled.remove(&reply.id);
        let frame = json!({"type": "reply", "id": reply.id, "ok": reply.ok, "value": reply.value});
        send(out, &frame).map_err(|err| protocol_error(&err))
    }

    /// Forwards replies and callbacks until every cancelled call replied or the grace
    /// passed; calls never cancelled are left to the run's teardown.
    async fn settle(
        &mut self,
        session: &mut Session,
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
    ) -> Result<(), ScriptError> {
        let grace = tokio::time::sleep(CANCEL_SETTLE_GRACE);
        tokio::pin!(grace);
        while !self.cancelled.is_empty() {
            tokio::select! {
                Some(reply) = replies.recv() => self.write_reply(&session.out, &reply)?,
                Some(call) = session.callback_calls.recv() => write_callback(session, call)?,
                () = session.out.broken() => {
                    return Err(ScriptError::Engine(STDOUT_STOPPED.to_string()));
                },
                () = &mut grace => {
                    tracing::warn!(
                        sdk.call_ids = ?self.cancelled,
                        "cancelled SDK calls did not reply before the run ended"
                    );
                    break;
                },
            }
        }
        // The terminal request may win the select, or its last reply may trip the cap.
        if session.out.is_broken() {
            return Err(ScriptError::Engine(STDOUT_STOPPED.to_string()));
        }
        Ok(())
    }
}

struct SdkDeltas {
    id: u32,
    node_id: String,
    out: SdkOut,
    redactor: Mutex<DeltaRedactor>,
}

impl SdkDeltas {
    fn send_text(&self, text: &str) -> Result<()> {
        if text.is_empty() {
            return Ok(());
        }
        send(
            &self.out,
            &json!({
                "type": "delta", "id": self.id, "node_id": self.node_id, "kind": "text", "text": text,
            }),
        )
    }

    fn finish(&self) -> Result<()> {
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        redactor.finish_with(|text| self.send_text(&text))
    }
}

impl StreamObserver for SdkDeltas {
    fn on_delta(&self, delta: &StreamDelta) {
        let StreamDelta::Text { text } = delta else {
            return;
        };
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        if let Err(err) = redactor.push_with(text, |text| self.send_text(&text)) {
            tracing::debug!(sdk.call_id = self.id, error = %err, "SDK delta encoding failed");
        }
    }
}

fn write_callback(session: &Session, call: CallbackCall) -> Result<(), ScriptError> {
    match callback_frame(&session.callbacks, call) {
        Some(frame) => send(&session.out, &frame).map_err(|err| protocol_error(&err)),
        None => Ok(()),
    }
}

/// The `tool_call` frame for `call`; `None` when nothing waits for it any more, as after
/// its agent call was cancelled.
fn callback_frame(hub: &CallbackHub, call: CallbackCall) -> Option<Value> {
    if !hub.is_pending(call.id) {
        tracing::debug!(
            callback.id = call.id,
            node.id = %call.agent_node_id,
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
    /// Prepare the host call and any agent controls the bridge needs through its reply.
    fn prepare(
        self,
        seq: &mut HashMap<String, u32>,
        replies: mpsc::UnboundedSender<ExternalReply>,
        out: &SdkOut,
        redactor: &Arc<Redactor>,
    ) -> Result<(HostCall, Option<AgentCall>)> {
        let kind = HostKind::from(self.kind);
        ensure!(
            kind == HostKind::Agent || !self.stream,
            "only agent calls stream"
        );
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
        let node_id = call.node_id();
        let deltas = self.stream.then(|| {
            Arc::new(SdkDeltas {
                id: self.id,
                node_id: node_id.clone(),
                out: out.clone(),
                redactor: Mutex::new(DeltaRedactor::new(Arc::clone(redactor))),
            })
        });
        let controls = CallControls {
            cancel: Some(signal),
            stream: deltas
                .clone()
                .map(|deltas| -> Arc<dyn StreamObserver> { deltas }),
        };
        Ok((
            call.with_controls(controls),
            Some(AgentCall {
                cancel: handle,
                node_id,
                deltas,
            }),
        ))
    }
}

fn present_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

pub(super) fn send_finished(out: &SdkOut, outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    send(out, &finished)
}

fn send(out: &SdkOut, message: &Value) -> Result<()> {
    let line = serde_json::to_vec(message).context("encoding an SDK run response")?;
    out.enqueue(line);
    Ok(())
}

pub(super) fn event_sink(out: SdkOut) -> StreamingSink {
    StreamingSink::new(Box::new(EventWriter {
        frame: Vec::new(),
        out,
    }))
}

// StreamingSink assigns and serializes the envelope. Queue the whole
// frame as one line so a concurrent reply cannot split it.
struct EventWriter {
    frame: Vec<u8>,
    out: SdkOut,
}

impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.frame.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let envelope = self.frame.trim_ascii_end();
        let line = [br#"{"type":"event","event":"#.as_slice(), envelope, b"}"].concat();
        self.frame.clear();
        self.out.enqueue(line);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::io;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::Poll;

    use orno_core::error::{ScriptError, ToolError};
    use orno_core::events::{InMemorySink, Redactor, RunFailure};
    use orno_core::execution::{RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape};
    use orno_core::node::NodeRegistry;
    use orno_core::pipeline::{BashEnv, CallbackToolSpec, SearchPolicy};
    use orno_core::tool::net_guard::DomainRules;
    use orno_core::tool::{
        CallbackCall, CallbackHub, CallbackToolHandler, ToolHandler, ToolInvocation,
    };
    use serde_json::json;
    use tokio::sync::mpsc::UnboundedReceiver;
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinSet;

    use super::{
        InFlight, Incoming, STDOUT_STOPPED, ScriptEvent, SdkOut, Session, bridge, callback_frame,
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

    fn session_with_queue_cap(cap: usize) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
        session_with_output(SdkOut::new(io::sink(), cap).expect("start writer"))
    }

    fn session_with_output(out: SdkOut) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
        let (callbacks, callback_calls) = CallbackHub::new();
        let (requests, incoming) = mpsc::channel(8);
        let session = Session {
            run_id: "run_test".to_string(),
            disconnected: oneshot::channel().1,
            out,
            incoming,
            callbacks,
            callback_calls,
        };
        (session, requests)
    }

    #[tokio::test]
    async fn idle_bridge_returns_engine_error_after_one_stdout_write_failure() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        struct FailingWriter(Arc<AtomicUsize>);

        impl io::Write for FailingWriter {
            fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let writes = Arc::new(AtomicUsize::new(0));
        let out = SdkOut::new(FailingWriter(Arc::clone(&writes)), 1024).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        let (events, _received_events) = mpsc::unbounded_channel();
        let redactor = Arc::new(Redactor::default());
        let mut bridge = std::pin::pin!(bridge(&mut session, &events, &redactor));
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(bridge.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending(), "{first_poll:?}");

        out.enqueue(br#"{"type":"event"}"#.to_vec());
        let result = tokio::time::timeout(Duration::from_secs(5), bridge)
            .await
            .expect("stdout failure must wake the idle bridge");
        drop(requests);

        assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
        assert_eq!(writes.load(Ordering::Relaxed), 1);
    }

    #[derive(Clone, Default)]
    struct CapturedFrames(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for CapturedFrames {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn streamed_call_flushes_its_redacted_tail_before_the_reply() {
        use orno_core::llm::{StreamDelta, StreamObserver};

        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
            "KEY".into(),
            "abc".into(),
        )])));
        let call: super::Call = serde_json::from_value(json!({
            "id": 41, "kind": "agent", "name": "helper", "stream": true,
            "payload": {"prompt": "hello"},
        }))
        .expect("agent call");
        let (replies, _receiver) = mpsc::unbounded_channel();
        let (_, agent) = call
            .prepare(
                &mut std::collections::HashMap::new(),
                replies,
                &out,
                &redactor,
            )
            .expect("prepare agent call");
        let agent = agent.expect("agent controls");
        let deltas = agent.deltas.as_ref().expect("stream observer");
        for text in ["ab", "c tail", ""] {
            deltas.on_delta(&StreamDelta::Text { text: text.into() });
        }

        let mut in_flight = InFlight::default();
        in_flight.agents.insert(41, agent);
        in_flight
            .write_reply(
                &out,
                &super::ExternalReply {
                    id: 41,
                    ok: true,
                    value: json!({"text": "*** tail"}),
                },
            )
            .expect("reply");
        assert_eq!(
            out.shutdown(std::time::Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );

        let bytes = captured.0.lock().unwrap();
        let frames: Vec<serde_json::Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("SDK frame"))
            .collect();
        assert_eq!(
            frames,
            [
                json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": "***"}),
                json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": " tail"}),
                json!({"type": "reply", "id": 41, "ok": true, "value": {"text": "*** tail"}}),
            ]
        );
    }

    #[tokio::test]
    async fn settling_a_terminal_request_checks_the_latch_even_without_cancelled_calls() {
        let (mut session, _requests) = session_with_queue_cap(1);
        session.out.enqueue(b"too wide".to_vec());
        assert!(session.out.is_broken());
        let (_replies, mut replies) = mpsc::unbounded_channel();

        let result = InFlight::default().settle(&mut session, &mut replies).await;

        assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
    }

    #[tokio::test]
    async fn a_finish_queued_after_stdout_breaks_leaves_the_runner_failed() {
        let (session, requests) = session_with_queue_cap(1);
        session.out.enqueue(b"too wide".to_vec());
        assert!(session.out.is_broken());
        requests
            .try_send(Ok(Incoming::Finish { output: None }))
            .expect("queue finish");

        let plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 5}});
        let inputs = ScriptRunInputs {
            run_id: session.run_id.clone(),
            spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: tokio::time::Instant::now(),
        };
        let runner = ScriptRunner::new(
            Arc::new(InMemorySink::new()),
            Arc::new(NodeRegistry::new()),
            Arc::new(Redactor::default()),
            RunnerConfig::default(),
        );
        let mut tasks = JoinSet::new();
        let script = session
            .start(&mut tasks, Arc::new(Redactor::default()))
            .expect("start session");

        let outcome = runner.run_with(inputs, |_| Ok(script)).await;

        let expected = ScriptError::Engine(STDOUT_STOPPED.to_string()).to_string();
        assert!(!outcome.ok, "{outcome:?}");
        assert!(
            matches!(&outcome.error, Some(RunFailure::Internal { message }) if message == &expected),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn last_cancelled_reply_breaking_stdout_overrides_either_terminal_request() {
        for terminal in [
            Incoming::Finish {
                output: Some(json!({"done": true})),
            },
            Incoming::Fail {
                message: "host error".to_string(),
                error_type: String::new(),
                stack: String::new(),
            },
        ] {
            let (mut session, requests) = session_with_queue_cap(1);
            let (events, mut runner_events) = mpsc::unbounded_channel();
            let call = serde_json::from_value(json!({
                "type": "call", "id": 1, "kind": "agent", "name": "helper",
                "payload": {"prompt": "who is ada?"},
            }))
            .expect("agent call");
            requests.try_send(Ok(call)).expect("queue call");
            requests
                .try_send(Ok(Incoming::Cancel { id: 1 }))
                .expect("queue cancel");
            requests
                .try_send(Ok(terminal))
                .expect("queue terminal request");

            let redactor = Arc::new(Redactor::default());
            let run = bridge(&mut session, &events, &redactor);
            tokio::pin!(run);
            // Enter settle before replying, so only the reply can trip the latch.
            let first_poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
            assert!(
                first_poll.is_pending(),
                "terminal request returned before the cancelled reply"
            );
            let ScriptEvent::Call(call) = runner_events.try_recv().expect("runner received call")
            else {
                panic!("expected an agent call");
            };
            call.reject(&json!({"kind": "cancelled"}));

            let result = run.await;

            assert!(
                matches!(&result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED),
                "{result:?}"
            );
        }
    }
}
