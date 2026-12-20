//! Private stdio protocol between SDK clients and the Rust runner.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::io::{self, BufRead, Write};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use orno_core::agent::{CancelHandle, cancel_pair};
use orno_core::error::{CallAdmissionError, ScriptError};
use orno_core::events::redactor::{RedactionSnapshot, valid_output_schema};
use orno_core::events::{
    CallMetadata, DeltaRedactor, Event, EventEnvelope, EventSink, NodeFailure, Redactor,
};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::llm::{OrnoChatMessage, StreamDelta, StreamObserver};
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::node::CallControls;
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{
    CallRequest, ExternalReply, ExternalSettlement, HostCall, HostKind, ScriptEvent, ScriptRun,
    SettlementDisposition,
};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value, json};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};

use super::sdk_hooks::{HookKind, SdkHooks};
use super::sdk_out::{STDOUT_DRAIN_GRACE, SdkOut, SettlementFrames};

use super::{RunFlags, max_parallel_calls};

#[path = "sdk_stdout.rs"]
mod stdout;

pub(super) fn open_stdout() -> io::Result<impl Write> {
    stdout::open()
}

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

/// Optional features of this protocol version, announced in the `ready` frame.
const CAPABILITIES: [&str; 3] = ["cancel", "deltas", "hooks"];

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);
const INPUT_QUEUE_CAPACITY: usize = 32;
const REPLY_BATCH: usize = 16;
const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";
const STDOUT_RETRY_INTERVAL: Duration = Duration::from_millis(1);

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    pub(super) out: SdkOut,
    pub(super) hooks: Option<Arc<SdkHooks>>,
    incoming: mpsc::Receiver<Result<Incoming>>,
    callbacks: Arc<CallbackHub>,
    callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    structured_replies: HashMap<String, Arc<StructuredReply>>,
    #[cfg(all(test, unix))]
    fixture_candidate: Option<mpsc::UnboundedSender<ExternalSettlement>>,
}

struct StructuredReply {
    schema: Value,
    policy: ResolvedMiddleware,
}

#[derive(Deserialize)]
pub(super) struct StartRequest {
    pub(super) plan: Value,
    pub(super) env: BTreeMap<String, String>,
    #[serde(deserialize_with = "secret_values")]
    pub(super) secrets: BTreeMap<String, String>,
    #[serde(default)]
    pub(super) hooks: Vec<HookKind>,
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
    HookResult {
        id: u64,
        #[serde(default)]
        abort: Option<String>,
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
        let (incoming, receiver) = mpsc::channel(INPUT_QUEUE_CAPACITY);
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
            out,
            hooks: None,
            incoming: receiver,
            callbacks,
            callback_calls,
            structured_replies: HashMap::new(),
            #[cfg(all(test, unix))]
            fixture_candidate: None,
        };
        let ready = json!({
            "type": "ready",
            "run_id": session.run_id,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": PROTOCOL,
            "capabilities": CAPABILITIES,
        });
        timeout(STDOUT_DRAIN_GRACE, async {
            wait_for_flush(send(&session.out, &ready)?).await
        })
        .await
        .context("SDK stdout did not write ready before the startup deadline")??;
        let request = tokio::select! {
            biased;
            () = session.out.broken() => bail!(STDOUT_STOPPED),
            request = session.incoming.recv() => request,
        };
        match request.transpose()? {
            Some(Incoming::Start(request)) => Ok((session, request)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn set_structured_replies(&mut self, spec: &PipelineSpec) {
        self.structured_replies = spec
            .agents
            .iter()
            .filter_map(|(name, agent)| {
                let schema = agent.output_schema.clone()?;
                let policy = spec.resolved_middleware(name).expect("declared agent");
                Some((name.clone(), Arc::new(StructuredReply { schema, policy })))
            })
            .collect();
    }

    #[cfg(test)]
    fn start(self, tasks: &mut JoinSet<()>, redactor: Arc<Redactor>) -> Result<ScriptRun> {
        let sink = event_sink(self.out.clone());
        self.start_with_sink(tasks, redactor, sink)
    }

    pub(super) fn start_with_sink(
        mut self,
        tasks: &mut JoinSet<()>,
        redactor: Arc<Redactor>,
        sink: Arc<SdkEventSink>,
    ) -> Result<ScriptRun> {
        let started = StdoutFrame::json(&json!({"type": "started"}), FrameGate::None)?;
        if let Err(error) = self.out.enqueue_line(started)
            && !self.out.is_broken()
        {
            return Err(error).context("queuing the SDK started frame");
        }
        let (events, receiver) = mpsc::unbounded_channel();
        // If this task is aborted, `close` never runs here and runner teardown drops the
        // pending callback invocations instead.
        tasks.spawn(async move {
            let (candidates, mut receiver) = mpsc::unbounded_channel();
            #[cfg(all(test, unix))]
            let candidates = self.fixture_candidate.take().unwrap_or(candidates);
            let result = bridge_with_replies(
                &mut self,
                &events,
                &redactor,
                ReplySender::Settlement(candidates),
                ReplyReceiver::Settlement {
                    sink: &sink,
                    candidates: &mut receiver,
                },
            )
            .await;
            if self.out.is_broken()
                && self
                    .out
                    .deadline()
                    .is_some_and(|limit| Instant::now() >= limit)
            {
                // Keep the sender live until the runner's wall-clock timer reports the failure.
                std::future::pending::<()>().await;
            }
            self.callbacks.close();
            // Let the bridge consume any answers queued before EOF.
            self.close_hooks();
            if events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!("the SDK run ended before its callback settled");
            }
        });
        Ok(ScriptRun::external(receiver))
    }

    fn resolve_hook(&self, id: u64, abort: Option<String>) {
        if let Some(hooks) = &self.hooks {
            hooks.resolve(id, abort);
        } else {
            tracing::debug!(
                hook.id = id,
                "ignoring a result with no SDK hooks registered"
            );
        }
    }

    fn close_hooks(&mut self) {
        if let Some(hooks) = self.hooks.take() {
            hooks.close();
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close_hooks();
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

enum ReplySender {
    Settlement(mpsc::UnboundedSender<ExternalSettlement>),
    #[cfg(test)]
    Legacy(mpsc::UnboundedSender<ExternalReply>),
}

impl ReplySender {
    fn for_call(&self, id: u32) -> Self {
        #[cfg(not(any(debug_assertions, feature = "test-transport")))]
        let _ = id;
        match self {
            Self::Settlement(sender) => {
                let sender = sender.clone();
                #[cfg(any(debug_assertions, feature = "test-transport"))]
                let sender = test_reply_gate(id, sender);
                Self::Settlement(sender)
            },
            #[cfg(test)]
            Self::Legacy(sender) => Self::Legacy(sender.clone()),
        }
    }

    fn host_call(self, id: u32, request: CallRequest) -> Result<HostCall, ScriptError> {
        match self {
            Self::Settlement(candidates) => {
                HostCall::external_with_settlement(id, request, candidates)
            },
            #[cfg(test)]
            Self::Legacy(replies) => HostCall::external(id, request, replies),
        }
    }
}

enum ReplyReceiver<'a> {
    Settlement {
        sink: &'a SdkEventSink,
        candidates: &'a mut mpsc::UnboundedReceiver<ExternalSettlement>,
    },
    #[cfg(test)]
    Legacy(&'a mut mpsc::UnboundedReceiver<ExternalReply>),
}

enum BridgeReply {
    Settlement(ExternalSettlement),
    #[cfg(test)]
    Legacy(ExternalReply),
}

impl<'a> ReplyReceiver<'a> {
    fn sink(&self) -> Option<&'a SdkEventSink> {
        match self {
            Self::Settlement { sink, .. } => Some(sink),
            #[cfg(test)]
            Self::Legacy(_) => None,
        }
    }

    async fn recv(&mut self) -> Option<BridgeReply> {
        match self {
            Self::Settlement { candidates, .. } => {
                candidates.recv().await.map(BridgeReply::Settlement)
            },
            #[cfg(test)]
            Self::Legacy(replies) => replies.recv().await.map(BridgeReply::Legacy),
        }
    }

    fn try_recv(&mut self) -> Option<BridgeReply> {
        match self {
            Self::Settlement { candidates, .. } => {
                candidates.try_recv().ok().map(BridgeReply::Settlement)
            },
            #[cfg(test)]
            Self::Legacy(replies) => replies.try_recv().ok().map(BridgeReply::Legacy),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Settlement { candidates, .. } => candidates.len(),
            #[cfg(test)]
            Self::Legacy(replies) => replies.len(),
        }
    }

    fn retire(&mut self) {
        match self {
            Self::Settlement { candidates, .. } => {
                candidates.close();
                while candidates.try_recv().is_ok() {}
            },
            #[cfg(test)]
            Self::Legacy(_) => {},
        }
    }
}

#[cfg(test)]
async fn bridge(
    session: &mut Session,
    events: &mpsc::UnboundedSender<ScriptEvent>,
    redactor: &Arc<Redactor>,
) -> Result<Option<Value>, ScriptError> {
    let (sender, mut replies) = mpsc::unbounded_channel();
    bridge_with_replies(
        session,
        events,
        redactor,
        ReplySender::Legacy(sender),
        ReplyReceiver::Legacy(&mut replies),
    )
    .await
}

async fn bridge_with_replies(
    session: &mut Session,
    events: &mpsc::UnboundedSender<ScriptEvent>,
    redactor: &Arc<Redactor>,
    sender: ReplySender,
    mut replies: ReplyReceiver<'_>,
) -> Result<Option<Value>, ScriptError> {
    let mut seq = HashMap::new();
    let mut in_flight = InFlight::default();
    let mut reply_count = 0;
    loop {
        match next_request(
            session,
            &mut in_flight,
            &mut replies,
            &mut reply_count,
            redactor,
        )
        .await?
        {
            Incoming::Call(call) => {
                let id = call.id;
                let (call, pending) = call
                    .prepare_with(&mut seq, sender.for_call(id), session, redactor)
                    .map_err(|err| protocol_error(&err))?;
                in_flight.calls.insert(id, pending);
                events
                    .send(ScriptEvent::Call(call))
                    .map_err(|_| ScriptError::Cancelled)?;
            },
            Incoming::Finish { output } => {
                in_flight
                    .settle_replies(session, &mut replies, redactor)
                    .await?;
                return Ok(output);
            },
            Incoming::Fail {
                message,
                error_type,
                stack,
            } => {
                in_flight
                    .settle_replies(session, &mut replies, redactor)
                    .await?;
                let message = if error_type.is_empty() {
                    message
                } else {
                    format!("{error_type}: {message}")
                };
                return Err(ScriptError::Exception { message, stack });
            },
            Incoming::ToolResult { id, ok, content } => {
                session.callbacks.resolve(id, CallbackReply { ok, content });
            },
            Incoming::HookResult { id, abort } => session.resolve_hook(id, abort),
            Incoming::Cancel { id } => {
                in_flight.cancel(id, &session.callbacks, session.hooks.as_deref());
            },
            Incoming::Start(_) => {
                return Err(ScriptError::Engine(
                    "SDK run was already started".to_string(),
                ));
            },
        }
    }
}

async fn next_request(
    session: &mut Session,
    in_flight: &mut InFlight,
    replies: &mut ReplyReceiver<'_>,
    reply_count: &mut usize,
    redactor: &Redactor,
) -> Result<Incoming, ScriptError> {
    let request = loop {
        // Raw hosts can flood commands. Give inbound traffic a turn between reply batches,
        // and keep reading input while the single bridge frame in stdout is blocked.
        if *reply_count == REPLY_BATCH {
            *reply_count = 0;
            match session.incoming.try_recv() {
                Ok(request) => break request,
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(ScriptError::Cancelled),
                Err(mpsc::error::TryRecvError::Empty) => {},
            }
        }
        let writing = in_flight.writing.is_some();
        let settling = in_flight.settling.is_some();
        let sink = replies.sink();
        tokio::select! {
            biased;
            () = session.out.broken() => return Err(stdout_stopped()),
            result = in_flight.wait_written(), if writing => { result?; }
            capacity = reserve_settlement(sink), if settling => {
                let candidate = in_flight.settling.take().expect("reserved for a settlement");
                in_flight.commit_reply(capacity?, redactor, candidate)?;
            },
            Some(reply) = replies.recv(), if !writing && !settling => {
                in_flight.receive_reply(&session.out, redactor, reply)?;
                *reply_count += 1;
            },
            request = session.incoming.recv() => break request.ok_or(ScriptError::Cancelled)?,
            Some(call) = session.callback_calls.recv(), if !writing && !settling => {
                in_flight.queue_callback(&session.out, &session.callbacks, call)?;
                *reply_count = 0;
            },
        }
    };
    request.map_err(|err| protocol_error(&err))
}

// Native regression hosts hold only the second call's real reply.
#[cfg(any(debug_assertions, feature = "test-transport"))]
fn test_reply_gate<T: Send + 'static>(
    id: u32,
    replies: mpsc::UnboundedSender<T>,
) -> mpsc::UnboundedSender<T> {
    use std::io::Read;
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};

    if id != 2 {
        return replies;
    }
    let Some(port) = std::env::var("ORNO_TEST_SDK_REPLY_GATE")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
    else {
        return replies;
    };
    let (held, mut incoming) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let Some(reply) = incoming.recv().await else {
            return;
        };
        let released = tokio::task::spawn_blocking(move || -> io::Result<()> {
            let bound = Duration::from_secs(4);
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            let mut stream = TcpStream::connect_timeout(&address, bound)?;
            stream.set_read_timeout(Some(bound))?;
            tracing::debug!(target: "orno_sdk_test", "SDK fixture holds reply");
            stream.read_exact(&mut [0])
        })
        .await;
        match released {
            Ok(Ok(())) => drop(replies.send(reply)),
            error => tracing::warn!(?error, "SDK fixture failed to release its gated reply"),
        }
    });
    held
}

/// Calls whose replies have yet to be written, keyed by call id.
#[derive(Default)]
struct InFlight {
    calls: HashMap<u32, PendingCall>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<u32>,
    writing: Option<BridgeWrite>,
    settling: Option<ExternalSettlement>,
    reply_window: Arc<ReplyWindow>,
}

struct PendingCall {
    kind: HostKind,
    node_id: Arc<str>,
    structured_reply: Option<Arc<StructuredReply>>,
    agent: Option<AgentCall>,
}

struct AgentCall {
    cancel: CancelHandle,
    deltas: Option<Arc<SdkDeltas>>,
}

struct BridgeWrite {
    reply_id: Option<u32>,
    flushed: oneshot::Receiver<io::Result<bool>>,
}

#[derive(Default)]
pub(super) struct ReplyWindow(Mutex<ReplyPhase>);

#[derive(Default)]
enum ReplyPhase {
    #[default]
    Live,
    Grace(Instant),
    Retired,
}

impl ReplyWindow {
    fn lock(&self) -> MutexGuard<'_, ReplyPhase> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn retire_grace(&self) {
        let mut phase = self.lock();
        if matches!(*phase, ReplyPhase::Grace(_)) {
            *phase = ReplyPhase::Retired;
        }
    }

    fn is_open(&self) -> bool {
        match *self.lock() {
            ReplyPhase::Live => true,
            ReplyPhase::Grace(deadline) => Instant::now() < deadline,
            ReplyPhase::Retired => false,
        }
    }

    fn try_start(&self, write: impl FnOnce() -> io::Result<usize>) -> io::Result<Option<usize>> {
        let phase = self.lock();
        match *phase {
            ReplyPhase::Retired => Ok(None),
            ReplyPhase::Grace(deadline) if Instant::now() >= deadline => Ok(None),
            // A positive write owns the rest of this frame. Hold the lock only
            // for the first nonblocking attempt, including when it accepts zero bytes.
            _ => write().map(Some),
        }
    }

    fn retry_at(&self, now: Instant, retry_at: Instant) -> Instant {
        match *self.lock() {
            ReplyPhase::Live => retry_at,
            ReplyPhase::Grace(deadline) => retry_at.min(deadline),
            ReplyPhase::Retired => now,
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        // Signal-driven teardown can abort the bridge without polling settlement again.
        self.reply_window.retire_grace();
    }
}

impl InFlight {
    fn cancel(&mut self, id: u32, hub: &CallbackHub, hooks: Option<&SdkHooks>) {
        let Some(PendingCall {
            agent: Some(AgentCall { cancel, .. }),
            node_id,
            ..
        }) = self.calls.get(&id)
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
        if let Some(hooks) = hooks {
            hooks.cancel_node(node_id);
        }
        self.cancelled.insert(id);
        tracing::debug!(sdk.call_id = id, "SDK agent call cancelled");
    }

    fn receive_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        reply: BridgeReply,
    ) -> Result<(), ScriptError> {
        match reply {
            BridgeReply::Settlement(candidate) if !candidate.has_terminal_event() => {
                self.queue_reply(out, redactor, candidate.into_reply())
            },
            BridgeReply::Settlement(candidate) => {
                self.settling = Some(candidate);
                Ok(())
            },
            #[cfg(test)]
            BridgeReply::Legacy(reply) => self.queue_reply(out, redactor, reply),
        }
    }

    fn commit_reply(
        &mut self,
        slot: SettlementSlot<'_>,
        redactor: &Redactor,
        candidate: ExternalSettlement,
    ) -> Result<(), ScriptError> {
        let SettlementSlot {
            sink,
            mut seq,
            permit,
        } = slot;
        let id = candidate.reply().id;
        let call = self.reply_call(id)?;
        let deltas = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref());
        let commit = |tail: Result<(bool, Option<StdoutFrame>)>,
                      snapshot: &RedactionSnapshot<'_>| {
            let (deltas_safe, tail) = tail?;
            let (disposition, line) =
                call.encode_settlement_reply(snapshot, &candidate, deltas_safe)?;
            let mut event = candidate.node_finished(disposition);
            ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
            let envelope = EventEnvelope::new(*seq + 1, event);
            let (frames, protocol_failure) =
                self.prepare_settlement_frames(&envelope, tail, line)?;
            let (admitted, receipt) = sink.out.enqueue_settlement_with(permit, frames, |push| {
                if self.reply_window.is_open() {
                    candidate.commit(|_| push().map(|()| disposition))
                } else {
                    Ok(false)
                }
            })?;
            if admitted {
                *seq += 1;
                sink.note_terminal(envelope.event);
                if let Some(error) = protocol_failure {
                    return Err(error);
                }
            }
            Ok(receipt)
        };
        let result = if let Some(deltas) = deltas {
            deltas.finish_for_settlement(redactor, commit)
        } else {
            redactor.with_snapshot(|snapshot| commit(Ok((true, None)), snapshot))
        };
        let receipt = result.map_err(|error| {
            if sink.out.is_broken() {
                stdout_stopped()
            } else {
                protocol_error(&error)
            }
        })?;
        self.writing = receipt.map(|flushed| BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn prepare_settlement_frames(
        &self,
        envelope: &EventEnvelope,
        tail: Option<StdoutFrame>,
        line: Result<Vec<u8>>,
    ) -> serde_json::Result<(SettlementFrames, Option<anyhow::Error>)> {
        let event = SdkEventSink::encode_event(envelope)?;
        let (tail, reply, protocol_failure) = match line {
            Ok(line) => {
                let gate = FrameGate::Reply(Arc::clone(&self.reply_window));
                (tail, Some(StdoutFrame::new(line, gate)), None)
            },
            Err(error) => (None, None, Some(error)),
        };
        Ok((SettlementFrames { event, tail, reply }, protocol_failure))
    }

    fn queue_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        mut reply: ExternalReply,
    ) -> Result<(), ScriptError> {
        let id = reply.id;
        let call = self.reply_call(id)?;
        let deltas_safe = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref())
            .map_or(Ok(true), SdkDeltas::finish)
            .map_err(|err| protocol_error(&err))?;
        let flushed = redactor
            .with_snapshot(|snapshot| {
                let line = call.encode_original_reply(snapshot, &mut reply, deltas_safe, true)?;
                let line = match line {
                    Some(line) => line,
                    None => call.encode_privacy_failure(snapshot, reply, &call.node_id)?,
                };
                let frame =
                    StdoutFrame::new(line, FrameGate::Reply(Arc::clone(&self.reply_window)));
                out.enqueue_frame(frame).map_err(Into::into)
            })
            .map_err(|error| {
                if out.is_broken() {
                    stdout_stopped()
                } else {
                    protocol_error(&error)
                }
            })?;
        self.writing = Some(BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn reply_call(&self, id: u32) -> Result<&PendingCall, ScriptError> {
        let call = self
            .calls
            .get(&id)
            .ok_or_else(|| ScriptError::Engine("SDK reply has no in-flight call".to_string()))?;
        if !matches!(
            call.kind,
            HostKind::Agent | HostKind::Cmd | HostKind::Worktree | HostKind::Merge
        ) {
            return Err(ScriptError::Engine(format!(
                "unsupported SDK reply kind `{}`",
                call.kind.as_str()
            )));
        }
        Ok(call)
    }

    fn queue_callback(
        &mut self,
        out: &SdkOut,
        hub: &Arc<CallbackHub>,
        call: CallbackCall,
    ) -> Result<(), ScriptError> {
        let id = call.id;
        if let Some(message) = callback_frame(hub, call) {
            let frame = StdoutFrame::json(
                &message,
                FrameGate::Callback {
                    id,
                    hub: Arc::clone(hub),
                },
            )
            .map_err(|error| protocol_error(&error.into()))?;
            let flushed = out
                .enqueue_frame(frame)
                .map_err(|error| protocol_error(&error.into()))?;
            self.writing = Some(BridgeWrite {
                reply_id: None,
                flushed,
            });
        }
        Ok(())
    }

    async fn wait_written(&mut self) -> Result<bool, ScriptError> {
        let write = self.writing.as_mut().expect("a bridge frame is pending");
        let written = wait_for_flush(&mut write.flushed)
            .await
            .map_err(|err| protocol_error(&err))?;
        if written && let Some(id) = write.reply_id {
            self.calls.remove(&id);
            self.cancelled.remove(&id);
        }
        self.writing = None;
        Ok(written)
    }

    /// Stops callback dispatch and gives cancelled calls time to reply before failing
    /// callbacks whose frames have already been written.
    #[cfg(test)]
    async fn settle(
        &mut self,
        session: &mut Session,
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        self.settle_replies(session, &mut ReplyReceiver::Legacy(replies), redactor)
            .await
    }

    async fn settle_replies(
        &mut self,
        session: &mut Session,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        if let Some(hooks) = &session.hooks {
            hooks.stop_dispatch();
        }
        let publication_deadline = session.out.deadline();
        let deadline = Instant::now() + CANCEL_SETTLE_GRACE;
        let deadline = publication_deadline.map_or(deadline, |limit| deadline.min(limit));
        // The bridge stops reading host frames after `finish` or `fail`, while the host still
        // reads ours, so a `tool_call` written now would run a host function for nothing.
        let cutoff = session.callbacks.close_dispatch();
        // The same grace applies to the live reply already in the writer's FIFO.
        *self.reply_window.lock() = ReplyPhase::Grace(deadline);
        let drained = tokio::select! {
            biased;
            result = timeout_at(deadline, self.drain_replies(&session.out, replies, redactor)) => {
                result.unwrap_or(Ok(()))
            },
            () = session.out.broken() => Err(stdout_stopped()),
        };
        self.reply_window.retire_grace();
        drop(self.settling.take());
        replies.retire();
        let drained = drained.and_then(|()| {
            if session.out.is_broken() {
                Err(stdout_stopped())
            } else {
                Ok(())
            }
        });
        if drained.is_err() {
            // Preserve accepted failures without enrolling work on a failed writer.
            cutoff.seal_admission();
        }
        if !self.cancelled.is_empty() {
            tracing::warn!(
                sdk.call_ids = ?self.cancelled,
                "cancelled SDK calls did not reply before the run ended"
            );
        }
        // Closing sent callbacks earlier could free their agents' slots ahead of earlier cancels.
        session.callbacks.finish_dispatch();
        // Issued refusals keep publication open, up to the run's absolute deadline.
        let _ = timeout_at(publication_deadline.unwrap_or(deadline), cutoff.release()).await;
        drained
    }

    async fn drain_replies(
        &mut self,
        out: &SdkOut,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let queued = replies.len();
        self.flush_reply(replies.sink(), redactor).await?;
        for _ in 0..queued {
            let Some(reply) = replies.try_recv() else {
                break;
            };
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink(), redactor).await? {
                return Ok(());
            }
        }
        while !self.cancelled.is_empty()
            && let Some(reply) = replies.recv().await
        {
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink(), redactor).await? {
                break;
            }
        }
        Ok(())
    }

    async fn flush_reply(
        &mut self,
        sink: Option<&SdkEventSink>,
        redactor: &Redactor,
    ) -> Result<bool, ScriptError> {
        if self.settling.is_some() {
            let slot = reserve_settlement(sink).await?;
            let candidate = self.settling.take().expect("reserved for a settlement");
            self.commit_reply(slot, redactor, candidate)?;
        }
        if self.writing.is_some() {
            self.wait_written().await
        } else {
            Ok(true)
        }
    }
}

impl PendingCall {
    fn encode_settlement_reply(
        &self,
        snapshot: &RedactionSnapshot<'_>,
        candidate: &ExternalSettlement,
        deltas_safe: bool,
    ) -> Result<(SettlementDisposition, Result<Vec<u8>>)> {
        let original = candidate.reply();
        let mut reply = ExternalReply {
            id: original.id,
            ok: original.ok,
            value: original.value.clone(),
        };
        if let Some(line) = self.encode_original_reply(snapshot, &mut reply, deltas_safe, false)? {
            Ok((SettlementDisposition::Original, Ok(line)))
        } else {
            Ok((
                SettlementDisposition::PrivacyBlocked,
                self.encode_privacy_failure(snapshot, reply, candidate.node_id()),
            ))
        }
    }

    fn encode_original_reply(
        &self,
        snapshot: &RedactionSnapshot<'_>,
        reply: &mut ExternalReply,
        deltas_safe: bool,
        allow_admission_error: bool,
    ) -> Result<Option<Vec<u8>>> {
        if (!reply.ok || deltas_safe) && self.protect_reply(reply, snapshot, allow_admission_error)
        {
            encode_reply(snapshot, reply)
        } else {
            Ok(None)
        }
    }

    fn encode_privacy_failure(
        &self,
        snapshot: &RedactionSnapshot<'_>,
        mut reply: ExternalReply,
        fallback_node_id: &str,
    ) -> Result<Vec<u8>> {
        let original_node_id = if reply.ok {
            None
        } else {
            reply.value["node_id"].as_str()
        };
        let node_id = original_node_id.unwrap_or(fallback_node_id);
        let failure = NodeFailure::PrivacyBlocked;
        let mut detail = serde_json::to_value(&failure).context("encoding SDK privacy failure")?;
        detail["message"] = Value::String(failure.message());
        detail["node_id"] = Value::String(node_id.to_owned());
        reply.ok = false;
        reply.value = detail;
        if self.protect_reply(&mut reply, snapshot, false)
            && let Some(line) = encode_reply(snapshot, &reply)?
        {
            return Ok(line);
        }
        // The call's identity may have become unsafe after dispatch.
        reply
            .value
            .as_object_mut()
            .expect("SDK privacy failure object")
            .remove("node_id");
        if self.protect_reply(&mut reply, snapshot, false)
            && let Some(line) = encode_reply(snapshot, &reply)?
        {
            return Ok(line);
        }
        bail!("SDK reply blocked by privacy rules")
    }

    fn protect_reply(
        &self,
        reply: &mut ExternalReply,
        snapshot: &RedactionSnapshot<'_>,
        allow_admission_error: bool,
    ) -> bool {
        let structured = self.structured_reply.as_deref().filter(|_| reply.ok);
        if structured.is_some() {
            let Some(text) = reply.value.get_mut("text") else {
                return false;
            };
            // Protect the answer first so both reply representations come from the same value.
            *text = Value::Null;
        }
        let valid_agent =
            |value: &Value| value.get("text").is_some() && value.get("state").is_some();
        let boundary = if reply.ok {
            match self.kind {
                HostKind::Agent => Boundary::Structured {
                    protected: &["/usage", "/finish_reason", "/transcript"],
                    is_valid: &valid_agent,
                },
                HostKind::Cmd => Boundary::Structured {
                    protected: &["/ok", "/exit_code", "/signal", "/timed_out"],
                    is_valid: &|value| value["stdout"].is_string() && value["stderr"].is_string(),
                },
                HostKind::Merge => Boundary::Content,
                _ => Boundary::Identity,
            }
        } else {
            Boundary::Structured {
                protected: &["/kind", "/node_id"],
                is_valid: &|value| valid_reply_failure(value, allow_admission_error),
            }
        };
        let transcript = if reply.ok && matches!(self.kind, HostKind::Agent) {
            take_array_contents(&mut reply.value, "transcript")
        } else {
            None
        };
        if !snapshot.protect_json(&mut reply.value, boundary) {
            return false;
        }
        if let Some(structured) = structured {
            let Some(text) = structured.safe_text(snapshot, &reply.value) else {
                return false;
            };
            reply.value["text"] = text;
        }
        if let Some(mut messages) = transcript {
            for message in &mut messages {
                if !protect_transcript_message(snapshot, message) {
                    return false;
                }
            }
            reply.value["transcript"] = Value::Array(messages);
        }
        true
    }
}

fn valid_reply_failure(value: &Value, allow_admission_error: bool) -> bool {
    value["message"].is_string()
        && (NodeFailure::deserialize(value).is_ok()
            || (allow_admission_error && CallAdmissionError::deserialize(value).is_ok()))
}

impl StructuredReply {
    fn safe_text(&self, snapshot: &RedactionSnapshot<'_>, reply: &Value) -> Option<Value> {
        let answer = reply.get("json")?;
        if !valid_output_schema(&self.schema, answer) {
            return None;
        }
        let canonical = answer.to_string();
        let safe = |text: String| {
            if serde_json::from_str::<Value>(&text).ok().as_ref() != Some(answer) {
                return None;
            }
            let mut text = Value::String(text);
            if !snapshot.protect_json(&mut text, Boundary::Identity) {
                return None;
            }
            if self.policy.pii.is_some() {
                let mut candidate = reply.clone();
                // Core checks the result and its transcript separately.
                if candidate["transcript"].is_array() {
                    candidate.as_object_mut()?.remove("transcript");
                }
                candidate["text"] = text.clone();
                // The snapshot already checked secrets. Do not reenter its redactor.
                let decision = privacy::apply(
                    Payload::Json(&mut candidate),
                    Boundary::Identity,
                    &self.policy,
                    None,
                );
                if decision.disposition != Disposition::Unchanged {
                    return None;
                }
            }
            Some(text)
        };
        if let Some(text) = safe(canonical.clone()) {
            return Some(text);
        }
        for spelling in JsonSpelling::ALTERNATES {
            let text = repair_json_spelling(snapshot, &canonical, None, spelling);
            // A collision can appear only after this JSON is encoded as the reply's text string.
            let quoted = serde_json::to_string(&text).expect("serializing JSON text");
            let alternate = repair_json_spelling(snapshot, &text, Some(&quoted), spelling);
            if let Some(text) = safe(alternate.into_owned()) {
                return Some(text);
            }
        }
        None
    }
}

fn take_array_contents(value: &mut Value, field: &str) -> Option<Vec<Value>> {
    value
        .get_mut(field)
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
}

/// Core has already applied PII rules. Recheck only secrets registered before admission.
fn protect_transcript_message(snapshot: &RedactionSnapshot<'_>, message: &mut Value) -> bool {
    let reasoning = take_array_contents(message, "reasoning");
    let keep_reasoning_key = reasoning.is_none()
        || snapshot.protect_json(
            &mut Value::String("reasoning".to_string()),
            Boundary::Identity,
        );
    let mut protected = vec!["/call_id".to_string()];
    if reasoning.is_some() {
        if keep_reasoning_key {
            protected.push("/reasoning".to_string());
        } else {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        }
    }
    if let Some(calls) = message.get("calls").and_then(Value::as_array) {
        for index in 0..calls.len() {
            protected.push(format!("/calls/{index}/call_id"));
            protected.push(format!("/calls/{index}/fn_name"));
        }
    }
    let protected = protected.iter().map(String::as_str).collect::<Vec<_>>();
    let boundary = Boundary::Structured {
        protected: &protected,
        is_valid: &|clean| OrnoChatMessage::deserialize(clean).is_ok(),
    };
    if !snapshot.protect_json(message, boundary) {
        return false;
    }
    if !keep_reasoning_key {
        return OrnoChatMessage::deserialize(&*message).is_ok();
    }
    if let Some(parts) = reasoning {
        let total = parts.len();
        let kept = keep_safe_reasoning(snapshot, parts);
        let edited = kept.len() != total;
        if edited && kept.is_empty() {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        } else {
            message["reasoning"] = Value::Array(kept);
        }
        return !edited || OrnoChatMessage::deserialize(&*message).is_ok();
    }
    true
}

fn keep_safe_reasoning(snapshot: &RedactionSnapshot<'_>, parts: Vec<Value>) -> Vec<Value> {
    let mut kept = Vec::with_capacity(parts.len());
    for mut part in parts {
        if snapshot.protect_json(&mut part, Boundary::Identity) {
            kept.push(part);
        } else if matches!(part["type"].as_str(), Some("text" | "signature")) {
            // Changing signed thinking invalidates the provider signature.
            return Vec::new();
        }
    }
    kept
}

struct SdkDeltas {
    id: u32,
    node_id: Arc<str>,
    out: SdkOut,
    redactor: Mutex<Option<DeltaRedactor>>,
}

impl SdkDeltas {
    fn send_text(&self, snapshot: &RedactionSnapshot<'_>, text: &str) -> Result<bool> {
        if text.is_empty() {
            return Ok(true);
        }
        let Some(frame) = self.encode_text(snapshot, text)? else {
            return Ok(false);
        };
        self.out.enqueue_line(frame).context(STDOUT_STOPPED)?;
        Ok(true)
    }

    fn encode_text(
        &self,
        snapshot: &RedactionSnapshot<'_>,
        text: &str,
    ) -> Result<Option<StdoutFrame>> {
        let mut node_id = Value::String(self.node_id.to_string());
        if !snapshot.protect_json(&mut node_id, Boundary::Identity) {
            return Ok(None);
        }
        let line = encode_frame(
            snapshot,
            &DeltaFrame {
                id: self.id,
                kind: "text",
                node_id: &self.node_id,
                text,
                frame_type: "delta",
            },
            &["id", "kind", "text", "node_id", "type", "delta"],
        )?;
        Ok(line.map(|line| StdoutFrame::new(line, FrameGate::None)))
    }

    fn finish(&self) -> Result<bool> {
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        redactor.take().map_or(Ok(false), |mut stream| {
            stream.finish_with_snapshot(|text, snapshot| self.send_text(snapshot, &text))
        })
    }

    fn finish_for_settlement<T>(
        &self,
        redactor: &Redactor,
        commit: impl FnOnce(Result<(bool, Option<StdoutFrame>)>, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        let stream = self
            .redactor
            .lock()
            .expect("SDK delta redactor poisoned")
            .take();
        let Some(mut stream) = stream else {
            return redactor.with_snapshot(|snapshot| commit(Ok((false, None)), snapshot));
        };
        stream.finish_with_snapshot(|text, snapshot| {
            let tail = if text.is_empty() {
                Ok((true, None))
            } else {
                self.encode_text(snapshot, &text)
                    .map(|frame| (frame.is_some(), frame))
            };
            commit(tail, snapshot)
        })
    }
}

impl StreamObserver for SdkDeltas {
    fn on_delta(&self, delta: &StreamDelta) {
        let StreamDelta::Text { text } = delta else {
            return;
        };
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        let Some(stream) = redactor.as_mut() else {
            return;
        };
        let admitted =
            stream.push_with_snapshot(text, |text, snapshot| self.send_text(snapshot, &text));
        if !matches!(admitted, Ok(true)) {
            // The redactor already counted these bytes; a later delta could join a different suffix.
            *redactor = None;
        }
        if let Err(err) = admitted {
            tracing::debug!(sdk.call_id = self.id, error = %err, "SDK delta encoding failed");
        }
    }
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
    /// Prepare the host call and any agent controls the bridge needs through its reply.
    #[cfg(test)]
    fn prepare(
        self,
        seq: &mut HashMap<String, u32>,
        replies: mpsc::UnboundedSender<ExternalReply>,
        session: &Session,
        redactor: &Arc<Redactor>,
    ) -> Result<(HostCall, PendingCall)> {
        self.prepare_with(seq, ReplySender::Legacy(replies), session, redactor)
    }

    fn prepare_with(
        self,
        seq: &mut HashMap<String, u32>,
        replies: ReplySender,
        session: &Session,
        redactor: &Arc<Redactor>,
    ) -> Result<(HostCall, PendingCall)> {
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
        let request = CallRequest {
            kind,
            name: self.name,
            seq: *ordinal,
            payload: self.payload,
            metadata: self.metadata,
        };
        let call = replies
            .host_call(self.id, request)
            .context("preparing SDK host call")?;
        let mut pending = PendingCall {
            kind,
            node_id: Arc::from(call.node_id()),
            structured_reply: None,
            agent: None,
        };
        if kind != HostKind::Agent {
            return Ok((call, pending));
        }
        pending.structured_reply = session.structured_replies.get(&call.name).cloned();
        let (handle, signal) = cancel_pair();
        let deltas = self.stream.then(|| {
            Arc::new(SdkDeltas {
                id: self.id,
                node_id: Arc::clone(&pending.node_id),
                out: session.out.clone(),
                redactor: Mutex::new(Some(DeltaRedactor::new(Arc::clone(redactor)))),
            })
        });
        let controls = CallControls {
            cancel: Some(signal),
            stream: deltas
                .clone()
                .map(|deltas| -> Arc<dyn StreamObserver> { deltas }),
        };
        pending.agent = Some(AgentCall {
            cancel: handle,
            deltas,
        });
        Ok((call.with_controls(controls), pending))
    }
}

fn present_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

fn stdout_stopped() -> ScriptError {
    ScriptError::Engine(STDOUT_STOPPED.to_string())
}

pub(super) async fn send_finished(out: &SdkOut, outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    wait_for_flush(send(out, &finished)?).await.map(drop)
}

pub(super) fn send(
    out: &SdkOut,
    message: &impl Serialize,
) -> Result<oneshot::Receiver<io::Result<bool>>> {
    let frame = StdoutFrame::json(message, FrameGate::None)?;
    Ok(out.enqueue_frame(frame)?)
}

async fn wait_for_flush(
    flushed: impl Future<Output = Result<io::Result<bool>, oneshot::error::RecvError>>,
) -> Result<bool> {
    flushed
        .await
        .context("SDK stdout writer stopped")?
        .context("writing an SDK run response")
}

#[cfg(test)]
fn event_sink(out: SdkOut) -> Arc<SdkEventSink> {
    SdkEventSink::new(out, None)
}

pub(super) struct SdkEventSink {
    out: SdkOut,
    redactor: Option<Arc<Redactor>>,
    seq: tokio::sync::Mutex<u64>,
    terminal: Mutex<TerminalEvents>,
}

#[derive(Default)]
struct TerminalEvents {
    finished: bool,
    failed_nodes: Vec<String>,
}

struct SettlementSlot<'a> {
    sink: &'a SdkEventSink,
    seq: tokio::sync::MutexGuard<'a, u64>,
    permit: OwnedSemaphorePermit,
}

async fn reserve_settlement(
    sink: Option<&SdkEventSink>,
) -> Result<SettlementSlot<'_>, ScriptError> {
    let sink = sink.expect("a settlement has a shared event sink");
    let seq = sink.seq.lock().await;
    let permit = sink
        .out
        .reserve_event()
        .await
        .map_err(|_| stdout_stopped())?;
    Ok(SettlementSlot { sink, seq, permit })
}

impl SdkEventSink {
    pub(super) fn new(out: SdkOut, redactor: Option<Arc<Redactor>>) -> Arc<Self> {
        Arc::new(Self {
            out,
            redactor,
            seq: tokio::sync::Mutex::new(0),
            terminal: Mutex::new(TerminalEvents::default()),
        })
    }

    fn encode_event(envelope: &EventEnvelope) -> serde_json::Result<StdoutFrame> {
        StdoutFrame::json(
            &EventFrame {
                frame_type: "event",
                event: envelope,
            },
            FrameGate::None,
        )
    }

    fn terminal(&self) -> MutexGuard<'_, TerminalEvents> {
        self.terminal.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn note_terminal(&self, event: Event) {
        match event {
            Event::NodeFinished {
                node_id, ok: false, ..
            } => {
                self.terminal().failed_nodes.push(node_id);
            },
            Event::RunFinished { .. } => self.terminal().finished = true,
            _ => {},
        }
    }

    pub(super) fn failed_nodes(&self) -> Vec<String> {
        self.terminal().failed_nodes.clone()
    }
}

#[async_trait]
impl EventSink for SdkEventSink {
    async fn record(&self, mut event: Event) {
        // Keep sequence assignment and enqueue ordered across concurrent producers.
        let mut seq = self.seq.lock().await;
        if let Event::RunFinished {
            ok,
            error,
            failed_nodes,
            ..
        } = &mut event
        {
            let terminal = self.terminal();
            if terminal.finished {
                return;
            }
            let interrupted =
                !*ok && error.is_none() && failed_nodes.iter().any(|id| id == "<interrupted>");
            failed_nodes.clone_from(&terminal.failed_nodes);
            if interrupted {
                failed_nodes.retain(|id| id != "<interrupted>");
                failed_nodes.push("<interrupted>".to_owned());
            }
        }
        let result = async {
            let permit = self.out.reserve_event().await?;
            let enqueue = |event| {
                let envelope = EventEnvelope::new(*seq + 1, event);
                let frame = Self::encode_event(&envelope)?;
                self.out.enqueue_reserved_event(permit, frame)?;
                Ok::<_, io::Error>(envelope.event)
            };
            let event = if let Some(redactor) = &self.redactor
                && matches!(event, Event::NodeFinished { .. })
            {
                redactor.with_snapshot(|snapshot| {
                    ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
                    enqueue(event)
                })?
            } else {
                enqueue(event)?
            };
            *seq += 1;
            self.note_terminal(event);
            Ok::<_, io::Error>(())
        }
        .await;
        if let Err(error) = result {
            tracing::debug!(%error, "SDK event publication stopped");
        }
    }
}

pub(super) struct StdoutFrame {
    line: Vec<u8>,
    gate: FrameGate,
}

pub(super) enum FrameGate {
    None,
    Reply(Arc<ReplyWindow>),
    Callback { id: u64, hub: Arc<CallbackHub> },
}

#[derive(Serialize)]
struct EventFrame<'a> {
    #[serde(rename = "type")]
    frame_type: &'static str,
    event: &'a EventEnvelope,
}

#[derive(Serialize)]
struct ReplyFrame<'a> {
    id: u32,
    ok: bool,
    #[serde(rename = "type")]
    frame_type: &'static str,
    value: &'a Value,
}

#[derive(Serialize)]
struct DeltaFrame<'a> {
    id: u32,
    kind: &'static str,
    node_id: &'a str,
    text: &'a str,
    #[serde(rename = "type")]
    frame_type: &'static str,
}

fn encode_reply(
    snapshot: &RedactionSnapshot<'_>,
    reply: &ExternalReply,
) -> Result<Option<Vec<u8>>> {
    encode_frame(
        snapshot,
        &ReplyFrame {
            id: reply.id,
            ok: reply.ok,
            frame_type: "reply",
            value: &reply.value,
        },
        &["id", "ok", "type", "reply", "value"],
    )
}

/// Screen the actual NDJSON line while registration is ordered behind its admission.
fn encode_frame(
    snapshot: &RedactionSnapshot<'_>,
    frame: &impl Serialize,
    fixed_metadata: &[&str],
) -> Result<Option<Vec<u8>>> {
    let mut line = serde_json::to_vec(frame).context("encoding SDK frame")?;
    line.push(b'\n');
    if snapshot.has_wire_match(&line, 0..line.len()) {
        // Fixed ASCII metadata appears verbatim in the canonical JSON.
        if fixed_metadata.iter().any(|value| {
            !snapshot.protect_json(&mut Value::String((*value).to_string()), Boundary::Identity)
        }) {
            return Ok(None);
        }
        let canonical = std::str::from_utf8(&line).expect("JSON is UTF-8");
        let Some(candidate) = repair_wire_line(snapshot, canonical) else {
            return Ok(None);
        };
        line = candidate;
    }
    Ok(Some(line))
}

fn repair_wire_line(snapshot: &RedactionSnapshot<'_>, canonical: &str) -> Option<Vec<u8>> {
    let mut shortest = None;
    for spelling in JsonSpelling::ALTERNATES {
        let Cow::Owned(alternate) = repair_json_spelling(snapshot, canonical, None, spelling)
        else {
            continue;
        };
        let alternate = alternate.into_bytes();
        if snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            consider_marker_encodings(snapshot, &alternate, &mut shortest);
        } else if shorter(shortest.as_deref(), alternate.len()) {
            if alternate.len() == canonical.len() + 1 {
                // Every spelling change adds at least a byte.
                return Some(alternate);
            }
            shortest = Some(alternate);
        }
    }
    consider_marker_encodings(snapshot, canonical.as_bytes(), &mut shortest);
    consider_single_escapes(snapshot, canonical, &mut shortest);
    shortest
}

fn shorter(shortest: Option<&[u8]>, len: usize) -> bool {
    shortest.is_none_or(|line| len < line.len())
}

fn consider_single_escapes(
    snapshot: &RedactionSnapshot<'_>,
    canonical: &str,
    shortest: &mut Option<Vec<u8>>,
) {
    const MAX_SCALAR_CHOICES: usize = 16;
    // A single edit must touch the first match. Cap the number of full rescans.
    let Some(matched) = first_wire_match(snapshot, canonical.as_bytes()) else {
        return;
    };
    let sites = json_edit_sites(canonical, false, JsonSpelling::LowerEscape)
        .skip_while(|site| site.source < matched.start)
        .take_while(|site| site.source < matched.end)
        .take(MAX_SCALAR_CHOICES);
    let mut candidate = canonical.to_owned();
    let mut escape = String::new();
    for site in sites {
        let ch = site.scalar.expect("scalar escape site");
        let source = site.source..site.source + ch.len_utf8();
        for spelling in [JsonSpelling::LowerEscape, JsonSpelling::UpperEscape] {
            escape.clear();
            write_json_escape(&mut escape, ch, spelling);
            if !shorter(
                shortest.as_deref(),
                canonical.len() + escape.len() - source.len(),
            ) {
                continue;
            }
            candidate.replace_range(source.clone(), &escape);
            if !snapshot.has_wire_match(candidate.as_bytes(), 0..candidate.len()) {
                *shortest = Some(candidate.as_bytes().to_vec());
            }
            candidate.replace_range(
                site.source..site.source + escape.len(),
                &canonical[source.clone()],
            );
        }
    }
}

fn consider_marker_encodings(
    snapshot: &RedactionSnapshot<'_>,
    line: &[u8],
    shortest: &mut Option<Vec<u8>>,
) {
    if !shorter(shortest.as_deref(), line.len() + 5) {
        return;
    }
    let encoded = std::str::from_utf8(line).expect("JSON is UTF-8");
    let mut markers = encoded
        .match_indices("***")
        .filter_map(|(offset, marker)| {
            snapshot
                .has_wire_match(line, offset..offset + marker.len())
                .then_some(offset)
        })
        .collect::<Vec<_>>();
    let Some(&first) = markers.first() else {
        return;
    };
    let prefix = &encoded[..first];
    if snapshot.has_wire_match(prefix.as_bytes(), 0..prefix.len()) {
        return;
    }
    markers.push(line.len());
    let suffixes = markers
        .windows(2)
        .map(|pair| &encoded[pair[0] + 3..pair[1]]);

    // Asterisks only occur inside JSON strings. Each marker scalar has three spellings.
    let stars = ["*", r"\u002a", r"\u002A"];
    let spellings: [String; 27] = std::array::from_fn(|variant| {
        [
            stars[variant / 9],
            stars[variant / 3 % 3],
            stars[variant % 3],
        ]
        .concat()
    });
    if let Some(alternate) =
        independent_marker_spelling(snapshot, prefix, suffixes.clone(), &spellings)
        && shorter(shortest.as_deref(), alternate.len())
        && !snapshot.has_wire_match(&alternate, 0..alternate.len())
    {
        *shortest = Some(alternate);
    }
    // A later match can invalidate an earlier greedy choice. Try uniform spellings as a fallback.
    for spelling in &spellings[1..] {
        let len = line.len() + (spelling.len() - 3) * (markers.len() - 1);
        if !shorter(shortest.as_deref(), len) {
            continue;
        }
        let mut alternate = Vec::with_capacity(len);
        alternate.extend_from_slice(prefix.as_bytes());
        for suffix in suffixes.clone() {
            alternate.extend_from_slice(spelling.as_bytes());
            alternate.extend_from_slice(suffix.as_bytes());
        }
        if !snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            *shortest = Some(alternate);
        }
    }
}

fn independent_marker_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    prefix: &str,
    suffixes: impl Iterator<Item = &'a str>,
    spellings: &[String],
) -> Option<Vec<u8>> {
    let mut candidate = prefix.as_bytes().to_vec();
    for suffix in suffixes {
        let start = candidate.len();
        let accepted = spellings.iter().any(|spelling| {
            candidate.truncate(start);
            candidate.extend_from_slice(spelling.as_bytes());
            candidate.extend_from_slice(suffix.as_bytes());
            !snapshot.has_wire_match(&candidate, start..candidate.len())
        });
        if !accepted {
            return None;
        }
    }
    Some(candidate)
}

#[derive(Clone, Copy)]
enum JsonSpelling {
    LowerEscape,
    UpperEscape,
    Space,
}

impl JsonSpelling {
    const ALTERNATES: [Self; 3] = [Self::Space, Self::LowerEscape, Self::UpperEscape];
}

struct JsonEdit {
    source: usize,
    wire: usize,
    scalar: Option<char>,
}

fn repair_json_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    source: &'a str,
    quoted: Option<&str>,
    spelling: JsonSpelling,
) -> Cow<'a, str> {
    let bytes = quoted
        .map_or(source, |text| &text[1..text.len() - 1])
        .as_bytes();
    let mut sites = json_edit_sites(source, quoted.is_some(), spelling).peekable();
    let mut alternate = String::new();
    let mut copied = 0;
    let mut scanned = 0;
    while let Some(matched) = first_wire_match(snapshot, &bytes[scanned..]) {
        let start = scanned + matched.start;
        let end = scanned + matched.end;
        while sites
            .next_if(|site| site.wire < start || site.wire == start && site.scalar.is_none())
            .is_some()
        {}
        let Some(site) = sites.next_if(|site| site.wire < end) else {
            scanned = start + 1;
            continue;
        };
        if alternate.is_empty() {
            alternate.reserve(source.len());
        }
        alternate.push_str(&source[copied..site.source]);
        let width = if let Some(ch) = site.scalar {
            write_json_escape(&mut alternate, ch, spelling);
            ch.len_utf8()
        } else {
            alternate.push(' ');
            0
        };
        copied = site.source + width;
        scanned = site.wire + width;
    }
    if alternate.is_empty() {
        Cow::Borrowed(source)
    } else {
        alternate.push_str(&source[copied..]);
        Cow::Owned(alternate)
    }
}

fn write_json_escape(out: &mut String, ch: char, spelling: JsonSpelling) {
    for unit in ch.encode_utf16(&mut [0; 2]) {
        if matches!(spelling, JsonSpelling::UpperEscape) {
            write!(out, r"\u{unit:04X}").expect("write to String");
        } else {
            write!(out, r"\u{unit:04x}").expect("write to String");
        }
    }
}

fn first_wire_match(snapshot: &RedactionSnapshot<'_>, bytes: &[u8]) -> Option<Range<usize>> {
    if !snapshot.has_wire_match(bytes, 0..bytes.len()) {
        return None;
    }
    // Narrow to the first matching byte without repeatedly scanning the safe prefix.
    let mut start = 0;
    let mut limit = bytes.len();
    while limit - start > 1 {
        let mid = usize::midpoint(start, limit);
        if snapshot.has_wire_match(bytes, start..mid) {
            limit = mid;
        } else {
            start = mid;
        }
    }
    // Find the earliest end, then the last possible start of a match ending there.
    let tail = &bytes[start..];
    let mut end = 1;
    while !snapshot.has_wire_match(&tail[..end], 0..end) {
        end = end.saturating_mul(2).min(tail.len());
    }
    let mut lower = end / 2 + 1;
    while lower < end {
        let mid = usize::midpoint(lower, end);
        if snapshot.has_wire_match(&tail[..mid], 0..mid) {
            end = mid;
        } else {
            lower = mid + 1;
        }
    }
    let mut first = 0;
    let mut limit = end;
    while limit - first > 1 {
        let mid = usize::midpoint(first, limit);
        if snapshot.has_wire_match(&tail[mid..end], 0..end - mid) {
            first = mid;
        } else {
            limit = mid;
        }
    }
    Some(start + first..start + end)
}

fn json_edit_sites(
    source: &str,
    quoted: bool,
    spelling: JsonSpelling,
) -> impl Iterator<Item = JsonEdit> {
    let mut wire_offset = 0;
    let mut in_string = false;
    let mut escaped = false;
    let mut digits = 0;
    let mut at_token_boundary = false;
    source.char_indices().filter_map(move |(source, ch)| {
        let wire = wire_offset;
        // Compact JSON has already escaped all controls. Quoting it doubles quotes and slashes.
        wire_offset += ch.len_utf8() + usize::from(quoted && matches!(ch, '"' | '\\'));
        let punctuation = matches!(ch, '{' | '}' | '[' | ']' | ':' | ',' | '"');
        let can_space = !in_string && (at_token_boundary || punctuation);
        let mut scalar = None;
        if digits > 0 {
            digits -= 1;
        } else if std::mem::take(&mut escaped) {
            if ch == 'u' {
                digits = 4;
            }
        } else if ch == '"' {
            in_string = !in_string;
        } else if in_string {
            escaped = ch == '\\';
            if !escaped {
                scalar = Some(ch);
            }
        }
        at_token_boundary = !in_string && punctuation;
        match spelling {
            JsonSpelling::Space => can_space.then_some(JsonEdit {
                source,
                wire,
                scalar: None,
            }),
            _ => scalar.map(|ch| JsonEdit {
                source,
                wire,
                scalar: Some(ch),
            }),
        }
    })
}

pub(super) fn stdout_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "SDK stdout remained backpressured at the run's wall_clock deadline",
    )
}

impl StdoutFrame {
    pub(super) fn new(line: Vec<u8>, gate: FrameGate) -> Self {
        Self { line, gate }
    }

    fn json(message: &impl Serialize, gate: FrameGate) -> serde_json::Result<Self> {
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        Ok(Self::new(line, gate))
    }

    pub(super) fn len(&self) -> usize {
        self.line.len()
    }

    fn write_step(
        &self,
        offset: usize,
        write: impl FnOnce() -> io::Result<usize>,
    ) -> io::Result<Option<usize>> {
        let result = if offset > 0 {
            write().map(Some)
        } else {
            match &self.gate {
                FrameGate::Callback { id, hub } => hub.try_start_frame(*id, write),
                FrameGate::Reply(window) => window.try_start(write),
                FrameGate::None => write().map(Some),
            }
        };
        match result {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(Some(0))
            },
            other => other,
        }
    }

    pub(super) fn write_to(
        &self,
        stdout: &mut impl Write,
        run_deadline: &OnceLock<Instant>,
        wait: impl FnMut(Duration),
    ) -> io::Result<bool> {
        self.write_with_clock(stdout, run_deadline, wait, Instant::now)
    }

    fn write_with_clock(
        &self,
        stdout: &mut impl Write,
        run_deadline: &OnceLock<Instant>,
        mut wait: impl FnMut(Duration),
        now: impl Fn() -> Instant,
    ) -> io::Result<bool> {
        let bytes = &self.line;
        let mut offset = 0;
        let mut waited = false;
        let expired = || {
            run_deadline
                .get()
                .is_some_and(|deadline| now() >= *deadline)
        };
        while offset < bytes.len() {
            let starting_callback = offset == 0 && matches!(self.gate, FrameGate::Callback { .. });
            let write = || {
                // This check runs under the hub lock for a callback's first byte.
                if expired() {
                    if starting_callback {
                        return Ok(0);
                    }
                    if waited || offset > 0 {
                        return Err(stdout_timeout());
                    }
                }
                stdout.write(&bytes[offset..])
            };
            match self.write_step(offset, write)? {
                None => return Ok(false),
                Some(0) if starting_callback && expired() => return Ok(false),
                // A Windows byte pipe can report a successful write of zero bytes when full.
                Some(0) => {
                    let now = now();
                    let mut retry_at = now + STDOUT_RETRY_INTERVAL;
                    if let Some(deadline) = run_deadline.get() {
                        retry_at = retry_at.min(*deadline);
                    }
                    if offset == 0
                        && let FrameGate::Reply(window) = &self.gate
                    {
                        retry_at = window.retry_at(now, retry_at);
                    }
                    waited = true;
                    if retry_at > now {
                        wait(retry_at - now);
                    }
                },
                Some(written) => offset += written,
            }
        }
        Ok(true)
    }
}

// U5d SDK settlement test region begin
#[cfg(test)]
pub(in crate::commands::run) mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::future::Future;
    use std::io::{self, BufRead, BufReader, Write};
    use std::pin::Pin;
    use std::process::{Command, Stdio};
    use std::sync::{Arc, OnceLock};
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::{Duration, Instant};

    use orno_core::agent::{HookAbort, HookContext, LlmCallKind, LoopHooks, cancel_pair};
    use orno_core::error::{ScriptError, ToolError};
    use orno_core::events::{BudgetKind, InMemorySink, Redactor, RunFailure};
    use orno_core::execution::{RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape};
    use orno_core::node::NodeRegistry;
    use orno_core::pipeline::{BashEnv, CallbackToolSpec};
    use orno_core::script::{ExternalReply, ScriptEvent};
    use orno_core::tool::{
        CallbackCall, CallbackHub, CallbackToolHandler, ToolHandler, ToolInvocation,
    };
    use serde_json::{Value, json};
    use tokio::sync::mpsc::{self, UnboundedReceiver};
    use tokio::sync::oneshot;
    use tokio::task::JoinSet;

    use super::{
        AgentCall, CANCEL_SETTLE_GRACE, FrameGate, HostKind, InFlight, Incoming, PendingCall,
        ReplyPhase, ReplyWindow, STDOUT_STOPPED, SdkOut, Session, StdoutFrame, bridge,
        callback_frame, wait_for_flush,
    };
    use crate::commands::run::sdk_hooks::{HookKind, SdkHooks};

    type Invoke<'a> = Pin<Box<dyn Future<Output = Result<String, ToolError>> + Send + 'a>>;

    #[cfg(unix)]
    pub(in crate::commands::run) fn signal_fixture_session(
        out: SdkOut,
        callbacks: Arc<CallbackHub>,
        callback_calls: UnboundedReceiver<CallbackCall>,
        hold_candidate: bool,
    ) -> (
        Session,
        oneshot::Sender<()>,
        UnboundedReceiver<super::ExternalSettlement>,
    ) {
        let (frames, incoming) = mpsc::channel(1);
        let (connection, disconnected) = oneshot::channel();
        let (fixture_candidate, held) = mpsc::unbounded_channel();
        let call = serde_json::from_value(json!({
            "type": "call", "id": 41, "kind": "cmd", "name": "failed", "payload": {}
        }))
        .expect("valid SDK fixture call");
        frames.try_send(Ok(call)).expect("queue the SDK call");
        tokio::spawn(async move {
            // Keep stdin connected until after the interrupt finishes.
            frames.closed().await;
        });
        (
            Session {
                run_id: "run_test".into(),
                disconnected,
                out,
                hooks: None,
                incoming,
                callbacks,
                callback_calls,
                structured_replies: HashMap::new(),
                fixture_candidate: hold_candidate.then_some(fixture_candidate),
            },
            connection,
            held,
        )
    }

    pub(in crate::commands::run) fn lookup(hub: &Arc<CallbackHub>) -> CallbackToolHandler {
        let spec: CallbackToolSpec = serde_json::from_value(json!({
            "description": "Look a user up by name.",
            "input_schema": {"type": "object"},
            "effect": "read_only"
        }))
        .expect("callback tool spec");
        CallbackToolHandler::new("lookup", &spec, Arc::clone(hub))
    }

    pub(in crate::commands::run) fn invocation(bash_env: &BashEnv) -> ToolInvocation<'_> {
        ToolInvocation::new("run_test", "helper#1", "c1", bash_env)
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

    #[derive(Default)]
    struct ControlledStdout {
        available: usize,
        bytes: Vec<u8>,
        attempts: usize,
    }

    impl Write for ControlledStdout {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.attempts += 1;
            if self.available == 0 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let count = self.available.min(bytes.len());
            self.bytes.extend_from_slice(&bytes[..count]);
            self.available -= count;
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            panic!("SDK writes must reach stdout without a buffered flush")
        }
    }

    #[tokio::test]
    async fn pending_callback_cannot_start_at_the_run_deadline() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
        let id = call.id;
        let frame = StdoutFrame::json(
            &callback_frame(&hub, call).expect("pending callback"),
            FrameGate::Callback {
                id,
                hub: Arc::clone(&hub),
            },
        )
        .expect("callback frame");
        let deadline = OnceLock::from(tokio::time::Instant::now());
        let mut stdout = ControlledStdout {
            available: usize::MAX,
            ..ControlledStdout::default()
        };

        let sent = frame
            .write_to(&mut stdout, &deadline, |_| panic!("stdout is writable"))
            .expect("expiry skips the callback without failing stdout");
        assert!(!sent, "a pending callback must not start after expiry");
        assert_eq!(stdout.attempts, 0);
        assert!(stdout.bytes.is_empty());
    }

    #[tokio::test]
    async fn callback_retry_at_the_deadline_preserves_closing_output() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
        let id = call.id;
        let frame = StdoutFrame::json(
            &callback_frame(&hub, call).expect("pending callback"),
            FrameGate::Callback {
                id,
                hub: Arc::clone(&hub),
            },
        )
        .expect("callback frame");
        let before = tokio::time::Instant::now();
        let limit = before + Duration::from_millis(1);
        let deadline = OnceLock::from(limit);
        let waited = std::cell::Cell::new(false);
        let sampled_retry = std::cell::Cell::new(false);
        let now = || {
            if waited.get() && sampled_retry.replace(true) {
                limit
            } else {
                before
            }
        };
        let mut stdout = ControlledStdout::default();
        let sent = frame
            .write_with_clock(
                &mut stdout,
                &deadline,
                |_| assert!(!waited.replace(true), "one capacity wait"),
                now,
            )
            .expect("a zero-byte callback must not fail stdout");
        assert!(!sent);
        assert!(waited.get() && sampled_retry.get());
        assert_eq!(stdout.attempts, 2);
        assert!(stdout.bytes.is_empty());

        stdout.available = usize::MAX;
        let finished =
            StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
                .expect("finished frame");
        assert!(
            finished
                .write_with_clock(
                    &mut stdout,
                    &deadline,
                    |_| panic!("stdout is writable"),
                    now
                )
                .expect("closing frame drains after the callback is skipped")
        );
        assert_eq!(stdout.bytes, finished.line);
    }

    #[tokio::test]
    async fn callback_cutoff_arbitrates_the_first_byte() {
        for available in [0, 1] {
            for cancel in [false, true] {
                let (hub, mut calls) = CallbackHub::new();
                let handler = lookup(&hub);
                let bash_env = BashEnv::default();
                let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
                let id = call.id;
                let frame = StdoutFrame::json(
                    &callback_frame(&hub, call).expect("pending callback"),
                    FrameGate::Callback {
                        id,
                        hub: Arc::clone(&hub),
                    },
                )
                .expect("callback frame");
                let bytes = frame.line.clone();
                let mut stdout = ControlledStdout {
                    available,
                    ..ControlledStdout::default()
                };
                let accepted = frame
                    .write_step(0, || stdout.write(&bytes))
                    .expect("one write attempt")
                    .expect("dispatch is still open");
                assert_eq!(accepted, available);

                if cancel {
                    hub.cancel_node("helper#1");
                } else {
                    let _cutoff = hub.close_dispatch();
                    assert_eq!(hub.is_pending(id), accepted > 0);
                }
                stdout.available = bytes.len();
                let rest = frame
                    .write_step(accepted, || stdout.write(&bytes[accepted..]))
                    .expect("retry");
                if available == 0 {
                    assert_eq!(rest, None);
                    assert!(stdout.bytes.is_empty());
                    assert_eq!(stdout.attempts, 1);
                } else {
                    assert_eq!(rest, Some(bytes.len() - accepted));
                    assert_eq!(stdout.bytes, bytes);
                }
            }
        }
    }

    #[test]
    fn queued_reply_stays_revocable_after_a_full_pipe_write() {
        let window = Arc::new(ReplyWindow::default());
        let frame = reply_frame(&window);
        let bytes = frame.line.clone();
        let mut stdout = ControlledStdout::default();
        assert_eq!(
            frame
                .write_step(0, || stdout.write(&bytes))
                .expect("full pipe"),
            Some(0)
        );
        *window.lock() = ReplyPhase::Grace(tokio::time::Instant::now());
        stdout.available = bytes.len();

        assert_eq!(
            frame
                .write_step(0, || stdout.write(&bytes))
                .expect("expired reply"),
            None
        );
        assert!(
            !frame
                .write_to(&mut stdout, &OnceLock::new(), |_| panic!(
                    "retired reply waited"
                ))
                .expect("revoked reply")
        );
        assert!(stdout.bytes.is_empty());
        assert_eq!(stdout.attempts, 1);
    }

    fn reply_frame(window: &Arc<ReplyWindow>) -> StdoutFrame {
        StdoutFrame::json(
            &json!({"type":"reply", "id":1, "ok":true, "value":"done"}),
            FrameGate::Reply(Arc::clone(window)),
        )
        .expect("reply frame")
    }

    #[test]
    fn reply_first_write_and_retirement_share_the_transition() {
        for available in [0, 1] {
            let window = Arc::new(ReplyWindow::default());
            *window.lock() = ReplyPhase::Grace(tokio::time::Instant::now() + STEP_BOUND);
            let frame = reply_frame(&window);
            let bytes = frame.line.clone();
            let mut stdout = ControlledStdout {
                available,
                ..ControlledStdout::default()
            };
            let (entered, attempting_write) = std::sync::mpsc::channel();
            let (proceed, may_write) = std::sync::mpsc::channel();
            let accepted = std::thread::scope(|scope| {
                let (frame, bytes, stdout) = (&frame, &bytes, &mut stdout);
                let writer = scope.spawn(move || {
                    frame.write_step(0, || {
                        entered.send(()).expect("signal first write attempt");
                        may_write
                            .recv_timeout(STEP_BOUND)
                            .expect("permit first write");
                        stdout.write(bytes)
                    })
                });
                attempting_write
                    .recv_timeout(STEP_BOUND)
                    .expect("enter writer");
                assert!(matches!(
                    window.0.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                ));
                proceed.send(()).expect("release the writer");
                window.retire_grace();
                writer
                    .join()
                    .expect("writer")
                    .expect("first write")
                    .expect("live reply")
            });

            assert_eq!(accepted, available);
            stdout.available = bytes.len();
            let rest = frame
                .write_step(accepted, || stdout.write(&bytes[accepted..]))
                .expect("write after retirement");
            if accepted == 0 {
                assert_eq!(rest, None);
                assert!(stdout.bytes.is_empty());
                assert_eq!(stdout.attempts, 1);
            } else {
                assert_eq!(rest, Some(bytes.len() - accepted));
                assert_eq!(stdout.bytes, bytes);
            }
        }
    }

    #[test]
    fn bridge_teardown_retires_a_reply_in_grace() {
        let bridge = InFlight::default();
        let frame = reply_frame(&bridge.reply_window);
        *bridge.reply_window.lock() = ReplyPhase::Grace(tokio::time::Instant::now() + STEP_BOUND);
        drop(bridge);

        let retired = frame
            .write_step(0, || panic!("retired reply must not write"))
            .expect("reply retirement");
        assert_eq!(retired, None);
    }

    #[test]
    fn expired_run_drains_only_immediately_writable_output() {
        let frame = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
            .expect("finished frame");
        let deadline = OnceLock::from(tokio::time::Instant::now());
        let bytes = frame.line.clone();
        let mut writable = ControlledStdout {
            available: bytes.len(),
            ..ControlledStdout::default()
        };
        assert!(
            frame
                .write_to(&mut writable, &deadline, |_| panic!(
                    "writable frame waited"
                ))
                .expect("writable stdout")
        );
        assert_eq!(writable.bytes, bytes);

        let mut blocked = ControlledStdout::default();
        let error = frame
            .write_to(&mut blocked, &deadline, |_| panic!("wait past deadline"))
            .expect_err("blocked stdout");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(blocked.attempts, 1);
        assert!(blocked.bytes.is_empty());
    }

    #[test]
    fn partial_frame_cannot_continue_past_the_run_deadline() {
        struct DeadlineWriter<'a> {
            deadline: &'a OnceLock<tokio::time::Instant>,
            bytes: Vec<u8>,
        }

        impl Write for DeadlineWriter<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if self.bytes.is_empty() {
                    self.bytes.push(bytes[0]);
                    self.deadline
                        .set(tokio::time::Instant::now())
                        .expect("run reached its deadline after one byte");
                    return Ok(1);
                }
                self.bytes.extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                panic!("SDK writes must reach stdout without a buffered flush")
            }
        }

        let deadline = OnceLock::new();
        let mut stdout = DeadlineWriter {
            deadline: &deadline,
            bytes: Vec::new(),
        };
        let frame = StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
            .expect("finished frame");
        let error = frame
            .write_to(&mut stdout, &deadline, |_| panic!("capacity was available"))
            .expect_err("deadline passed with an incomplete frame");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(stdout.bytes, b"{");
    }

    #[test]
    fn capacity_wait_cannot_resume_at_the_run_deadline() {
        struct CapacityWriter<'a> {
            writable: &'a std::cell::Cell<bool>,
            stdout: ControlledStdout,
        }

        impl Write for CapacityWriter<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if self.writable.get() {
                    self.stdout.available = bytes.len();
                }
                self.stdout.write(bytes)
            }

            fn flush(&mut self) -> io::Result<()> {
                self.stdout.flush()
            }
        }

        for available in [0, 1] {
            let deadline = OnceLock::new();
            let writable = std::cell::Cell::new(false);
            let mut writer = CapacityWriter {
                writable: &writable,
                stdout: ControlledStdout {
                    available,
                    ..ControlledStdout::default()
                },
            };
            let frame =
                StdoutFrame::json(&json!({"type": "finished", "ok": false}), FrameGate::None)
                    .expect("finished frame");
            let error = frame
                .write_to(&mut writer, &deadline, |_| {
                    deadline
                        .set(tokio::time::Instant::now())
                        .expect("one capacity wait");
                    writable.set(true);
                })
                .expect_err("capacity arrived too late");
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            assert_eq!(writer.stdout.bytes.len(), available);
            assert_eq!(writer.stdout.attempts, available + 1);
        }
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
            out: SdkOut::new(io::sink(), super::super::sdk_out::SDK_OUT_MAX_QUEUED_BYTES).unwrap(),
            hooks: None,
            incoming,
            callbacks: Arc::clone(hub),
            callback_calls: calls,
            structured_replies: HashMap::new(),
            #[cfg(unix)]
            fixture_candidate: None,
        };
        (session, frames)
    }

    fn register_agent(in_flight: &mut InFlight, node_id: &str) {
        let (cancel, _signal) = cancel_pair();
        in_flight.calls.insert(
            1,
            PendingCall {
                kind: HostKind::Agent,
                node_id: Arc::from(node_id),
                structured_reply: None,
                agent: Some(AgentCall {
                    cancel,
                    deltas: None,
                }),
            },
        );
    }

    async fn write_callback(out: &SdkOut, hub: &Arc<CallbackHub>, call: CallbackCall) {
        let mut in_flight = InFlight::default();
        in_flight
            .queue_callback(out, hub, call)
            .expect("queue callback");
        assert!(in_flight.wait_written().await.expect("write callback"));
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
            .downcast_ref::<io::Error>()
            .unwrap_or_else(|| panic!("expected the closed-hub failure, got `{source}`"));
        assert_eq!(io.kind(), io::ErrorKind::BrokenPipe, "{source}");
    }

    #[tokio::test]
    async fn failed_reply_drain_waits_only_for_accepted_publication() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (sent, waiting) = queued_call(&handler, &bash_env, &mut calls).await;
        hub.mark_sent(sent.id);
        let (mut session, _frames) = session(&hub, calls);
        let (_replies, mut replies) = mpsc::unbounded_channel();
        let (flush, flushed) = oneshot::channel();
        let mut in_flight = InFlight::default();
        drop(in_flight.writing.replace(super::BridgeWrite {
            reply_id: None,
            flushed,
        }));
        let redactor = Redactor::default();
        let mut settle = std::pin::pin!(in_flight.settle(&mut session, &mut replies, &redactor));
        assert!(
            settle
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let accepted = handler
            .invoke(invocation(&bash_env), json!({"q": "accepted"}))
            .await;
        assert_run_ended(&accepted);
        flush
            .send(Err(io::Error::other("stdout failed")))
            .expect("reply flush waiter");
        assert!(
            settle
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );

        let sent = tokio::time::timeout(STEP_BOUND, waiting)
            .await
            .expect("sent callback is refused during settlement");
        let late = handler
            .invoke(invocation(&bash_env), json!({"q": "late"}))
            .await;
        assert_run_ended(&sent);
        assert_run_ended(&late);
        drop(accepted);
        let result = settle
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(&result, Poll::Ready(Err(ScriptError::Engine(message)))
                if message == "writing an SDK run response"),
            "{result:?}"
        );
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
        let redactor = Arc::new(Redactor::default());
        let bridge = bridge(&mut session, &events, &redactor);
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

    const CANCEL_PROGRESS_CHILD: &str = "ORNO_TEST_SDK_CANCEL_PROGRESS_CHILD";
    const CANCEL_PROGRESS_MARKER: &str = "pending callback retired";

    #[derive(Default)]
    struct MarkRetirement(tokio::sync::Notify);

    impl Wake for MarkRetirement {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            writeln!(io::stdout().lock(), "{CANCEL_PROGRESS_MARKER}")
                .expect("mark cancellation amid the wire replies");
            self.0.notify_one();
        }
    }

    #[tokio::test]
    async fn inbound_cancel_progresses_during_repeated_reply_bursts() {
        if std::env::var_os(CANCEL_PROGRESS_CHILD).is_some() {
            // Libtest leaves its serial progress prefix on the current stdout line.
            writeln!(io::stdout().lock()).expect("separate the test harness from SDK replies");
            cancel_with_a_reply_backlog().await;
            return;
        }

        let (_, test_module) = module_path!().split_once("::").expect("test module name");
        let output = capture_cancel_progress(
            Command::new(std::env::current_exe().expect("current test binary"))
                .args([
                    "--exact",
                    &format!(
                        "{test_module}::inbound_cancel_progresses_during_repeated_reply_bursts"
                    ),
                    "--nocapture",
                ])
                .env(CANCEL_PROGRESS_CHILD, "1"),
        );
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 bridge output");
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (before, after) = stdout
            .split_once(CANCEL_PROGRESS_MARKER)
            .expect("cancellation retired the pending callback");
        assert!(!after.contains(CANCEL_PROGRESS_MARKER));
        let command_replies = |part: &str| {
            part.lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter_map(|frame| {
                    (frame["type"] == "reply")
                        .then(|| frame["id"].as_u64())
                        .flatten()
                })
                .filter(|&id| id != 1)
                .collect::<Vec<_>>()
        };
        let before_replies = command_replies(before);
        let after_replies = command_replies(after);
        let (before_count, after_count) = (before_replies.len(), after_replies.len());
        let mut reply_ids: Vec<_> = before_replies.into_iter().chain(after_replies).collect();
        reply_ids.sort_unstable();
        assert_eq!(reply_ids, (10..74).collect::<Vec<_>>(), "{stdout}");
        assert!(
            before_count > 0 && after_count > 0,
            "a ready backlog of 64 command replies should straddle the cancellation, got {before_count} before and {after_count} after"
        );
    }

    fn capture_cancel_progress(command: &mut Command) -> std::process::Output {
        use std::io::Read;

        let mut child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start bridge subprocess");
        let mut stdout = child.stdout.take().expect("subprocess stdout");
        let mut stderr = child.stderr.take().expect("subprocess stderr");
        std::thread::scope(|scope| {
            let replies = scope.spawn(|| {
                let mut bytes = Vec::new();
                stdout.read_to_end(&mut bytes).expect("read bridge replies");
                bytes
            });
            let diagnostics = scope.spawn(|| {
                let mut bytes = Vec::new();
                stderr
                    .read_to_end(&mut bytes)
                    .expect("read bridge diagnostics");
                bytes
            });
            let deadline = Instant::now() + STEP_BOUND;
            let status = loop {
                match child.try_wait() {
                    Ok(Some(status)) => break status,
                    Ok(None) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    },
                    result => {
                        drop(child.kill());
                        child.wait().expect("reap bridge subprocess");
                        panic!(
                            "bridge subprocess did not finish within {STEP_BOUND:?}: {result:?}"
                        );
                    },
                }
            };
            std::process::Output {
                status,
                stdout: replies.join().expect("reply reader"),
                stderr: diagnostics.join().expect("diagnostics reader"),
            }
        })
    }

    async fn cancel_with_a_reply_backlog() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (pending, mut invocation) = queued_call(&handler, &bash_env, &mut calls).await;
        let (mut session, frames) = session(&hub, calls);
        let (events, mut script) = mpsc::unbounded_channel();
        session.out = SdkOut::stdout().expect("SDK stdout");
        let out = session.out.clone();
        let redactor = Arc::new(Redactor::default());
        // Isolate bridge priority from Tokio's cooperative polling budget.
        let bridge = tokio::task::unconstrained(bridge(&mut session, &events, &redactor));
        tokio::pin!(bridge);
        frames
            .try_send(frame(json!({"type": "call", "id": 1, "kind": "agent",
                "name": "helper", "payload": {"prompt": "draft"}})))
            .expect("submit the cancellable agent");
        let Some(ScriptEvent::Call(agent)) =
            beside(bridge.as_mut(), "the bridge", script.recv()).await
        else {
            panic!("agent call never reached the runner");
        };

        enqueue_reply_backlog(bridge.as_mut(), &frames, &mut script, &out).await;
        frames
            .try_send(frame(json!({"type": "cancel", "id": 1})))
            .expect("submit the cancel during reply traffic");
        // Record the hub wake inside the bridge poll, before polling the waiter again.
        let retired = Arc::new(MarkRetirement::default());
        let waker = Waker::from(Arc::clone(&retired));
        assert!(
            invocation
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        beside(bridge.as_mut(), "the bridge", retired.0.notified()).await;
        let result = tokio::time::timeout(STEP_BOUND, invocation)
            .await
            .expect("retirement wakes the callback waiter");
        let Err(ToolError::Invocation { source, .. }) = result else {
            panic!("expected retirement for the pending callback, got {result:?}");
        };
        assert_eq!(
            source.to_string(),
            "callback retired because its agent call was cancelled"
        );
        assert!(!hub.is_pending(pending.id));
        agent.reject(&json!({"kind": "cancelled", "reason": "cancelled by the embedder"}));
        frames
            .try_send(frame(json!({"type": "finish", "output": "done"})))
            .expect("submit finish");
        let result = tokio::time::timeout(STEP_BOUND, bridge)
            .await
            .expect("finish progresses after reply traffic")
            .expect("successful finish");
        assert_eq!(result, Some(json!("done")));
    }

    async fn enqueue_reply_backlog<H>(
        mut bridge: Pin<&mut H>,
        frames: &mpsc::Sender<anyhow::Result<Incoming>>,
        script: &mut UnboundedReceiver<ScriptEvent>,
        out: &SdkOut,
    ) where
        H: Future<Output: std::fmt::Debug>,
    {
        let mut commands = Vec::new();
        for burst in 0..8 {
            for index in 0..8 {
                let id = 10 + burst * 8 + index;
                frames
                    .try_send(frame(json!({"type": "call", "id": id, "kind": "cmd",
                        "name": "command", "payload": {}})))
                    .expect("fill the inbound queue");
            }
            for _ in 0..8 {
                let Some(ScriptEvent::Call(command)) =
                    beside(bridge.as_mut(), "the bridge", script.recv()).await
                else {
                    panic!("command call never reached the runner");
                };
                commands.push(command);
            }
        }
        // Establish reply traffic before racing the remaining backlog with the inbound cancel.
        let mut commands = commands.into_iter();
        commands
            .next()
            .expect("first command")
            .resolve(&json!({"ok":true,"stdout":"done","stderr":""}));
        assert!(poll_once(&mut bridge).await.is_pending());
        tokio::time::timeout(
            STEP_BOUND,
            wait_for_flush(
                out.enqueue_frame(StdoutFrame::new(Vec::new(), FrameGate::None))
                    .unwrap(),
            ),
        )
        .await
        .expect("the first reply flushes before the cancel")
        .expect("the first reply reaches stdout");
        for command in commands {
            command.resolve(&json!({"ok":true,"stdout":"done","stderr":""}));
        }
    }

    #[tokio::test]
    async fn settle_drains_replies_only_and_leaves_queued_callbacks_unsent() {
        let (hub, calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (mut session, _frames) = session(&hub, calls);
        let mut in_flight = InFlight::default();
        register_agent(&mut in_flight, "drafter#1");
        in_flight.cancel(1, &hub, None);
        let mut sibling = handler.invoke(invocation(&bash_env), json!({"q": "ada"}));
        queue(&mut sibling).await;
        let (reply_tx, mut replies) = mpsc::unbounded_channel();

        {
            let redactor = Redactor::default();
            let settle = in_flight.settle(&mut session, &mut replies, &redactor);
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
        write_callback(&session.out, &hub, holder_call).await;
        assert!(hub.is_pending(holder_id), "sent callback is pending");
        let mut in_flight = InFlight::default();
        register_agent(&mut in_flight, "drafter#1");
        in_flight.cancel(1, &hub, None);
        let (reply_tx, mut replies) = mpsc::unbounded_channel();

        let redactor = Redactor::default();
        let mut settle = Box::pin(in_flight.settle(&mut session, &mut replies, &redactor));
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
        tokio::time::timeout(CANCEL_SETTLE_GRACE / 2, async {
            let (settled, ()) =
                tokio::join!(&mut settle, async { assert_run_ended(&holder.await) });
            settled
        })
        .await
        .expect("settlement ends when the cancelled reply is written")
        .expect("the cancelled reply is written");
        drop(settle);

        assert!(
            in_flight.cancelled.is_empty(),
            "the cancelled reply was written"
        );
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
        write_callback(&session.out, &hub, holder_call).await;
        let mut in_flight = InFlight::default();
        register_agent(&mut in_flight, "drafter#1");
        in_flight.cancel(1, &hub, None);
        // The sender stays alive, so only the grace can end the wait for call 1's reply.
        let (_reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
        let started = Instant::now();

        tokio::pin!(holder);
        {
            let redactor = Redactor::default();
            let settle = in_flight.settle(&mut session, &mut replies, &redactor);
            tokio::pin!(settle);
            let settled = beside(settle.as_mut(), "settlement", async {
                tokio::time::sleep(CANCEL_SETTLE_GRACE / 2).await;
            });
            beside(holder.as_mut(), "the sent callback", settled).await;
            let (settled, ()) = tokio::time::timeout(STEP_BOUND, async {
                tokio::join!(settle, async { assert_run_ended(&holder.await) })
            })
            .await
            .expect("the grace ends settlement and the sent callback");
            settled.expect("settlement ends without a protocol error");
        }

        assert!(
            started.elapsed() >= CANCEL_SETTLE_GRACE,
            "settlement ended after {:?}, before the {CANCEL_SETTLE_GRACE:?} grace",
            started.elapsed()
        );
        assert!(
            in_flight.cancelled.contains(&1),
            "call 1 never replied, yet settlement recorded its reply"
        );
        assert!(
            session.callback_calls.try_recv().is_err(),
            "settlement queued a callback for dispatch"
        );
    }

    const SLOW_HOST_REPLY_BYTES: usize = 8 * 1024 * 1024;

    async fn settle_with_a_large_queued_reply(preexisting: bool) {
        let (hub, calls) = CallbackHub::new();
        let (mut session, _frames) = session(&hub, calls);
        let mut in_flight = InFlight::default();
        register_agent(&mut in_flight, "cancelled#1");
        in_flight.cancel(1, &hub, None);
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        session.out = SdkOut::stdout().expect("SDK stdout");
        let out = session.out.clone();
        let redactor = Redactor::default();
        let payload =
            json!({"ok": true, "stdout": "x".repeat(SLOW_HOST_REPLY_BYTES), "stderr": ""});
        in_flight.calls.insert(
            2,
            PendingCall {
                kind: HostKind::Cmd,
                node_id: Arc::from("command#1"),
                structured_reply: None,
                agent: None,
            },
        );
        if preexisting {
            queue_prior_large_reply(&mut in_flight, &out, &redactor, &payload);
        } else {
            reply_tx
                .send(ExternalReply {
                    id: 2,
                    ok: true,
                    value: payload,
                })
                .expect("buffer the large reply before settlement");
        }
        let started = Instant::now();
        in_flight
            .settle(&mut session, &mut replies, &redactor)
            .await
            .expect("settlement succeeded");
        let elapsed = started.elapsed();
        assert!(
            in_flight.cancelled.contains(&1),
            "the cancelled call never replied"
        );
        writeln!(io::stderr().lock(), "settled {}", elapsed.as_micros())
            .expect("notify the host that settlement ended");
        tokio::time::timeout(
            STEP_BOUND,
            wait_for_flush(
                out.enqueue_frame(StdoutFrame::new(Vec::new(), FrameGate::None))
                    .unwrap(),
            ),
        )
        .await
        .expect("the writer processes its entire queue")
        .expect("stdout drains");
    }

    fn queue_prior_large_reply(
        in_flight: &mut InFlight,
        out: &SdkOut,
        redactor: &Redactor,
        payload: &Value,
    ) {
        // This earlier frame keeps the outstanding reply at zero bytes until grace expires.
        let frame = StdoutFrame::json(
            &json!({"type": "reply", "id": 2, "ok": true, "value": payload}),
            FrameGate::None,
        )
        .expect("prior reply");
        let _prior = out
            .enqueue_frame(frame)
            .expect("queue the frame in front of the cancelled reply");
        in_flight
            .queue_reply(
                out,
                redactor,
                ExternalReply {
                    id: 1,
                    ok: false,
                    value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
                },
            )
            .expect("queue the live reply before settlement");
    }

    fn start_slow_stdout_child(marker: &str) -> std::process::Child {
        let test = std::thread::current();
        Command::new(std::env::current_exe().expect("current test binary"))
            .args(["--exact", test.name().expect("test name"), "--nocapture"])
            .env(marker, "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start settlement subprocess")
    }

    fn read_settlement_time(
        stderr: BufReader<std::process::ChildStderr>,
        settled_tx: &std::sync::mpsc::Sender<Duration>,
    ) {
        for line in stderr.lines() {
            if let Some(elapsed) = line
                .expect("read subprocess stderr")
                .strip_prefix("settled ")
            {
                settled_tx
                    .send(Duration::from_micros(
                        elapsed.parse().expect("elapsed microseconds"),
                    ))
                    .expect("test awaits the settlement marker");
            }
        }
    }

    fn read_backpressured_reply(
        mut stdout: BufReader<std::process::ChildStdout>,
        started_tx: &std::sync::mpsc::Sender<()>,
        drain_rx: &std::sync::mpsc::Receiver<()>,
        drained_tx: &std::sync::mpsc::Sender<()>,
    ) {
        let mut prefix = Vec::new();
        stdout
            .read_until(b'{', &mut prefix)
            .expect("find reply start");
        assert_eq!(prefix.last(), Some(&b'{'), "the subprocess wrote no reply");
        started_tx
            .send(())
            .expect("test is waiting for the first bytes");
        drain_rx
            .recv_timeout(STEP_BOUND)
            .expect("host eventually starts reading");

        let mut line = String::from("{");
        stdout
            .read_line(&mut line)
            .expect("read the large queued reply");
        assert!(line.ends_with('\n'), "the queued reply is unterminated");
        let reply: Value = serde_json::from_str(&line).expect("the queued frame is intact");
        assert_eq!(reply["type"], "reply");
        assert_eq!(reply["id"], 2);
        assert_eq!(reply["ok"], true);
        let payload = reply["value"]["stdout"].as_str().expect("stdout");
        assert!(
            payload.len() == SLOW_HOST_REPLY_BYTES && payload.bytes().all(|byte| byte == b'x'),
            "the queued reply changed its payload"
        );
        line.clear();
        while stdout
            .read_line(&mut line)
            .expect("read through subprocess EOF")
            > 0
        {
            let tail = line
                .strip_suffix('\n')
                .expect("subprocess output must end with a newline")
                .trim_end_matches('\r');
            assert!(
                matches!(
                    tail,
                    "" | "ok"
                        | "test commands::run::sdk::tests::settle_counts_backpressured_queued_replies_in_the_cancel_grace ... ok"
                        | "test commands::run::sdk::tests::settle_expires_reply_queued_before_terminal ... ok"
                ) || slow_stdout_test_summary(tail),
                "unexpected output after the only reply: {tail}"
            );
            line.clear();
        }
        drained_tx.send(()).expect("test awaits full output");
    }

    fn slow_stdout_test_summary(line: &str) -> bool {
        line.strip_prefix("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; ")
            .and_then(|summary| summary.split_once(" filtered out; finished in "))
            .is_some_and(|(count, duration)| {
                count.parse::<usize>().is_ok()
                    && duration
                        .strip_suffix('s')
                        .and_then(|duration| duration.parse::<f64>().ok())
                        .is_some_and(|seconds| seconds.is_finite() && seconds >= 0.0)
            })
    }

    #[test]
    fn settle_counts_backpressured_queued_replies_in_the_cancel_grace() {
        assert_settlement_with_stdout_paused(false);
    }

    #[test]
    fn settle_expires_reply_queued_before_terminal() {
        assert_settlement_with_stdout_paused(true);
    }

    fn assert_settlement_with_stdout_paused(preexisting: bool) {
        const CHILD: &str = "ORNO_TEST_SDK_SLOW_STDOUT_CHILD";
        if std::env::var_os(CHILD).is_some() {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("settlement runtime")
                .block_on(settle_with_a_large_queued_reply(preexisting));
            return;
        }

        let mut child = start_slow_stdout_child(CHILD);
        let stdout = BufReader::new(child.stdout.take().expect("subprocess stdout"));
        let stderr = BufReader::new(child.stderr.take().expect("subprocess stderr"));
        let (started_tx, started) = std::sync::mpsc::channel();
        let (drain, drain_rx) = std::sync::mpsc::channel();
        let (drained_tx, drained) = std::sync::mpsc::channel();
        let (settled_tx, settled) = std::sync::mpsc::channel();
        let diagnostics = std::thread::spawn(move || read_settlement_time(stderr, &settled_tx));
        let reader = std::thread::spawn(move || {
            read_backpressured_reply(stdout, &started_tx, &drain_rx, &drained_tx);
        });

        started.recv_timeout(STEP_BOUND).unwrap_or_else(|error| {
            drop(child.kill());
            drop(child.wait());
            panic!("the queued reply never began: {error}");
        });
        let limit = CANCEL_SETTLE_GRACE + Duration::from_millis(750);
        // The host lets the frame finish only after the cancellation grace ended.
        let elapsed = settled.recv_timeout(limit).unwrap_or_else(|error| {
            drop(child.kill());
            drop(child.wait());
            panic!("settlement did not end within {limit:?} while the queued reply was backpressured: {error}");
        });
        if !(CANCEL_SETTLE_GRACE..=limit).contains(&elapsed) {
            drop(child.kill());
            drop(child.wait());
            panic!("settlement took {elapsed:?}, expected {CANCEL_SETTLE_GRACE:?} to {limit:?}");
        }
        drain
            .send(())
            .expect("host resumes reading the backpressured frame");
        drained.recv_timeout(STEP_BOUND).unwrap_or_else(|error| {
            drop(child.kill());
            drop(child.wait());
            panic!("the subprocess did not finish writing after the host resumed: {error}");
        });
        assert!(child.wait().expect("reap settlement subprocess").success());
        reader.join().expect("slow-reading host thread");
        diagnostics.join().expect("stderr reader thread");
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
            hooks: None,
            incoming,
            callbacks,
            callback_calls,
            structured_replies: HashMap::new(),
            #[cfg(unix)]
            fixture_candidate: None,
        };
        (session, requests)
    }

    #[tokio::test]
    async fn idle_bridge_returns_engine_error_after_one_stdout_write_failure() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct FailingWriter(Arc<AtomicUsize>);

        impl Write for FailingWriter {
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
    pub(in crate::commands::run) struct CapturedFrames(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for CapturedFrames {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    const SDK_HOOK_CONTEXT: HookContext<'static> = HookContext {
        run_id: "run_test",
        node_id: "helper#1",
        agent_name: "helper",
        depth: 0,
        iteration: 0,
    };

    async fn flush_hook_frames(out: &SdkOut) {
        // A receipt for the next FIFO frame makes the hook IDs readable without closing stdout.
        let barrier = StdoutFrame::json(&json!({"type": "barrier"}), FrameGate::None).unwrap();
        let receipt = out.enqueue_frame(barrier).expect("queue writer barrier");
        assert!(
            tokio::time::timeout(STEP_BOUND, wait_for_flush(receipt))
                .await
                .expect("flush the writer barrier")
                .expect("barrier was written")
        );
    }

    #[tokio::test]
    async fn sdk_hook_bridge_cancel_ignores_a_later_answer_for_that_call() {
        let capture = CapturedFrames::default();
        let out = SdkOut::new(capture.clone(), 4096).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        let hub = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out.clone()));
        session.hooks = Some(Arc::clone(&hub));
        let sibling = HookContext {
            node_id: "helper#2",
            ..SDK_HOOK_CONTEXT
        };
        let mut held = hub.before_llm_call(&SDK_HOOK_CONTEXT, LlmCallKind::Turn);
        let mut sibling = hub.before_llm_call(&sibling, LlmCallKind::Turn);
        assert_eq!(poll_once(&mut held).await, Poll::Pending);
        assert_eq!(poll_once(&mut sibling).await, Poll::Pending);

        flush_hook_frames(&out).await;
        let frames: Vec<Value> = std::str::from_utf8(&capture.0.lock().unwrap())
            .expect("UTF-8 SDK output")
            .lines()
            .map(|line| serde_json::from_str(line).expect("SDK frame"))
            .collect();
        let [held_frame, sibling_frame, marker] = frames.as_slice() else {
            panic!("expected the two hook frames and the barrier: {frames:?}");
        };
        assert_eq!(held_frame["node_id"], SDK_HOOK_CONTEXT.node_id);
        assert_eq!(sibling_frame["node_id"], "helper#2");
        assert_eq!(marker["type"], "barrier");

        for request in [
            frame(
                json!({"type": "call", "id": 41, "kind": "agent", "name": "helper",
                "payload": {"prompt": "Find Ada"}}),
            ),
            Ok(Incoming::Cancel { id: 41 }),
            Ok(Incoming::HookResult {
                id: held_frame["id"].as_u64().expect("held hook ID"),
                abort: Some("late".into()),
            }),
            Ok(Incoming::HookResult {
                id: sibling_frame["id"].as_u64().expect("sibling hook ID"),
                abort: None,
            }),
        ] {
            requests.try_send(request).expect("queue SDK request");
        }
        drop(requests);

        let (events, mut received) = mpsc::unbounded_channel();
        let redactor = Arc::new(Redactor::default());
        let result = tokio::time::timeout(STEP_BOUND, bridge(&mut session, &events, &redactor))
            .await
            .expect("bridge consumes every request before EOF");
        assert!(matches!(result, Err(ScriptError::Cancelled)), "{result:?}");
        let ScriptEvent::Call(call) = received.try_recv().expect("bridge admitted the call") else {
            panic!("expected the agent call");
        };
        assert_eq!(call.node_id(), SDK_HOOK_CONTEXT.node_id);
        assert_eq!(poll_once(&mut held).await, Poll::Pending);
        assert_eq!(poll_once(&mut sibling).await, Poll::Ready(Ok(())));
    }

    #[tokio::test]
    async fn sdk_hook_session_bridge_eof_fails_an_independently_held_hook_closed() {
        let out = SdkOut::new(io::sink(), 4096).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        let hub = Arc::new(SdkHooks::new(vec![HookKind::BeforeLlmCall], out));
        session.hooks = Some(Arc::clone(&hub));
        let mut waiter = hub.before_llm_call(&SDK_HOOK_CONTEXT, LlmCallKind::Turn);
        assert_eq!(poll_once(&mut waiter).await, Poll::Pending);

        let mut tasks = JoinSet::new();
        let _run = session
            .start(&mut tasks, Arc::new(Redactor::default()))
            .expect("start the SDK bridge");
        drop(requests);
        tokio::time::timeout(STEP_BOUND, tasks.join_next())
            .await
            .expect("the bridge exits after EOF")
            .expect("bridge task")
            .expect("bridge task exits normally");

        assert_eq!(
            poll_once(&mut waiter).await,
            Poll::Ready(Err(HookAbort::new("the SDK host disconnected")))
        );
    }

    struct PausedSettlementWriter {
        captured: CapturedFrames,
        reply_id: Option<u32>,
        gate: Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    }

    impl PausedSettlementWriter {
        fn start() -> (
            SdkOut,
            CapturedFrames,
            oneshot::Receiver<()>,
            std::sync::mpsc::Sender<()>,
        ) {
            Self::start_holding(None)
        }

        fn start_holding(
            reply_id: Option<u32>,
        ) -> (
            SdkOut,
            CapturedFrames,
            oneshot::Receiver<()>,
            std::sync::mpsc::Sender<()>,
        ) {
            let captured = CapturedFrames::default();
            let (entered, target_flush) = oneshot::channel();
            let (resume, release) = std::sync::mpsc::channel();
            let out = SdkOut::new(
                Self {
                    captured: captured.clone(),
                    reply_id,
                    gate: Some((entered, release)),
                },
                4096,
            )
            .expect("start writer");
            (out, captured, target_flush, resume)
        }

        fn is_target_flush(&self) -> bool {
            self.reply_id.is_none_or(|id| {
                let bytes = self.captured.0.lock().unwrap();
                bytes
                    .strip_suffix(b"\n")
                    .and_then(|bytes| bytes.rsplit(|byte| *byte == b'\n').next())
                    .and_then(|line| serde_json::from_slice::<Value>(line).ok())
                    .is_some_and(|frame| frame["type"] == "reply" && frame["id"] == id)
            })
        }
    }

    impl Write for PausedSettlementWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.captured.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.gate.is_some()
                && self.is_target_flush()
                && let Some((entered, release)) = self.gate.take()
            {
                entered.send(()).expect("signal selected flush");
                release
                    .recv_timeout(STEP_BOUND)
                    .expect("resume selected flush");
            }
            Ok(())
        }
    }

    const LATE_SETTLEMENT_TOKEN: &str = "opaque-late-settlement-fixture";

    struct SettlementFixture;

    #[async_trait::async_trait]
    impl orno_core::node::NodeExecutor for SettlementFixture {
        async fn execute(
            &self,
            _run_id: &str,
            id: &str,
            request: orno_core::node::NodeRequest,
        ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
            let orno_core::node::NodeRequest::Agent(agent) = request else {
                panic!("expected the SDK agent call");
            };
            if let Some(observer) = agent.controls.stream {
                observer.on_delta(&orno_core::llm::StreamDelta::Text {
                    text: LATE_SETTLEMENT_TOKEN.into(),
                });
            }
            Ok(orno_core::node::NodeResponse {
                node_id: id.into(),
                output: json!({"output": "fixture reply", "finish_reason": LATE_SETTLEMENT_TOKEN}),
            })
        }
    }

    fn settlement_runner(
        sink: Arc<dyn orno_core::events::EventSink>,
        redactor: Arc<Redactor>,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let plan = json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 10},
            "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
                "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                    "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
        });
        let inputs = ScriptRunInputs {
            run_id: "run_test".into(),
            spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: tokio::time::Instant::now(),
        };
        let mut registry = NodeRegistry::new();
        registry.register("agent", Arc::new(SettlementFixture));
        let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
        (runner, inputs)
    }

    #[tokio::test]
    async fn sdk_settlement_uses_registration_at_fifo_admission() {
        for (stream, after_admission) in [(false, false), (true, false), (true, true)] {
            assert_settlement_registration(stream, after_admission).await;
        }
    }

    const SETTLEMENT_STDERR: &str = "command failed: opaque-late-settlement-fixture";

    struct SettlementRepairFixture;

    #[async_trait::async_trait]
    impl orno_core::node::NodeExecutor for SettlementRepairFixture {
        async fn execute(
            &self,
            run_id: &str,
            id: &str,
            request: orno_core::node::NodeRequest,
        ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
            SettlementFixture.execute(run_id, id, request).await
        }

        async fn run_shell(
            &self,
            _run_id: &str,
            _id: &str,
            _request: orno_core::node::ShellNodeRequest,
        ) -> Result<orno_core::node::ShellOutput, orno_core::error::NodeError> {
            Ok(orno_core::node::ShellOutput {
                stdout: String::new(),
                stderr: SETTLEMENT_STDERR.into(),
                exit_code: Some(3),
                signal: None,
                timed_out: false,
            })
        }
    }

    const SDK_TIMEOUT_LIMIT_SECS: u64 = 3;
    const SDK_TIMEOUT_STDOUT: &str = "partial-out";
    const SDK_TIMEOUT_STDERR: &str = "partial-err";

    struct TimeoutSettlementFixture;

    #[async_trait::async_trait]
    impl orno_core::node::NodeExecutor for TimeoutSettlementFixture {
        async fn execute(
            &self,
            _run_id: &str,
            _id: &str,
            _request: orno_core::node::NodeRequest,
        ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
            panic!("expected a typed SDK command");
        }

        async fn run_shell(
            &self,
            _run_id: &str,
            _id: &str,
            request: orno_core::node::ShellNodeRequest,
        ) -> Result<orno_core::node::ShellOutput, orno_core::error::NodeError> {
            assert_eq!(
                request.timeout,
                Some(Duration::from_secs(SDK_TIMEOUT_LIMIT_SECS))
            );
            Ok(orno_core::node::ShellOutput {
                stdout: SDK_TIMEOUT_STDOUT.into(),
                stderr: SDK_TIMEOUT_STDERR.into(),
                exit_code: None,
                signal: None,
                timed_out: true,
            })
        }
    }

    #[tokio::test]
    async fn sdk_settlement_preserves_captured_timeout_output() {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        let (runner, inputs) = settlement_repair_runner(
            sink.clone(),
            redactor.clone(),
            &json!({"max_agent_calls": 1, "timeout_secs": 10}),
            Arc::new(TimeoutSettlementFixture),
        );
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlement, mut candidates) = mpsc::unbounded_channel();
        let (mut call, mut in_flight) = prepare_failed_command(41, 1, settlement);
        call.payload["timeout_secs"] = json!(SDK_TIMEOUT_LIMIT_SECS);
        events.send(ScriptEvent::Call(call)).expect("send call");
        let mut run = std::pin::pin!(
            runner.run_with(inputs, |_| { Ok(super::ScriptRun::external(incoming)) })
        );

        let candidate = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("timeout completed");
        let slot = settlement_slot(&sink).await;
        in_flight
            .commit_reply(slot, &redactor, candidate)
            .expect("admit timed-out command");
        wait_for_settlement_reply(&mut in_flight).await;
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after reply");
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, ["failed#1"]);
        assert_timeout_settlement_frames(&drain_captured_frames(&out, &captured));
    }

    fn assert_timeout_settlement_frames(frames: &[Value]) {
        let ordered: Vec<_> = frames
            .iter()
            .filter(|frame| {
                frame["type"] == "reply"
                    || matches!(
                        frame["event"]["event"]["type"].as_str(),
                        Some("node_timed_out" | "node_finished" | "run_finished")
                    )
            })
            .collect();
        let [timeout, terminal, reply, summary] = ordered.as_slice() else {
            panic!("expected one timeout, terminal event, reply and run summary: {ordered:?}");
        };
        let timeout = &timeout["event"]["event"];
        assert_eq!(timeout["type"], "node_timed_out");
        assert_eq!(timeout["node_id"], "failed#1");
        assert_eq!(timeout["limit_secs"], SDK_TIMEOUT_LIMIT_SECS);
        let terminal = &terminal["event"]["event"];
        assert_eq!(terminal["type"], "node_finished");
        assert_eq!(terminal["node_id"], "failed#1");
        assert_eq!(terminal["node_kind"], "cmd");
        assert_eq!(terminal["ok"], false);
        assert_eq!(
            terminal["failure"],
            json!({
                "kind": "timed_out",
                "limit_secs": SDK_TIMEOUT_LIMIT_SECS,
                "stderr_tail": SDK_TIMEOUT_STDERR,
            })
        );
        assert_eq!(
            **reply,
            json!({
                "type": "reply",
                "id": 41,
                "ok": true,
                "value": {
                    "ok": false,
                    "exit_code": null,
                    "signal": null,
                    "timed_out": true,
                    "stdout": SDK_TIMEOUT_STDOUT,
                    "stderr": SDK_TIMEOUT_STDERR,
                },
            })
        );
        let summary = &summary["event"]["event"];
        assert_eq!(summary["type"], "run_finished");
        assert_eq!(summary["failed_nodes"], json!(["failed#1"]));
    }

    fn settlement_repair_runner(
        sink: Arc<dyn orno_core::events::EventSink>,
        redactor: Arc<Redactor>,
        budget: &Value,
        executor: Arc<dyn orno_core::node::NodeExecutor>,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let plan = json!({
            "budget": budget,
            "commands": {"failed": {"argv": ["fixture"]}},
            "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
                "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                    "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
        });
        let inputs = ScriptRunInputs {
            run_id: "run_test".into(),
            spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: tokio::time::Instant::now(),
        };
        let mut registry = NodeRegistry::new();
        registry.register("agent", executor.clone());
        registry.register("shell", executor);
        let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
        (runner, inputs)
    }

    #[tokio::test]
    async fn sdk_settlement_redacts_failed_command_diagnostics_at_admission() {
        let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        let (runner, inputs) = settlement_repair_runner(
            sink.clone(),
            redactor.clone(),
            &json!({"max_agent_calls": 1, "timeout_secs": 10}),
            Arc::new(SettlementRepairFixture),
        );
        out.set_deadline(inputs.started_at + Duration::from_secs(10));
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlement, mut candidates) = mpsc::unbounded_channel();
        let (call, mut in_flight) = prepare_failed_command(41, 1, settlement);
        events.send(ScriptEvent::Call(call)).expect("send call");
        let mut run = std::pin::pin!(
            runner.run_with(inputs, |_| { Ok(super::ScriptRun::external(incoming)) })
        );
        let candidate = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("command completed");
        assert_eq!(candidate.reply().value["stderr"], SETTLEMENT_STDERR);
        tokio::time::timeout(STEP_BOUND, first_flush)
            .await
            .expect("writer starts")
            .expect("first flush held");
        let slot = reserve_after_checkpoint(&sink, async {
            redactor.register(LATE_SETTLEMENT_TOKEN);
        })
        .await;
        in_flight
            .commit_reply(slot, &redactor, candidate)
            .expect("admit failed command");
        resume.send(()).expect("resume writer");
        wait_for_settlement_reply(&mut in_flight).await;
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after reply");
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, ["failed#1"]);

        let frames = drain_captured_frames(&out, &captured);
        assert_late_diagnostic_frames(&frames);
        let bytes = captured.0.lock().unwrap();
        assert!(
            !std::str::from_utf8(&bytes)
                .unwrap()
                .contains(LATE_SETTLEMENT_TOKEN)
        );
    }

    fn assert_late_diagnostic_frames(frames: &[Value]) {
        let terminal = terminal_frames(frames);
        let [node, reply, summary] = terminal.as_slice() else {
            panic!("expected only the command finish, reply and run summary: {terminal:?}");
        };
        let node = &node["event"]["event"];
        assert_eq!(node["node_id"], "failed#1");
        assert_eq!(node["ok"], false);
        assert_eq!(node["failure"]["kind"], "node_payload_failure");
        assert_eq!(node["failure"]["exit_code"], 3);
        assert_eq!(reply["type"], "reply");
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["ok"], false);
        assert_eq!(reply["value"]["exit_code"], 3);
        assert_eq!(reply["value"]["stderr"], "command failed: ***");
        assert_eq!(node["failure"]["stderr_tail"], reply["value"]["stderr"]);
        assert_eq!(
            summary["event"]["event"]["failed_nodes"],
            json!(["failed#1"])
        );
    }

    fn prepare_failed_command(
        id: u32,
        seq: u32,
        settlement: mpsc::UnboundedSender<super::ExternalSettlement>,
    ) -> (super::HostCall, InFlight) {
        let call = super::HostCall::external_with_settlement(
            id,
            super::CallRequest {
                kind: HostKind::Cmd,
                name: "failed".into(),
                seq,
                payload: json!({}),
                metadata: orno_core::events::CallMetadata::default(),
            },
            settlement,
        )
        .expect("SDK command");
        let mut in_flight = InFlight::default();
        in_flight.calls.insert(
            id,
            PendingCall {
                kind: HostKind::Cmd,
                node_id: Arc::from(format!("failed#{seq}")),
                structured_reply: None,
                agent: None,
            },
        );
        (call, in_flight)
    }

    #[tokio::test]
    async fn duplicate_sequence_flushes_only_a_redacted_reply_and_retires_the_sdk_call() {
        let (out, captured, duplicate_flush, release_duplicate) =
            PausedSettlementWriter::start_holding(Some(42));
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        let (runner, inputs) = settlement_repair_runner(
            sink.clone(),
            redactor.clone(),
            &json!({"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 10}),
            Arc::new(SettlementRepairFixture),
        );
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlements, mut candidates) = mpsc::unbounded_channel();
        let (first, mut in_flight) = prepare_failed_command(41, 1, settlements.clone());
        let (duplicate, mut duplicate_flight) = prepare_failed_command(42, 1, settlements);
        in_flight.calls.extend(duplicate_flight.calls.drain());
        events
            .send(ScriptEvent::Call(first))
            .expect("first SDK call");

        let mut run =
            std::pin::pin!(runner.run_with(inputs, |_| Ok(super::ScriptRun::external(incoming))));
        let first = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("first candidate");
        let slot = settlement_slot(&sink).await;
        in_flight
            .commit_reply(slot, &redactor, first)
            .expect("commit the first reply");
        wait_for_settlement_reply(&mut in_flight).await;
        let seq_before = *sink.seq.lock().await;
        let failed_before = sink.failed_nodes();
        assert_eq!(failed_before, ["failed#1"]);

        events
            .send(ScriptEvent::Call(duplicate))
            .expect("duplicate SDK call");
        let duplicate = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("eventless rejection");
        let raw_message = receive_duplicate_sdk_reply(&mut in_flight, &sink, &redactor, duplicate);
        assert_duplicate_sdk_flush_is_held(&mut in_flight, &sink, &redactor, duplicate_flush).await;
        assert_eq!(*sink.seq.lock().await, seq_before);
        assert_eq!(sink.failed_nodes(), failed_before);
        complete_duplicate_sdk_flush(&mut in_flight, &sink, &redactor, release_duplicate).await;
        assert!(!in_flight.calls.contains_key(&42));
        assert_eq!(*sink.seq.lock().await, seq_before);
        assert_eq!(sink.failed_nodes(), failed_before);

        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after replies");
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, failed_before);
        assert_duplicate_sdk_fifo_frames(&drain_captured_frames(&out, &captured), &raw_message);
    }

    fn receive_duplicate_sdk_reply(
        in_flight: &mut InFlight,
        sink: &super::SdkEventSink,
        redactor: &Redactor,
        duplicate: super::ExternalSettlement,
    ) -> String {
        assert_eq!(duplicate.reply().id, 42);
        assert!(!duplicate.reply().ok);
        assert_eq!(duplicate.reply().value["kind"], "duplicate_node_id");
        assert_eq!(duplicate.reply().value["node_id"], "failed#1");
        let raw_message = duplicate.reply().value["message"]
            .as_str()
            .expect("typed message")
            .to_owned();
        redactor.register(&raw_message);
        in_flight
            .receive_reply(
                &sink.out,
                redactor,
                super::BridgeReply::Settlement(duplicate),
            )
            .expect("receive duplicate reply");
        raw_message
    }

    async fn assert_duplicate_sdk_flush_is_held(
        in_flight: &mut InFlight,
        sink: &super::SdkEventSink,
        redactor: &Redactor,
        duplicate_flush: oneshot::Receiver<()>,
    ) {
        {
            let mut flush = std::pin::pin!(in_flight.flush_reply(Some(sink), redactor));
            beside(flush.as_mut(), "duplicate reply flush", duplicate_flush)
                .await
                .expect("duplicate reply flush is held");
            assert!(
                poll_once(&mut flush).await.is_pending(),
                "flush_reply must wait for the writer's receipt"
            );
        }
        assert!(
            in_flight.calls.contains_key(&42),
            "ID stays live during flush"
        );
    }

    async fn complete_duplicate_sdk_flush(
        in_flight: &mut InFlight,
        sink: &super::SdkEventSink,
        redactor: &Redactor,
        release_duplicate: std::sync::mpsc::Sender<()>,
    ) {
        let mut flush = std::pin::pin!(in_flight.flush_reply(Some(sink), redactor));
        assert!(poll_once(&mut flush).await.is_pending());
        release_duplicate.send(()).expect("release duplicate flush");
        assert!(
            tokio::time::timeout(STEP_BOUND, flush)
                .await
                .expect("duplicate reply flush completes")
                .expect("duplicate reply is written")
        );
    }

    fn assert_duplicate_sdk_fifo_frames(frames: &[Value], raw_message: &str) {
        let nodes: Vec<_> = frames
            .iter()
            .filter(|frame| {
                matches!(
                    frame["event"]["event"]["type"].as_str(),
                    Some("node_started" | "node_finished")
                )
            })
            .collect();
        assert_eq!(nodes.len(), 2);
        assert_eq!(nodes[0]["event"]["event"]["type"], "node_started");
        assert_eq!(nodes[1]["event"]["event"]["type"], "node_finished");
        assert!(
            nodes
                .iter()
                .all(|frame| frame["event"]["event"]["node_id"] == "failed#1")
        );
        let terminal = terminal_frames(frames);
        let [_, accepted, duplicate, summary] = terminal.as_slice() else {
            panic!(
                "expected finish, accepted reply, duplicate reply and run summary: {terminal:?}"
            );
        };
        assert_eq!(accepted["id"], 41);
        assert_eq!(accepted["ok"], true);
        assert_eq!(accepted["value"]["exit_code"], 3);
        assert_eq!(duplicate["id"], 42);
        assert_eq!(duplicate["type"], "reply");
        assert_eq!(duplicate["ok"], false);
        assert_eq!(duplicate["value"]["message"], "***");
        assert_eq!(duplicate["value"]["node_id"], "failed#1");
        assert_eq!(duplicate["value"]["kind"], "duplicate_node_id");
        assert!(
            !serde_json::to_string(frames)
                .expect("SDK frame JSON")
                .contains(raw_message)
        );
        assert_eq!(
            summary["event"]["seq"],
            nodes[1]["event"]["seq"].as_u64().unwrap() + 1
        );
        assert_eq!(
            summary["event"]["event"]["failed_nodes"],
            json!(["failed#1"])
        );
    }

    fn terminal_frames(frames: &[Value]) -> Vec<&Value> {
        frames
            .iter()
            .filter(|frame| {
                frame["type"] == "reply"
                    || matches!(
                        frame["event"]["event"]["type"].as_str(),
                        Some("node_finished" | "run_finished")
                    )
            })
            .collect()
    }

    async fn settlement_slot(sink: &super::SdkEventSink) -> super::SettlementSlot<'_> {
        tokio::time::timeout(STEP_BOUND, super::reserve_settlement(Some(sink)))
            .await
            .expect("settlement gets a slot")
            .expect("reserve event capacity")
    }

    async fn wait_for_settlement_reply(in_flight: &mut InFlight) {
        assert!(
            tokio::time::timeout(STEP_BOUND, in_flight.wait_written())
                .await
                .expect("settlement reply flushes")
                .expect("write receipt")
        );
    }

    struct HoldRunnerFinish {
        sink: Arc<super::SdkEventSink>,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        published: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl super::EventSink for HoldRunnerFinish {
        async fn record(&self, event: super::Event) {
            let held = matches!(&event, super::Event::NodeFinished { node_id, .. } if node_id == "failed#1");
            if held {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.sink.record(event).await;
            if held {
                self.published.notify_one();
            }
        }
    }

    #[tokio::test]
    async fn sdk_settlement_orders_failed_nodes_by_mixed_publication() {
        assert_mixed_publication(false).await;
    }

    #[tokio::test]
    async fn sdk_settlement_preserves_runner_first_failure_order() {
        assert_mixed_publication(true).await;
    }

    async fn assert_mixed_publication(runner_first: bool) {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let sink = Arc::new(HoldRunnerFinish {
            sink: super::event_sink(out.clone()),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            published: tokio::sync::Notify::new(),
        });
        let redactor = Arc::new(Redactor::default());
        let (runner, inputs) = settlement_repair_runner(
            sink.clone(),
            redactor.clone(),
            &json!({"max_agent_calls": 1, "timeout_secs": 10}),
            Arc::new(SettlementRepairFixture),
        );
        let (events, incoming) = mpsc::unbounded_channel();
        let (first, mut retired) = mpsc::unbounded_channel();
        let (second, mut admitted) = mpsc::unbounded_channel();
        let (first_call, _) = prepare_failed_command(41, 1, first);
        let (second_call, mut in_flight) = prepare_failed_command(42, 2, second);
        events
            .send(ScriptEvent::Call(first_call))
            .expect("send first call");
        events
            .send(ScriptEvent::Call(second_call))
            .expect("send second call");

        let mut run = std::pin::pin!(
            runner.run_with(inputs, |_| { Ok(super::ScriptRun::external(incoming)) })
        );
        let first = beside(run.as_mut(), "run", retired.recv())
            .await
            .expect("first candidate");
        let second = beside(run.as_mut(), "run", admitted.recv())
            .await
            .expect("second candidate");
        drop(first);
        beside(run.as_mut(), "run", sink.entered.notified()).await;
        if runner_first {
            sink.release.notify_one();
            beside(run.as_mut(), "run", sink.published.notified()).await;
        }
        let slot = settlement_slot(&sink.sink).await;
        in_flight
            .commit_reply(slot, &redactor, second)
            .expect("admit the second command");
        wait_for_settlement_reply(&mut in_flight).await;
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after reply");
        if !runner_first {
            sink.release.notify_one();
        }
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");

        assert!(outcome.ok, "{outcome:?}");
        assert_mixed_publication_frames(&drain_captured_frames(&out, &captured), runner_first);
    }

    fn assert_mixed_publication_frames(frames: &[Value], runner_first: bool) {
        let terminal = terminal_frames(frames);
        let terminal = terminal.as_slice();
        let ([earlier, later], reply, summary) = match terminal {
            [earlier, later, reply, summary] if runner_first => ([earlier, later], reply, summary),
            [earlier, reply, later, summary] => ([earlier, later], reply, summary),
            _ => {
                panic!("expected two node finishes, one reply and one run summary: {terminal:?}");
            },
        };
        let published: Vec<_> = [earlier, later]
            .into_iter()
            .map(|frame| {
                let node = &frame["event"]["event"];
                assert_eq!(node["type"], "node_finished");
                assert_eq!(node["failure"]["kind"], "node_payload_failure");
                node["node_id"].as_str().expect("published node id")
            })
            .collect();
        assert_eq!(
            published,
            if runner_first {
                ["failed#1", "failed#2"]
            } else {
                ["failed#2", "failed#1"]
            },
            "fixture controls the publication order"
        );
        assert_eq!(reply["type"], "reply");
        assert_eq!(reply["id"], 42);
        assert_eq!(reply["value"]["exit_code"], 3);
        let summary = &summary["event"]["event"];
        assert_eq!(summary["type"], "run_finished");
        assert_eq!(summary["ok"], true);
        assert_eq!(summary["failed_nodes"], json!(published));
    }

    struct SettlementCharge {
        kind: BudgetKind,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        charged: tokio::sync::Notify,
    }

    impl SettlementCharge {
        fn new(kind: BudgetKind) -> Self {
            Self {
                kind,
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                charged: tokio::sync::Notify::new(),
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BudgetBoundary {
        BeforeCommit,
        WhileWaitingForCapacity,
        AtFifoEntry,
        AfterAdmission,
    }

    #[async_trait::async_trait]
    impl orno_core::node::NodeExecutor for SettlementCharge {
        async fn execute(
            &self,
            run_id: &str,
            id: &str,
            request: orno_core::node::NodeRequest,
        ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
            if id != "helper#2" {
                return SettlementFixture.execute(run_id, id, request).await;
            }
            let orno_core::node::NodeRequest::Agent(agent) = request else {
                panic!("expected the sibling agent");
            };
            let budget = agent.parent_budget.expect("sibling shares the run budget");
            self.started.notify_one();
            self.release.notified().await;
            let charge = match self.kind {
                BudgetKind::Tokens => budget.charge_tokens(2),
                BudgetKind::Cost => budget.charge_cost(2.0),
                kind => panic!("no sibling charge for {kind}"),
            };
            assert_eq!(charge, Err(self.kind));
            self.charged.notify_one();
            // The budget breach is observable before the sibling returns to the driver.
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn sdk_settlement_token_charge_before_admission_withholds_reply() {
        assert_settlement_budget(BudgetKind::Tokens, BudgetBoundary::BeforeCommit).await;
    }

    #[tokio::test]
    async fn sdk_settlement_cost_charge_before_admission_withholds_reply() {
        assert_settlement_budget(BudgetKind::Cost, BudgetBoundary::WhileWaitingForCapacity).await;
    }

    #[tokio::test]
    async fn sdk_settlement_deadline_before_admission_withholds_reply() {
        assert_settlement_budget(BudgetKind::WallClock, BudgetBoundary::AtFifoEntry).await;
    }

    #[tokio::test]
    async fn sdk_settlement_admission_survives_later_token_charge() {
        assert_settlement_budget(BudgetKind::Tokens, BudgetBoundary::AfterAdmission).await;
    }

    #[tokio::test]
    async fn sdk_settlement_admission_survives_later_cost_charge() {
        assert_settlement_budget(BudgetKind::Cost, BudgetBoundary::AfterAdmission).await;
    }

    #[tokio::test]
    async fn sdk_settlement_admission_survives_later_deadline() {
        assert_settlement_budget(BudgetKind::WallClock, BudgetBoundary::AfterAdmission).await;
    }

    async fn assert_settlement_budget(kind: BudgetKind, boundary: BudgetBoundary) {
        let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        let charge = Arc::new(SettlementCharge::new(kind));
        let wall_clock = kind == BudgetKind::WallClock;
        let timeout_secs = if wall_clock { 2 } else { 10 };
        let (runner, inputs) = settlement_repair_runner(
            sink.clone(),
            redactor.clone(),
            &json!({"max_agent_calls": 2, "timeout_secs": timeout_secs,
                "max_total_tokens": 1, "max_cost_usd": 1.0}),
            charge.clone(),
        );
        let deadline = inputs.started_at + Duration::from_secs(timeout_secs);
        out.set_deadline(deadline);
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlement, mut candidates) = mpsc::unbounded_channel();
        redactor.register("longer-seed-that-keeps-the-fixture-delta-buffered-until-settlement");
        let (call, in_flight) = prepare_settlement_call(&out, &redactor, true, settlement.clone());
        events.send(ScriptEvent::Call(call)).expect("send call");
        if !wall_clock {
            queue_budget_sibling(&events, settlement);
        }
        let mut run = std::pin::pin!(
            runner.run_with(inputs, |_| { Ok(super::ScriptRun::external(incoming)) })
        );
        let candidate = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("completed call");
        assert_eq!(candidate.reply().id, 41);
        assert!(candidate.reply().ok);
        if !wall_clock {
            beside(run.as_mut(), "run", charge.started.notified()).await;
        }
        tokio::time::timeout(STEP_BOUND, first_flush)
            .await
            .expect("writer starts")
            .expect("first flush held");
        // Keep the driver unpolled so only admission can veto.
        let breach = wait_for_budget_breach(&charge, deadline);
        commit_around_budget(
            boundary,
            BudgetAdmission {
                sink: &sink,
                redactor: &redactor,
                in_flight,
                candidate,
            },
            breach,
        )
        .await;
        resume.send(()).expect("resume writer");
        assert_run_budget_result(run, kind).await;
        assert_settlement_budget_frames(
            &drain_captured_frames(&out, &captured),
            Some(kind),
            boundary == BudgetBoundary::AfterAdmission,
        );
    }

    async fn wait_for_budget_breach(charge: &SettlementCharge, deadline: super::Instant) {
        if charge.kind == BudgetKind::WallClock {
            tokio::time::sleep_until(deadline).await;
        } else {
            charge.release.notify_one();
            tokio::time::timeout(STEP_BOUND, charge.charged.notified())
                .await
                .expect("sibling crosses limit");
        }
    }

    async fn assert_run_budget_result(
        run: impl Future<Output = super::ScriptRunOutcome>,
        kind: BudgetKind,
    ) {
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");
        assert!(
            matches!(outcome.error, Some(RunFailure::BudgetExceeded { budget_kind }) if budget_kind == kind),
            "{outcome:?}"
        );
    }

    struct BudgetAdmission<'a> {
        sink: &'a Arc<super::SdkEventSink>,
        redactor: &'a Arc<Redactor>,
        in_flight: InFlight,
        candidate: super::ExternalSettlement,
    }

    async fn commit_around_budget(
        boundary: BudgetBoundary,
        admission: BudgetAdmission<'_>,
        breach: impl Future<Output = ()>,
    ) {
        let BudgetAdmission {
            sink,
            redactor,
            mut in_flight,
            candidate,
        } = admission;
        match boundary {
            BudgetBoundary::BeforeCommit => {
                let slot = settlement_slot(sink).await;
                breach.await;
                in_flight
                    .commit_reply(slot, redactor, candidate)
                    .expect("retire after breach");
            },
            BudgetBoundary::WhileWaitingForCapacity => {
                let slot = reserve_after_checkpoint(sink, breach).await;
                in_flight
                    .commit_reply(slot, redactor, candidate)
                    .expect("retire after capacity wait");
            },
            BudgetBoundary::AtFifoEntry => {
                commit_across_deadline(in_flight, sink, redactor, candidate).await;
            },
            BudgetBoundary::AfterAdmission => {
                let slot = settlement_slot(sink).await;
                in_flight
                    .commit_reply(slot, redactor, candidate)
                    .expect("commit before breach");
                let mut receipt = std::pin::pin!(in_flight.wait_written());
                assert!(
                    std::future::poll_fn(|cx| Poll::Ready(receipt.as_mut().poll(cx)))
                        .await
                        .is_pending(),
                    "the accepted reply must still be blocked on flush"
                );
                breach.await;
            },
        }
    }

    fn queue_budget_sibling(
        events: &mpsc::UnboundedSender<ScriptEvent>,
        settlement: mpsc::UnboundedSender<super::ExternalSettlement>,
    ) {
        let sibling = super::HostCall::external_with_settlement(
            42,
            super::CallRequest {
                kind: HostKind::Agent,
                name: "helper".into(),
                seq: 2,
                payload: json!({"prompt": "charge the shared budget"}),
                metadata: orno_core::events::CallMetadata::default(),
            },
            settlement,
        )
        .expect("sibling call");
        events
            .send(ScriptEvent::Call(sibling))
            .expect("send sibling");
    }

    async fn reserve_after_checkpoint(
        sink: &super::SdkEventSink,
        checkpoint: impl Future<Output = ()>,
    ) -> super::SettlementSlot<'_> {
        let permits = super::super::sdk_out::tests::hold_available_event_permits(&sink.out);
        let mut waiting = std::pin::pin!(settlement_slot(sink));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        checkpoint.await;
        drop(permits);
        waiting.await
    }

    async fn commit_across_deadline(
        mut in_flight: InFlight,
        sink: &Arc<super::SdkEventSink>,
        redactor: &Arc<Redactor>,
        candidate: super::ExternalSettlement,
    ) {
        let deadline = sink.out.deadline().expect("shared run deadline");
        let (entered, resume) = super::super::sdk_out::tests::pause_settlement_admission(&sink.out);
        let sink = sink.clone();
        let redactor = redactor.clone();
        let commit = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current().block_on(async {
                let slot = settlement_slot(&sink).await;
                in_flight.commit_reply(slot, &redactor, candidate)
            })
        });
        tokio::time::timeout(STEP_BOUND, entered)
            .await
            .expect("settlement reached FIFO admission")
            .expect("admission checkpoint is live");
        assert!(
            super::Instant::now() < deadline,
            "settlement must reach FIFO admission before the run deadline"
        );
        tokio::time::sleep_until(deadline).await;
        assert!(super::Instant::now() >= deadline);
        resume.send(()).expect("resume FIFO admission");
        tokio::time::timeout(STEP_BOUND, commit)
            .await
            .expect("settlement ends")
            .expect("settlement thread")
            .expect("retire after the deadline");
    }

    /// `kind` is the run budget breached, `None` for a run that ends within it.
    fn assert_settlement_budget_frames(
        frames: &[Value],
        kind: Option<BudgetKind>,
        admitted_first: bool,
    ) {
        let terminal: Vec<_> = frames
            .iter()
            .filter(|frame| {
                let event = &frame["event"]["event"];
                matches!(frame["type"].as_str(), Some("reply" | "delta"))
                    || event["type"] == "run_finished"
                    || (event["type"] == "node_finished" && event["node_id"] == "helper#1")
            })
            .collect();
        let (node, summary) = if admitted_first {
            let [node, tail, reply, summary] = terminal.as_slice() else {
                panic!("expected node, tail, reply and run summary: {terminal:?}");
            };
            assert_eq!(tail["type"], "delta");
            assert_eq!(tail["id"], 41);
            assert_eq!(tail["node_id"], "helper#1");
            assert_eq!(tail["text"], LATE_SETTLEMENT_TOKEN);
            assert_eq!(reply["type"], "reply");
            assert_eq!(reply["id"], 41);
            assert_eq!(reply["ok"], true);
            assert_eq!(reply["value"]["text"], "fixture reply");
            (node, summary)
        } else {
            let [node, summary] = terminal.as_slice() else {
                panic!(
                    "expected node and run summary with no reply or delta after breach: {terminal:?}"
                );
            };
            (node, summary)
        };
        let node = &node["event"]["event"];
        assert_eq!(node["type"], "node_finished");
        assert_eq!(node["node_id"], "helper#1");
        assert_eq!(node["ok"], true);
        let summary = &summary["event"]["event"];
        assert_eq!(summary["type"], "run_finished");
        assert_eq!(summary["ok"], kind.is_none());
        match kind {
            Some(kind) => assert_eq!(
                summary["error"],
                json!({"kind": "budget_exceeded", "budget_kind": kind})
            ),
            None => assert!(
                summary.get("error").is_none(),
                "the run must not breach on raw tokens: {summary}"
            ),
        }
        assert!(
            !summary["failed_nodes"]
                .as_array()
                .unwrap()
                .contains(&json!("helper#1"))
        );
    }

    /// Answers once released with 12k prompt (`cache_reads` of them cached) and 3k completion tokens.
    struct CacheHitTransport {
        cache_reads: u32,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl orno_core::llm::LlmTransport for CacheHitTransport {
        async fn complete(
            &self,
            _req: orno_core::llm::LlmRequest,
        ) -> Result<orno_core::llm::LlmResponse, orno_core::error::LlmError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(orno_core::llm::LlmResponse {
                content: "sibling reply".into(),
                finish_reason: Some("stop".into()),
                usage: Some(orno_core::llm::Usage {
                    input_tokens: 12_000,
                    output_tokens: 3_000,
                    total_tokens: 15_000,
                    cache_read_tokens: Some(self.cache_reads),
                    ..Default::default()
                }),
                ..orno_core::llm::LlmResponse::default()
            })
        }
    }

    /// Runs the sibling `helper#2` through the real agent loop and executor, so its
    /// usage is weighted and charged by production code, then holds it open.
    struct WeightedSibling {
        transport: Arc<CacheHitTransport>,
        breaches: bool,
        run_budget: std::sync::Mutex<Option<Arc<orno_core::agent::BudgetScope>>>,
        result: std::sync::Mutex<
            Option<Result<orno_core::node::NodeResponse, orno_core::error::NodeError>>,
        >,
        charged: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl orno_core::node::NodeExecutor for WeightedSibling {
        async fn execute(
            &self,
            run_id: &str,
            id: &str,
            request: orno_core::node::NodeRequest,
        ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
            if id != "helper#2" {
                return SettlementFixture.execute(run_id, id, request).await;
            }
            let orno_core::node::NodeRequest::Agent(agent) = &request else {
                panic!("expected the sibling agent");
            };
            *self.run_budget.lock().unwrap() = agent.parent_budget.clone();
            let transport: Arc<dyn orno_core::llm::LlmTransport> = self.transport.clone();
            let agent = orno_core::agent::LoopAgent::with_defaults(
                transport,
                Arc::new(InMemorySink::new()),
            );
            let executor = orno_core::node::AgentExecutor::from_agent(Arc::new(agent));
            let result = executor.execute(run_id, id, request).await;
            // Checked by the test after the wake-up, so a wrong result fails with its own message.
            *self.result.lock().unwrap() = Some(result);
            self.charged.notify_one();
            // Held open so only the run budget, not this call's settlement, ends the run.
            std::future::pending().await
        }
    }

    impl WeightedSibling {
        /// `weighted` is the run's token spend once the sibling has charged.
        fn assert_charged(&self, weighted: u64) {
            let run_budget = self.run_budget.lock().unwrap().clone();
            let run_budget = run_budget.expect("the sibling shares the run budget");
            assert_eq!(
                run_budget.tokens_used(),
                weighted,
                "the run's weighted spend"
            );
            let result = self.result.lock().unwrap().take();
            let result = result.expect("the sibling recorded its result");
            if self.breaches {
                let Err(orno_core::error::NodeError::Execution { source, .. }) = result else {
                    panic!("the sibling must breach the run token budget: {result:?}");
                };
                assert!(
                    matches!(
                        source.downcast_ref::<orno_core::AgentError>(),
                        Some(orno_core::AgentError::BudgetExceeded {
                            kind: BudgetKind::Tokens
                        })
                    ),
                    "{source:?}"
                );
            } else {
                assert!(result.is_ok(), "the weighted spend fits: {result:?}");
            }
        }
    }

    // 12k prompt + 3k completion is 15k raw against the 10k run cap. Cache reads weigh a
    // tenth of the input price: 9k weigh 900, so the sibling spends 6.9k and fits; 3k weigh
    // 300, so 12.3k breaches, before the candidate's admission or after it.
    #[tokio::test]
    async fn sdk_settlement_weighted_token_charge_governs_admission() {
        for (cache_reads, boundary, breaches, weighted) in [
            (9_000, BudgetBoundary::BeforeCommit, false, 6_900),
            (3_000, BudgetBoundary::BeforeCommit, true, 12_300),
            (3_000, BudgetBoundary::AfterAdmission, true, 12_300),
        ] {
            assert_weighted_settlement(cache_reads, boundary, breaches, weighted).await;
        }
    }

    /// Streams the candidate `helper#1` while the queued cache-hit sibling `helper#2` charges.
    async fn assert_weighted_settlement(
        cache_reads: u32,
        boundary: BudgetBoundary,
        breaches: bool,
        weighted: u64,
    ) {
        let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        let sibling = Arc::new(WeightedSibling {
            transport: Arc::new(CacheHitTransport {
                cache_reads,
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            }),
            breaches,
            run_budget: std::sync::Mutex::new(None),
            result: std::sync::Mutex::new(None),
            charged: tokio::sync::Notify::new(),
        });
        let (runner, inputs) =
            weighted_settlement_runner(sink.clone(), redactor.clone(), sibling.clone());
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlement, mut candidates) = mpsc::unbounded_channel();
        redactor.register("longer-seed-that-keeps-the-fixture-delta-buffered-until-settlement");
        let (call, in_flight) = prepare_settlement_call(&out, &redactor, true, settlement.clone());
        events.send(ScriptEvent::Call(call)).expect("send call");
        queue_budget_sibling(&events, settlement);
        let mut run = std::pin::pin!(
            runner.run_with(inputs, |_| { Ok(super::ScriptRun::external(incoming)) })
        );
        let candidate = beside(run.as_mut(), "run", candidates.recv())
            .await
            .expect("completed call");
        assert_eq!(candidate.reply().id, 41);
        assert!(candidate.reply().ok);
        beside(run.as_mut(), "run", sibling.transport.started.notified()).await;
        tokio::time::timeout(STEP_BOUND, first_flush)
            .await
            .expect("writer starts")
            .expect("first flush held");
        let charge = async {
            sibling.transport.release.notify_one();
            tokio::time::timeout(STEP_BOUND, sibling.charged.notified())
                .await
                .expect("sibling charges its usage");
        };
        let admission = BudgetAdmission {
            sink: &sink,
            redactor: &redactor,
            in_flight,
            candidate,
        };
        commit_around_budget(boundary, admission, charge).await;
        sibling.assert_charged(weighted);
        resume.send(()).expect("resume writer");
        let frames = || drain_captured_frames(&out, &captured);
        assert_weighted_end(run, &events, frames, breaches, boundary).await;
    }

    async fn assert_weighted_end(
        run: impl Future<Output = super::ScriptRunOutcome>,
        events: &mpsc::UnboundedSender<ScriptEvent>,
        frames: impl FnOnce() -> Vec<Value>,
        breaches: bool,
        boundary: BudgetBoundary,
    ) {
        if breaches {
            assert_run_budget_result(run, BudgetKind::Tokens).await;
        } else {
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("finish after the admitted reply");
            let finished = tokio::time::timeout(STEP_BOUND, run)
                .await
                .expect("finish run");
            assert!(finished.error.is_none(), "{finished:?}");
        }
        assert_settlement_budget_frames(
            &frames(),
            breaches.then_some(BudgetKind::Tokens),
            !breaches || boundary == BudgetBoundary::AfterAdmission,
        );
    }

    fn weighted_settlement_runner(
        sink: Arc<dyn orno_core::events::EventSink>,
        redactor: Arc<Redactor>,
        executor: Arc<dyn orno_core::node::NodeExecutor>,
    ) -> (ScriptRunner, ScriptRunInputs) {
        let plan = json!({
            "budget": {"max_agent_calls": 2, "timeout_secs": 10, "max_total_tokens": 10_000},
            "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
                "price": {"input_usd_per_mtok": 10.0, "output_usd_per_mtok": 20.0,
                    "cache_read_usd_per_mtok": 1.0},
                "policy": {"max_iterations": 1, "max_total_tokens": 1_000_000, "max_tool_calls": 0,
                    "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
        });
        let inputs = ScriptRunInputs {
            run_id: "run_test".into(),
            spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: tokio::time::Instant::now(),
        };
        let mut registry = NodeRegistry::new();
        registry.register("agent", executor);
        let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
        (runner, inputs)
    }

    async fn assert_settlement_registration(stream: bool, after_admission: bool) {
        let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
        let sink = super::event_sink(out.clone());
        let redactor = Arc::new(Redactor::default());
        // Hold the whole model delta until the terminal batch, even before the late registration.
        redactor.register("separate-longer-opaque-seed-for-the-stream-fixture");
        let (events, incoming) = mpsc::unbounded_channel();
        let (settlement, mut candidates) = mpsc::unbounded_channel();
        let (call, mut in_flight) = prepare_settlement_call(&out, &redactor, stream, settlement);
        events.send(ScriptEvent::Call(call)).expect("send call");
        let (runner, inputs) = settlement_runner(sink.clone(), redactor.clone());
        let mut run =
            std::pin::pin!(runner.run_with(inputs, |_| Ok(super::ScriptRun::external(incoming))));
        let candidate = tokio::select! {
            result = &mut run => panic!("run ended before settlement: {result:?}"),
            candidate = candidates.recv() => candidate.expect("settlement candidate"),
        };
        assert!(candidate.reply().ok);
        assert_eq!(
            candidate.reply().value["finish_reason"],
            LATE_SETTLEMENT_TOKEN
        );
        tokio::time::timeout(STEP_BOUND, first_flush)
            .await
            .expect("first flush starts")
            .expect("writer signal");

        commit_with_registration(&mut in_flight, &sink, &redactor, candidate, after_admission)
            .await;
        resume.send(()).expect("resume flushing");
        assert!(
            tokio::time::timeout(STEP_BOUND, in_flight.wait_written())
                .await
                .expect("reply flushes")
                .expect("write receipt")
        );
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("host finishes after reply");
        let outcome = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("run finishes");
        assert!(outcome.ok, "{outcome:?}");
        assert_settlement_frames(
            &drain_captured_frames(&out, &captured),
            stream,
            after_admission,
        );
        let bytes = captured.0.lock().unwrap();
        let wire = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(
            wire.contains(LATE_SETTLEMENT_TOKEN),
            after_admission,
            "{wire}"
        );
    }

    fn prepare_settlement_call(
        out: &SdkOut,
        redactor: &Arc<Redactor>,
        stream: bool,
        settlement: mpsc::UnboundedSender<super::ExternalSettlement>,
    ) -> (super::HostCall, InFlight) {
        let pending = prepare_test_agent(out, redactor, stream);
        let observer = pending
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.clone());
        let mut in_flight = InFlight::default();
        in_flight.calls.insert(41, pending);
        let call = super::HostCall::external_with_settlement(
            41,
            super::CallRequest {
                kind: HostKind::Agent,
                name: "helper".into(),
                seq: 1,
                payload: json!({"prompt": "hello"}),
                metadata: orno_core::events::CallMetadata::default(),
            },
            settlement,
        )
        .expect("SDK call")
        .with_controls(super::CallControls {
            stream: observer.map(|observer| observer as Arc<dyn orno_core::llm::StreamObserver>),
            ..Default::default()
        });
        (call, in_flight)
    }

    async fn commit_with_registration(
        in_flight: &mut InFlight,
        sink: &super::SdkEventSink,
        redactor: &Redactor,
        candidate: super::ExternalSettlement,
        after_admission: bool,
    ) {
        if !after_admission {
            redactor.register(LATE_SETTLEMENT_TOKEN);
        }
        let slot = super::reserve_settlement(Some(sink))
            .await
            .expect("reserve event capacity");
        in_flight
            .commit_reply(slot, redactor, candidate)
            .expect("commit SDK settlement");
        if after_admission {
            redactor.register(LATE_SETTLEMENT_TOKEN);
        }
    }

    fn assert_settlement_frames(frames: &[Value], stream: bool, after_admission: bool) {
        let terminal: Vec<_> = frames
            .iter()
            .filter(|frame| {
                matches!(frame["type"].as_str(), Some("delta" | "reply"))
                    || matches!(
                        frame["event"]["event"]["type"].as_str(),
                        Some("node_finished" | "run_finished")
                    )
            })
            .collect();
        let (node, reply, run) = match terminal.as_slice() {
            [node, tail, reply, run] if stream => {
                assert_eq!(tail["type"], "delta");
                assert_eq!(tail["id"], 41);
                assert_eq!(tail["node_id"], "helper#1");
                assert_eq!(
                    tail["text"],
                    if after_admission {
                        LATE_SETTLEMENT_TOKEN
                    } else {
                        "***"
                    }
                );
                (node, reply, run)
            },
            [node, reply, run] if !stream => (node, reply, run),
            _ => panic!("expected one terminal event and reply per call: {terminal:?}"),
        };
        let node = &node["event"]["event"];
        let run = &run["event"]["event"];
        assert_eq!(node["type"], "node_finished");
        assert_eq!(node["node_id"], "helper#1");
        assert_eq!(node["ok"], after_admission);
        assert_eq!(reply["type"], "reply");
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], after_admission);
        assert_eq!(run["type"], "run_finished");
        assert_eq!(run["ok"], true);
        if after_admission {
            assert!(node["failure"].is_null(), "{node}");
            assert_eq!(reply["value"]["finish_reason"], LATE_SETTLEMENT_TOKEN);
            assert_eq!(reply["value"]["text"], "fixture reply");
            assert_eq!(run["failed_nodes"], json!([]));
        } else {
            assert_eq!(node["failure"], json!({"kind": "privacy_blocked"}));
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
            assert_eq!(reply["value"]["node_id"], "helper#1");
            assert!(reply["value"].get("text").is_none());
            assert_eq!(run["failed_nodes"], json!(["helper#1"]));
        }
    }

    #[tokio::test]
    async fn sdk_reply_rechecks_protected_fields_after_settlement() {
        let late_token = "tok-ABC123";
        let settled = json!({"text": "safe", "state": {}, "finish_reason": late_token});
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
        assert!(reply["value"]["message"].is_string());
        assert_eq!(reply["value"]["node_id"], "helper#1");
    }

    #[tokio::test]
    async fn sdk_reply_redacts_editable_transcript_content_after_settlement() {
        let late_token = "tok-ABC123";
        let settled = json!({
            "text": "safe", "state": {},
            "transcript": [{"role": "user", "content": format!("Use {late_token}")}],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["text"], "safe");
        assert_eq!(
            reply["value"]["transcript"],
            json!([{"role": "user", "content": "Use ***"}])
        );
    }

    #[tokio::test]
    async fn sdk_reply_rejects_a_late_secret_in_transcript_identity() {
        let late_token = "tok-ABC123";
        let settled = json!({
            "text": "safe", "state": {},
            "transcript": [
                {"role": "tool_calls",
                    "calls": [{"call_id": late_token, "fn_name": "Read", "fn_arguments": {}}]},
                {"role": "tool_result", "call_id": late_token, "content": "safe"},
            ],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
        assert_eq!(reply["value"]["node_id"], "helper#1");
    }

    #[tokio::test]
    async fn sdk_reply_drops_signed_reasoning_with_late_secret() {
        let late_token = "tok-ABC123";
        let call = json!({"call_id": "call-17", "fn_name": "Read", "fn_arguments": {}});
        let safe_turn = json!({
            "role": "tool_calls", "calls": [call],
            "reasoning": [{"type": "text", "text": "clean reasoning"},
                {"type": "signature", "signature": "clean signature"}],
        });
        let mut unsafe_turn = safe_turn.clone();
        unsafe_turn["reasoning"][0]["text"] = json!(late_token);
        let settled = json!({
            "text": "safe", "state": {}, "transcript": [safe_turn, unsafe_turn],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(
            reply["value"]["transcript"],
            json!([safe_turn, {"role": "tool_calls", "calls": [call]}])
        );
    }

    #[tokio::test]
    async fn sdk_reply_rechecks_the_output_schema_after_settlement() {
        let late_token = "tok-ABC123";
        let schema = json!({
            "type": "object",
            "required": ["answer"],
            "properties": {"answer": {"const": late_token}},
        });
        let settled = json!({"text": "safe", "state": {}, "json": {"answer": late_token}});
        assert!(super::valid_output_schema(&schema, &settled["json"]));
        let reply = reply_after_registration(settled, Some(schema), &[late_token]).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
    }

    #[tokio::test]
    async fn sdk_reply_preserves_equivalent_structured_text_after_registration() {
        let schema = json!({"type": "object", "required": ["answer"]});
        let answer = json!({"answer": "clean"});
        let settled = json!({"text": answer.to_string(), "state": {}, "json": answer});
        let cases = [
            (r#""answer":"#, answer.clone()),
            (r#"\"answer\":"#, answer.clone()),
            (r#"clean""#, answer),
            ("clean", json!({"answer": "***"})),
        ];
        for (late_token, admitted) in cases {
            let reply =
                reply_after_registration(settled.clone(), Some(schema.clone()), &[late_token])
                    .await;
            assert_eq!(reply["ok"], true);
            assert_eq!(reply["value"]["json"], admitted);
            let text = reply["value"]["text"].as_str().expect("structured text");
            assert!(!text.contains(late_token));
            assert_eq!(
                serde_json::from_str::<Value>(text).expect("valid structured text"),
                admitted
            );
        }
    }

    #[test]
    fn sdk_reply_keeps_clean_command_output_within_fifo_after_wire_repair() {
        command_output_within_fifo(&[r#"true,"type""#], &"x".repeat(1500));
    }

    #[test]
    fn sdk_reply_finds_an_alternate_scalar_within_fifo() {
        command_output_within_fifo(&[r#"fixturetail""#, r"\u0066ixture"], "fixturetail");
    }

    #[test]
    fn sdk_reply_uses_a_single_edit_for_overlapping_matches_within_fifo() {
        command_output_within_fifo(&[r#""x***"#, r#"***y""#], "x***y");
    }

    fn command_output_within_fifo(late_tokens: &[&str], stdout: &str) {
        let redactor = Redactor::default();
        for token in late_tokens {
            redactor.register(token);
        }
        let captured = CapturedFrames::default();
        let value = json!({"ok": true, "stdout": stdout, "stderr": "y".repeat(1500)});
        let canonical = serde_json::to_string(&super::ReplyFrame {
            id: 41,
            ok: true,
            frame_type: "reply",
            value: &value,
        })
        .unwrap();
        assert!(late_tokens.iter().any(|token| canonical.contains(token)));
        // Allow the newline and one alternate scalar escape above the compact reply size.
        let out = SdkOut::new(captured.clone(), canonical.len() + 6).expect("start writer");
        let mut in_flight = InFlight::default();
        in_flight.calls.insert(
            41,
            PendingCall {
                kind: HostKind::Cmd,
                node_id: Arc::from("fixture#1"),
                structured_reply: None,
                agent: None,
            },
        );
        in_flight
            .queue_reply(
                &out,
                &redactor,
                ExternalReply {
                    id: 41,
                    ok: true,
                    value: value.clone(),
                },
            )
            .expect("command reply");
        assert_eq!(
            out.shutdown(Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );
        let bytes = captured.0.lock().unwrap();
        let wire = std::str::from_utf8(&bytes).unwrap();
        assert!(!late_tokens.iter().any(|token| wire.contains(token)));
        let reply: Value = serde_json::from_str(wire).expect("single reply");
        assert_eq!(
            reply,
            json!({"type": "reply", "id": 41, "ok": true, "value": value})
        );
    }

    #[tokio::test]
    async fn sdk_reply_can_redact_late_text_with_a_null_output_schema() {
        let late_token = "tok-ABC123";
        let settled = json!({"text": late_token, "state": {}});
        let reply = reply_after_registration(settled, Some(Value::Null), &[late_token]).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"], json!({"text": "***", "state": {}}));
    }

    #[tokio::test]
    async fn sdk_reply_repairs_marker_collisions_with_different_escapes_in_one_frame() {
        let canaries = [r#"*"}"#, r#"*"]"#, r#"\u002A"}"#, r#"\u002a"]"#];
        let settled = json!({
            "text": "safe", "state": {},
            "json": {"left": {"part": "***"}, "right": ["***"]},
        });
        let reply = reply_after_registration(settled.clone(), None, &canaries).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"], settled);
    }

    #[tokio::test]
    async fn sdk_late_structured_reply_uses_resolved_agent_policy() {
        let secret = "fixture-register-late";
        let settled = json!({
            "text": "rebuild from structured output",
            "state": {},
            "json": {"protected": "[REDACTED:FIELD]", "other": secret},
        });
        let schema = json!({"type": "object", "properties": {
            "protected": {"type": "string"}, "other": {"type": "string"}
        }, "required": ["protected", "other"]});
        let defaults = json!({"pii": {"fields": [
            {"id": "forbid-other", "pointer": "/json/other", "action": "block"}
        ]}});
        let override_ = json!({"pii": {"fields": [
            {"id": "mask-protected", "pointer": "/json/protected", "action": "redact"}
        ]}});
        for (agent_policy, succeeds) in [
            (override_.clone(), true),
            (json!({}), false),
            (json!({"pii": false}), true),
        ] {
            let reply = policy_reply_after_registration(
                settled.clone(),
                Some(schema.clone()),
                &defaults,
                &agent_policy,
                &[secret],
            )
            .await;
            assert_eq!(reply["ok"], succeeds, "{reply}");
            if succeeds {
                let text = reply["value"]["text"].as_str().unwrap();
                let parsed: Value = serde_json::from_str(text).unwrap();
                assert_eq!(reply["value"]["json"], parsed);
                assert_eq!(
                    parsed,
                    json!({"protected": "[REDACTED:FIELD]", "other": "***"})
                );
            } else {
                assert_eq!(reply["value"]["kind"], "privacy_blocked");
            }
        }

        let mut strict_schema = schema;
        strict_schema["properties"]["other"]["const"] = json!(secret);
        let reply = policy_reply_after_registration(
            settled,
            Some(strict_schema),
            &defaults,
            &override_,
            &[secret],
        )
        .await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
    }

    async fn reply_after_registration(
        settled: Value,
        schema: Option<Value>,
        late_tokens: &[&str],
    ) -> Value {
        policy_reply_after_registration(settled, schema, &json!({}), &json!({}), late_tokens).await
    }

    fn reply_fixture_plan(
        schema: Option<Value>,
        defaults: &Value,
        agent_policy: &Value,
    ) -> super::PipelineSpec {
        let mut agent = json!({
            "provider": "openai", "model": "m",
            "policy": {"max_iterations": 1, "max_total_tokens": 1000,
                       "max_tool_calls": 1, "max_subagent_depth": 0,
                       "allow_mutations": false, "allow_network": false}
        });
        if let Some(schema) = schema {
            agent["output_schema"] = schema;
        }
        agent["middleware"] = agent_policy.clone();
        super::PipelineSpec::from_plan_value(
            json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                "middleware": defaults,
                "agents": {"helper": agent},
            }),
            &[],
        )
        .expect("valid fixture plan")
    }

    async fn policy_reply_after_registration(
        mut settled: Value,
        schema: Option<Value>,
        defaults: &Value,
        agent_policy: &Value,
        late_tokens: &[&str],
    ) -> Value {
        use orno_core::middleware::{ResolvedMiddleware, privacy::Boundary};

        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        session.set_structured_replies(&reply_fixture_plan(schema, defaults, agent_policy));
        let (events, mut runner_events) = mpsc::unbounded_channel();
        let redactor = Arc::new(Redactor::default());
        let request = serde_json::from_value(json!({
            "type": "call", "id": 41, "kind": "agent", "name": "helper",
            "payload": {"prompt": "hello"},
        }))
        .expect("agent call");
        requests.try_send(Ok(request)).expect("queue call");

        let mut run = std::pin::pin!(bridge(&mut session, &events, &redactor));
        let poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");
        let ScriptEvent::Call(call) = runner_events.try_recv().expect("runner received call")
        else {
            panic!("expected an agent call");
        };
        let boundary = Boundary::Structured {
            protected: &["/usage", "/finish_reason"],
            is_valid: &|value| value.get("text").is_some() && value.get("state").is_some(),
        };
        assert!(redactor.protect_json(&mut settled, &ResolvedMiddleware::default(), boundary));
        call.resolve(&settled);
        for token in late_tokens {
            redactor.register(token);
        }

        let poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");
        requests
            .try_send(Ok(Incoming::Finish { output: None }))
            .expect("queue finish");
        assert!(run.await.expect("bridge finished").is_none());
        assert_eq!(
            out.shutdown(Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );

        let bytes = captured.0.lock().unwrap();
        let wire = std::str::from_utf8(&bytes).unwrap();
        assert!(
            !late_tokens.iter().any(|token| wire.contains(token)),
            "stale protected field reached stdout"
        );
        let reply: Value = serde_json::from_str(wire).expect("single reply");
        assert_eq!(reply["type"], "reply");
        reply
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
        let call = prepare_test_agent(&out, &redactor, true);
        let deltas = call
            .agent
            .as_ref()
            .unwrap()
            .deltas
            .as_ref()
            .expect("stream observer");
        for text in ["ab", "c tail", ""] {
            deltas.on_delta(&StreamDelta::Text { text: text.into() });
        }

        let mut in_flight = InFlight::default();
        in_flight.calls.insert(41, call);
        in_flight
            .queue_reply(
                &out,
                &redactor,
                ExternalReply {
                    id: 41,
                    ok: true,
                    value: json!({"text": "*** tail"}),
                },
            )
            .expect("reply");
        assert_eq!(
            out.shutdown(Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );

        let bytes = captured.0.lock().unwrap();
        let frames: Vec<Value> = std::str::from_utf8(&bytes)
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

    #[test]
    fn sdk_delta_admission_rechecks_the_node_id_after_registration() {
        use orno_core::llm::{StreamDelta, StreamObserver};

        for (late_token, wire_only) in [("helper#1", false), ("helper#1\"", true)] {
            let captured = CapturedFrames::default();
            let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
            let redactor = Arc::new(Redactor::default());
            let call = prepare_test_agent(&out, &redactor, true);
            let deltas = call
                .agent
                .as_ref()
                .unwrap()
                .deltas
                .as_ref()
                .expect("stream observer");
            deltas.on_delta(&StreamDelta::Text {
                text: "first safe chunk".into(),
            });
            redactor.register(late_token);
            deltas.on_delta(&StreamDelta::Text {
                text: "another safe chunk ".repeat(4),
            });

            let mut in_flight = InFlight::default();
            in_flight.calls.insert(41, call);
            in_flight
                .queue_reply(
                    &out,
                    &redactor,
                    ExternalReply {
                        id: 41,
                        ok: true,
                        value: json!({"text": "safe reply", "state": {}}),
                    },
                )
                .expect("reply");
            let frames = drain_captured_frames(&out, &captured);
            assert_eq!(frames[0]["type"], "delta");
            assert_eq!(frames[0]["text"], "first safe chunk");
            assert_eq!(frames[0]["node_id"], "helper#1");
            let reply = frames.last().unwrap();
            assert_eq!(reply["type"], "reply");
            if wire_only {
                assert_eq!(reply["ok"], true);
                let mut joined = String::new();
                for delta in &frames[1..frames.len() - 1] {
                    assert_eq!(delta["type"], "delta");
                    assert_eq!(delta["node_id"], "helper#1");
                    joined.push_str(delta["text"].as_str().unwrap());
                }
                assert_eq!(joined, "another safe chunk ".repeat(4));
            } else {
                assert_eq!(frames.len(), 2);
                assert_eq!(reply["ok"], false);
                assert_eq!(reply["value"]["kind"], "privacy_blocked");
                assert!(reply["value"].get("node_id").is_none());
            }
            let bytes = captured.0.lock().unwrap();
            let mut lines = std::str::from_utf8(&bytes).unwrap().lines();
            assert!(lines.next().unwrap().contains(late_token));
            assert!(lines.all(|line| !line.contains(late_token)));
        }
    }

    #[test]
    fn sdk_privacy_fallback_keeps_a_safe_core_failure_identity() {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::default());
        let mut in_flight = InFlight::default();
        in_flight
            .calls
            .insert(41, prepare_test_agent(&out, &redactor, false));
        redactor.register("cancelled");
        in_flight
            .queue_reply(
                &out,
                &redactor,
                ExternalReply {
                    id: 41,
                    ok: false,
                    value: json!({
                        "kind": "cancelled", "reason": "host decision", "message": "host decision",
                        "node_id": "privacy-refusal:41",
                    }),
                },
            )
            .expect("reply");
        let frames = drain_captured_frames(&out, &captured);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["value"]["kind"], "privacy_blocked");
        assert_eq!(frames[0]["value"]["node_id"], "privacy-refusal:41");
    }

    // Reasoning delta filtering tests begin.
    /// Feeds `deltas` to a streamed agent call's SDK observer, settles it, and returns the frames.
    fn sdk_frames_for(deltas: &[orno_core::llm::StreamDelta]) -> Vec<Value> {
        use orno_core::llm::StreamObserver;

        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::default());
        let call = prepare_test_agent(&out, &redactor, true);
        let observer = call
            .agent
            .as_ref()
            .unwrap()
            .deltas
            .as_ref()
            .expect("stream observer");
        for delta in deltas {
            observer.on_delta(delta);
        }
        let mut in_flight = InFlight::default();
        in_flight.calls.insert(41, call);
        in_flight
            .queue_reply(
                &out,
                &redactor,
                ExternalReply {
                    id: 41,
                    ok: true,
                    value: json!({"text": "visible answer", "state": {}}),
                },
            )
            .expect("reply");
        drain_captured_frames(&out, &captured)
    }

    fn joined_delta_text(frames: &[Value]) -> String {
        frames
            .iter()
            .filter(|frame| frame["type"] == "delta")
            .inspect(|frame| assert_eq!(frame["kind"], "text", "{frame}"))
            .map(|frame| frame["text"].as_str().expect("delta text").to_owned())
            .collect()
    }

    #[test]
    fn sdk_deltas_ignore_reasoning() {
        use orno_core::llm::StreamDelta;

        let frames = sdk_frames_for(&[
            StreamDelta::Reasoning {
                text: "hidden chain of thought".into(),
            },
            StreamDelta::Text {
                text: "visible ".into(),
            },
            StreamDelta::Reasoning {
                text: "more hidden thought".into(),
            },
            StreamDelta::Text {
                text: "answer".into(),
            },
        ]);

        assert_eq!(joined_delta_text(&frames), "visible answer");
        let wire = Value::Array(frames.clone()).to_string();
        assert!(!wire.contains("hidden"), "{wire}");
        assert_eq!(frames.last().unwrap()["type"], "reply");
    }

    #[test]
    fn sdk_deltas_forward_text_only_streams_unchanged() {
        use orno_core::llm::StreamDelta;

        let frames = sdk_frames_for(&[
            StreamDelta::Text {
                text: "visible ".into(),
            },
            StreamDelta::Text {
                text: "answer".into(),
            },
        ]);

        assert_eq!(joined_delta_text(&frames), "visible answer");
        assert_eq!(frames.last().unwrap()["type"], "reply");
    }
    // Reasoning delta filtering tests end.

    pub(in crate::commands::run) fn drain_captured_frames(
        out: &SdkOut,
        captured: &CapturedFrames,
    ) -> Vec<Value> {
        assert_eq!(
            out.shutdown(Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );
        let bytes = captured.0.lock().unwrap();
        std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("SDK frame"))
            .collect()
    }

    fn prepare_test_agent(out: &SdkOut, redactor: &Arc<Redactor>, stream: bool) -> PendingCall {
        let call: super::Call = serde_json::from_value(json!({
            "id": 41, "kind": "agent", "name": "helper", "stream": stream,
            "payload": {"prompt": "hello"},
        }))
        .expect("agent call");
        let (session, _requests) = session_with_output(out.clone());
        let (replies, _receiver) = mpsc::unbounded_channel();
        let (_, pending) = call
            .prepare(&mut HashMap::new(), replies, &session, redactor)
            .expect("prepare agent call");
        pending
    }

    #[tokio::test]
    async fn settling_a_terminal_request_checks_the_latch_even_without_cancelled_calls() {
        let (mut session, _requests) = session_with_queue_cap(1);
        session.out.enqueue(b"too wide".to_vec());
        assert!(session.out.is_broken());
        let (_replies, mut replies) = mpsc::unbounded_channel();

        let result = InFlight::default()
            .settle(&mut session, &mut replies, &Redactor::default())
            .await;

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
// U5d SDK settlement test region end

// BEGIN U5 RUST CUSTOM SDK TESTS
#[cfg(test)]
mod rust_custom_tests {
    use super::tests::{CapturedFrames, drain_captured_frames};
    use super::{InFlight, PendingCall, SdkOut};
    use orno_core::error::ScriptError;
    use orno_core::events::Redactor;
    use orno_core::script::{ExternalReply, HostKind};
    use serde_json::json;
    use std::sync::Arc;

    #[test]
    fn sdk_reply_adapter_refuses_rust_only_custom_kind() {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start FIFO writer");
        let redactor = Redactor::default();
        let mut in_flight = InFlight::default();
        for (id, ok, value) in [
            (41, true, json!({"visible": "value"})),
            (
                42,
                false,
                json!({
                    "kind": "executor_error",
                    "error": "custom fixture failed",
                    "message": "custom fixture failed",
                    "node_id": "custom/fixture#1",
                }),
            ),
        ] {
            in_flight.calls.insert(
                id,
                PendingCall {
                    kind: HostKind::Custom,
                    node_id: Arc::from("custom/fixture#1"),
                    structured_reply: None,
                    agent: None,
                },
            );
            let result = in_flight.queue_reply(&out, &redactor, ExternalReply { id, ok, value });
            let Err(ScriptError::Engine(message)) = result else {
                panic!("expected an explicit SDK refusal for the Rust-only reply: {result:?}");
            };
            let reason = message.to_ascii_lowercase();
            assert!(
                reason.contains("custom")
                    || (reason.contains("unsupported") && reason.contains("kind")),
                "{message}"
            );
            assert!(in_flight.writing.is_none());
        }
        assert!(drain_captured_frames(&out, &captured).is_empty());
    }
}
// END U5 RUST CUSTOM SDK TESTS
