//! Private stdio protocol between SDK clients and the Rust runner.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::{self, BufRead, Write};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use orno_core::agent::{CancelHandle, cancel_pair};
use orno_core::error::ScriptError;
use orno_core::events::{CallMetadata, Event, EventEnvelope, EventSink};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::node::CallControls;
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value, json};
use tokio::sync::{Notify, Semaphore, SemaphorePermit, TryAcquireError, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};

use super::{RunFlags, max_parallel_calls};

#[path = "sdk_stdout.rs"]
mod stdout;

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

/// Optional features of this protocol version, announced in the `ready` frame.
const CAPABILITIES: [&str; 1] = ["cancel"];

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);
const INPUT_QUEUE_CAPACITY: usize = 32;
const REPLY_BATCH: usize = 16;
const STDOUT_DRAIN_GRACE: Duration = Duration::from_secs(5);
const STDOUT_RETRY_INTERVAL: Duration = Duration::from_millis(1);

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
            incoming: receiver,
            callbacks,
            callback_calls,
        };
        send(FrameBody::Json(json!({
            "type": "ready",
            "run_id": session.run_id,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": PROTOCOL,
            "capabilities": CAPABILITIES,
        })))
        .await?;
        match session.incoming.recv().await.transpose()? {
            Some(Incoming::Start(plan)) => Ok((session, plan)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(mut self, tasks: &mut JoinSet<()>) -> Result<ScriptRun> {
        STDOUT.enqueue(StdoutFrame {
            body: FrameBody::Json(json!({"type": "started"})),
            receipt: FlushReceipt::None,
        })?;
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
    let mut reply_count = 0;
    loop {
        match next_request(session, &mut in_flight, &mut replies, &mut reply_count).await? {
            Incoming::Call(call) => {
                let id = call.id;
                let replies = reply_tx.clone();
                #[cfg(any(debug_assertions, feature = "test-transport"))]
                let replies = test_reply_gate(id, replies);
                let (call, cancel) = call
                    .prepare(&mut seq, replies)
                    .map_err(|err| protocol_error(&err))?;
                if let Some(handle) = cancel {
                    in_flight.handles.insert(id, (handle, call.node_id()));
                }
                events
                    .send(ScriptEvent::Call(call))
                    .map_err(|_| ScriptError::Cancelled)?;
            },
            Incoming::Finish { output } => {
                in_flight.settle(session, &mut replies).await?;
                return Ok(output);
            },
            Incoming::Fail {
                message,
                error_type,
                stack,
            } => {
                in_flight.settle(session, &mut replies).await?;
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
            Incoming::Cancel { id } => in_flight.cancel(id, &session.callbacks),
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
    replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
    reply_count: &mut usize,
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
        tokio::select! {
            biased;
            error = STDOUT.failed() => return Err(protocol_error(&error.into())),
            result = in_flight.wait_written(), if writing => { result?; }
            Some(reply) = replies.recv(), if !writing => {
                in_flight.queue_reply(reply)?;
                *reply_count += 1;
            },
            request = session.incoming.recv() => break request.ok_or(ScriptError::Cancelled)?,
            Some(call) = session.callback_calls.recv(), if !writing => {
                in_flight.queue_callback(&session.callbacks, call)?;
                *reply_count = 0;
            },
        }
    };
    request.map_err(|err| protocol_error(&err))
}

// Native regression hosts hold only the second call's real reply.
#[cfg(any(debug_assertions, feature = "test-transport"))]
fn test_reply_gate(
    id: u32,
    replies: mpsc::UnboundedSender<ExternalReply>,
) -> mpsc::UnboundedSender<ExternalReply> {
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

/// Agent calls the host can still cancel, keyed by call id with their node ids.
#[derive(Default)]
struct InFlight {
    handles: HashMap<u32, (CancelHandle, String)>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<u32>,
    writing: Option<BridgeWrite>,
    reply_window: Arc<ReplyWindow>,
}

struct BridgeWrite {
    reply_id: Option<u32>,
    flushed: oneshot::Receiver<io::Result<bool>>,
}

#[derive(Default)]
struct ReplyWindow(Mutex<ReplyPhase>);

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

    fn queue_reply(&mut self, reply: ExternalReply) -> Result<(), ScriptError> {
        let id = reply.id;
        let flushed = enqueue_async(FrameBody::Reply {
            reply,
            window: Arc::clone(&self.reply_window),
        })
        .map_err(|err| protocol_error(&err.into()))?;
        self.writing = Some(BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn queue_callback(
        &mut self,
        hub: &Arc<CallbackHub>,
        call: CallbackCall,
    ) -> Result<(), ScriptError> {
        let id = call.id;
        if let Some(message) = callback_frame(hub, call) {
            let flushed = enqueue_async(FrameBody::Callback {
                id,
                hub: Arc::clone(hub),
                message,
            })
            .map_err(|err| protocol_error(&err.into()))?;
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
            self.handles.remove(&id);
            self.cancelled.remove(&id);
        }
        self.writing = None;
        Ok(written)
    }

    /// Stops callback dispatch and gives cancelled calls time to reply before failing
    /// callbacks whose frames have already been written.
    async fn settle(
        &mut self,
        session: &mut Session,
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
    ) -> Result<(), ScriptError> {
        let publication_deadline = STDOUT.deadline.get().copied();
        let deadline = Instant::now() + CANCEL_SETTLE_GRACE;
        let deadline = publication_deadline.map_or(deadline, |limit| deadline.min(limit));
        // The bridge stops reading host frames after `finish` or `fail`, while the host still
        // reads ours, so a `tool_call` written now would run a host function for nothing.
        let cutoff = session.callbacks.close_dispatch();
        // The same grace applies to the live reply already in the writer's FIFO.
        *self.reply_window.lock() = ReplyPhase::Grace(deadline);
        let drained = timeout_at(deadline, self.drain_replies(replies)).await;
        self.reply_window.retire_grace();
        let drained = drained.unwrap_or(Ok(()));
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
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
    ) -> Result<(), ScriptError> {
        let queued = replies.len();
        if self.writing.is_some() {
            self.wait_written().await?;
        }
        for _ in 0..queued {
            let Ok(reply) = replies.try_recv() else { break };
            self.queue_reply(reply)?;
            if !self.wait_written().await? {
                return Ok(());
            }
        }
        while !self.cancelled.is_empty()
            && let Some(reply) = replies.recv().await
        {
            self.queue_reply(reply)?;
            if !self.wait_written().await? {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
fn write_callback(hub: &Arc<CallbackHub>, call: CallbackCall) -> Result<(), ScriptError> {
    let id = call.id;
    let Some(message) = callback_frame(hub, call) else {
        return Ok(());
    };
    flush_through_stdout(FrameBody::Callback {
        id,
        hub: Arc::clone(hub),
        message,
    })
    .map_err(|err| protocol_error(&err))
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

pub(super) async fn send_finished(outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    send(FrameBody::Json(finished)).await.map(drop)
}

pub(super) async fn drain_stdout() -> Result<()> {
    let drained = if STDOUT.deadline.get().is_some() {
        STDOUT.drained().await
    } else {
        timeout(STDOUT_DRAIN_GRACE, STDOUT.drained())
            .await
            .context("SDK stdout did not drain before the shutdown deadline")?
    };
    drained.context("writing the SDK output stream")
}

pub(super) fn set_output_deadline(deadline: Instant) {
    assert!(
        STDOUT.deadline.set(deadline).is_ok(),
        "one SDK run per process"
    );
}

async fn send(body: FrameBody) -> Result<bool> {
    wait_for_flush(enqueue_async(body)?).await
}

fn enqueue_async(body: FrameBody) -> io::Result<oneshot::Receiver<io::Result<bool>>> {
    let (reply, flushed) = oneshot::channel();
    STDOUT.enqueue(StdoutFrame {
        body,
        receipt: FlushReceipt::Async(reply),
    })?;
    Ok(flushed)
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
fn flush_through_stdout(body: FrameBody) -> Result<()> {
    let (reply, flushed) = std::sync::mpsc::sync_channel(1);
    STDOUT.enqueue(StdoutFrame {
        body,
        receipt: FlushReceipt::Sync(reply),
    })?;
    flushed
        .recv()
        .context("SDK stdout writer stopped")?
        .context("writing an SDK run response")
}

pub(super) fn event_sink() -> impl EventSink {
    SdkEventSink(tokio::sync::Mutex::new(0))
}

struct SdkEventSink(tokio::sync::Mutex<u64>);

#[async_trait]
impl EventSink for SdkEventSink {
    async fn record(&self, event: Event) {
        // Keep sequence assignment and enqueue ordered across concurrent producers.
        let mut seq = self.0.lock().await;
        match STDOUT
            .enqueue_event(EventEnvelope::new(*seq + 1, event))
            .await
        {
            Ok(()) => *seq += 1,
            Err(error) => tracing::debug!(%error, "SDK event publication stopped"),
        }
    }
}

// The bridge has one outstanding frame. Reserve event capacity separately so control
// frames can join the same FIFO without contending with event producers.
const STDOUT_QUEUE_CAPACITY: usize = 256;
static STDOUT: SdkStdout = SdkStdout {
    queue: Mutex::new(StdoutQueue {
        pending: VecDeque::new(),
        started: false,
        writing: false,
        failure: None,
    }),
    ready: Condvar::new(),
    space: Semaphore::const_new(STDOUT_QUEUE_CAPACITY),
    deadline: OnceLock::new(),
    failed: Notify::const_new(),
    drained: Notify::const_new(),
};

struct SdkStdout {
    queue: Mutex<StdoutQueue>,
    ready: Condvar,
    space: Semaphore,
    deadline: OnceLock<Instant>,
    failed: Notify,
    drained: Notify,
}

struct StdoutQueue {
    pending: VecDeque<StdoutFrame>,
    started: bool,
    writing: bool,
    failure: Option<io::Error>,
}

struct StdoutFrame {
    body: FrameBody,
    receipt: FlushReceipt,
}

enum FrameBody {
    Event(Box<EventEnvelope>),
    Json(Value),
    Reply {
        reply: ExternalReply,
        window: Arc<ReplyWindow>,
    },
    Callback {
        id: u64,
        hub: Arc<CallbackHub>,
        message: Value,
    },
}

#[derive(Serialize)]
struct EventFrame<'a> {
    #[serde(rename = "type")]
    frame_type: &'static str,
    event: &'a EventEnvelope,
}

#[derive(Serialize)]
struct ReplyFrame<'a> {
    #[serde(rename = "type")]
    frame_type: &'static str,
    id: u32,
    ok: bool,
    value: &'a Value,
}

enum FlushReceipt {
    Event(SemaphorePermit<'static>),
    None,
    Async(oneshot::Sender<io::Result<bool>>),
    #[cfg(test)]
    Sync(std::sync::mpsc::SyncSender<io::Result<()>>),
}

impl SdkStdout {
    fn lock(&self) -> MutexGuard<'_, StdoutQueue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn enqueue(&'static self, frame: StdoutFrame) -> io::Result<()> {
        let mut queue = self.lock();
        if let Some(error) = queue.failure.as_ref() {
            return Err(copy_io_error(error));
        }
        if !queue.started {
            // A blocked pipe must not keep Tokio alive after the SDK drain deadline.
            thread::Builder::new()
                .name("orno-sdk-stdout".to_string())
                .spawn(|| self.write_frames())?;
            queue.started = true;
        }
        queue.pending.push_back(frame);
        self.ready.notify_one();
        Ok(())
    }

    async fn enqueue_event(&'static self, event: EventEnvelope) -> io::Result<()> {
        let permit = match self.space.try_acquire() {
            Ok(permit) => permit,
            Err(TryAcquireError::Closed) => return Err(self.failed().await),
            Err(TryAcquireError::NoPermits) => {
                // A runner awaiting an event may not be polling its own deadline.
                tracing::debug!("SDK event publication is waiting for stdout");
                let deadline = *self.deadline.get().expect("SDK run deadline");
                match timeout_at(deadline, self.space.acquire()).await {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => return Err(self.failed().await),
                    Err(_) => {
                        let error = stdout_timeout();
                        self.fail(&error);
                        return Err(error);
                    },
                }
            },
        };
        self.enqueue(StdoutFrame {
            body: FrameBody::Event(Box::new(event)),
            receipt: FlushReceipt::Event(permit),
        })
    }

    fn fail(&self, error: &io::Error) {
        let mut queue = self.lock();
        if queue.failure.is_none() {
            queue.failure = Some(copy_io_error(error));
            self.space.close();
            self.failed.notify_waiters();
            self.drained.notify_waiters();
        }
    }

    async fn failed(&self) -> io::Error {
        loop {
            let notified = self.failed.notified();
            if let Some(error) = self.lock().failure.as_ref() {
                return copy_io_error(error);
            }
            notified.await;
        }
    }

    async fn drained(&self) -> io::Result<()> {
        loop {
            let notified = self.drained.notified();
            {
                let queue = self.lock();
                if let Some(error) = queue.failure.as_ref() {
                    return Err(copy_io_error(error));
                }
                if !queue.writing && queue.pending.is_empty() {
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    fn write_frames(&self) {
        let mut stdout = stdout::open();
        loop {
            let (frame, error) = {
                let mut queue = self.lock();
                let frame = loop {
                    if let Some(frame) = queue.pending.pop_front() {
                        break frame;
                    }
                    queue = self
                        .ready
                        .wait(queue)
                        .unwrap_or_else(PoisonError::into_inner);
                };
                queue.writing = true;
                let error = queue.failure.as_ref().map(copy_io_error);
                (frame, error)
            };
            let result = match (error, &mut stdout) {
                (Some(error), _) => Err(error),
                (None, Err(error)) => Err(copy_io_error(error)),
                (None, Ok(stdout)) => frame.write_to(stdout, &self.deadline, thread::sleep),
            };
            if let Err(error) = &result {
                self.fail(error);
            }
            match frame.receipt {
                FlushReceipt::Async(reply) => drop(reply.send(result)),
                #[cfg(test)]
                FlushReceipt::Sync(reply) => drop(reply.send(result.map(drop))),
                FlushReceipt::Event(permit) => drop(permit),
                FlushReceipt::None => {},
            }
            let mut queue = self.lock();
            queue.writing = false;
            if queue.pending.is_empty() {
                self.drained.notify_waiters();
            }
        }
    }
}

fn copy_io_error(error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), error.to_string())
}

fn stdout_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "SDK stdout remained backpressured at the run's wall_clock deadline",
    )
}

impl StdoutFrame {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = match &self.body {
            FrameBody::Event(event) => serde_json::to_vec(&EventFrame {
                frame_type: "event",
                event,
            }),
            FrameBody::Json(message) | FrameBody::Callback { message, .. } => {
                serde_json::to_vec(message)
            },
            FrameBody::Reply { reply, .. } => serde_json::to_vec(&ReplyFrame {
                frame_type: "reply",
                id: reply.id,
                ok: reply.ok,
                value: &reply.value,
            }),
        }?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    fn write_step(
        &self,
        offset: usize,
        write: impl FnOnce() -> io::Result<usize>,
    ) -> io::Result<Option<usize>> {
        let result = if offset > 0 {
            write().map(Some)
        } else {
            match &self.body {
                FrameBody::Callback { id, hub, .. } => hub.try_start_frame(*id, write),
                FrameBody::Reply { window, .. } => window.try_start(write),
                _ => write().map(Some),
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

    fn write_to(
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
        let bytes = self.encode()?;
        let mut offset = 0;
        let mut waited = false;
        let expired = || {
            run_deadline
                .get()
                .is_some_and(|deadline| now() >= *deadline)
        };
        while offset < bytes.len() {
            let starting_callback = offset == 0 && matches!(self.body, FrameBody::Callback { .. });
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
                        && let FrameBody::Reply { window, .. } = &self.body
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

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io::{self, BufRead, BufReader, Write};
    use std::pin::Pin;
    use std::process::{Command, Stdio};
    use std::sync::{Arc, OnceLock};
    use std::task::{Context, Poll, Wake, Waker};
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
        CANCEL_SETTLE_GRACE, FlushReceipt, FrameBody, InFlight, Incoming, ReplyPhase, ReplyWindow,
        STDOUT, Session, StdoutFrame, bridge, callback_frame, enqueue_async, write_callback,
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
        let frame = StdoutFrame {
            body: FrameBody::Callback {
                id: call.id,
                hub: Arc::clone(&hub),
                message: callback_frame(&hub, call).expect("pending callback"),
            },
            receipt: FlushReceipt::None,
        };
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
        let frame = StdoutFrame {
            body: FrameBody::Callback {
                id: call.id,
                hub: Arc::clone(&hub),
                message: callback_frame(&hub, call).expect("pending callback"),
            },
            receipt: FlushReceipt::None,
        };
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
        let finished = StdoutFrame {
            body: FrameBody::Json(json!({"type": "finished", "ok": false})),
            receipt: FlushReceipt::None,
        };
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
        assert_eq!(stdout.bytes, finished.encode().expect("closing bytes"));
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
                let frame = StdoutFrame {
                    body: FrameBody::Callback {
                        id,
                        hub: Arc::clone(&hub),
                        message: callback_frame(&hub, call).expect("pending callback"),
                    },
                    receipt: FlushReceipt::None,
                };
                let bytes = frame.encode().expect("callback bytes");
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
        let bytes = frame.encode().expect("reply bytes");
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
        StdoutFrame {
            body: FrameBody::Reply {
                reply: ExternalReply {
                    id: 1,
                    ok: true,
                    value: json!("done"),
                },
                window: Arc::clone(window),
            },
            receipt: FlushReceipt::None,
        }
    }

    #[test]
    fn reply_first_write_and_retirement_share_the_transition() {
        for available in [0, 1] {
            let window = Arc::new(ReplyWindow::default());
            *window.lock() = ReplyPhase::Grace(tokio::time::Instant::now() + STEP_BOUND);
            let frame = reply_frame(&window);
            let bytes = frame.encode().expect("reply bytes");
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
        let frame = StdoutFrame {
            body: FrameBody::Json(json!({"type": "finished", "ok": false})),
            receipt: FlushReceipt::None,
        };
        let deadline = OnceLock::from(tokio::time::Instant::now());
        let bytes = frame.encode().expect("finished bytes");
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
        let frame = StdoutFrame {
            body: FrameBody::Json(json!({"type": "finished", "ok": false})),
            receipt: FlushReceipt::None,
        };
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
            let frame = StdoutFrame {
                body: FrameBody::Json(json!({"type": "finished", "ok": false})),
                receipt: FlushReceipt::None,
            };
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
        let mut settle = std::pin::pin!(in_flight.settle(&mut session, &mut replies));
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
                .filter(|id| (10..74).contains(id))
                .count()
        };
        let before_count = command_replies(before);
        let after_count = command_replies(after);
        assert_eq!(before_count + after_count, 64, "{stdout}");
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
        // Isolate bridge priority from Tokio's cooperative polling budget.
        let bridge = tokio::task::unconstrained(bridge(&mut session, &events));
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

        enqueue_reply_backlog(bridge.as_mut(), &frames, &mut script).await;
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
            .resolve(&json!("done"));
        assert!(poll_once(&mut bridge).await.is_pending());
        tokio::time::timeout(STEP_BOUND, STDOUT.drained())
            .await
            .expect("the first reply flushes before the cancel")
            .expect("the first reply reaches stdout");
        for command in commands {
            command.resolve(&json!("done"));
        }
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
        assert!(hub.is_pending(holder_id), "sent callback is pending");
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
        let (handle, _signal) = cancel_pair();
        in_flight
            .handles
            .insert(1, (handle, "cancelled#1".to_owned()));
        in_flight.cancel(1, &hub);
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        let payload = json!({"stdout": "x".repeat(SLOW_HOST_REPLY_BYTES)});
        if preexisting {
            // This earlier frame keeps the outstanding reply at zero bytes until grace expires.
            let _prior = enqueue_async(FrameBody::Json(
                json!({"type": "reply", "id": 2, "ok": true, "value": payload}),
            ))
            .expect("queue the frame in front of the cancelled reply");
            in_flight
                .queue_reply(ExternalReply {
                    id: 1,
                    ok: false,
                    value: json!({"kind": "cancelled", "reason": "cancelled by the embedder"}),
                })
                .expect("queue the live reply before settlement");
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
            .settle(&mut session, &mut replies)
            .await
            .expect("settlement succeeded");
        let elapsed = started.elapsed();
        assert!(
            in_flight.cancelled.contains(&1),
            "the cancelled call never replied"
        );
        writeln!(io::stderr().lock(), "settled {}", elapsed.as_micros())
            .expect("notify the host that settlement ended");
        tokio::time::timeout(STEP_BOUND, STDOUT.drained())
            .await
            .expect("the writer processes its entire queue")
            .expect("stdout drains");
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
            if !matches!(
                tail,
                "" | "ok"
                    | "test commands::run::sdk::tests::settle_counts_backpressured_queued_replies_in_the_cancel_grace ... ok"
                    | "test commands::run::sdk::tests::settle_expires_reply_queued_before_terminal ... ok"
            ) && !slow_stdout_test_summary(tail)
            {
                let frame: Value = serde_json::from_str(tail).expect("valid SDK tail frame");
                assert!(frame["type"].is_string(), "missing SDK frame type: {frame}");
                assert_ne!(
                    frame["type"], "reply",
                    "unexpected extra reply {}",
                    frame["id"]
                );
            }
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
}
