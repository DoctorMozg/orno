//! Private stdio protocol between SDK clients and the Rust runner.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::io::{self, BufRead, Write};
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use orno_core::agent::{CancelHandle, CancelSignal, cancel_pair};
use orno_core::error::{CallAdmissionError, ScriptError};
use orno_core::events::{
    CallMetadata, DeltaRedactor, Event, EventEnvelope, EventSink, NodeFailure, RedactionSnapshot,
    Redactor, protect_diagnostic_with_snapshot, valid_output_schema,
};
use orno_core::execution::sdk_protocol::{
    CAPABILITIES, Call, ClientFrame as Incoming, EngineFrame, PROTOCOL, StartRequest,
};
use orno_core::execution::{
    CallResult, RecordedCall, RunnerConfig, ScriptRunOutcome, TapeRecorder,
};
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
use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

use super::sdk_hooks::SdkHooks;
use super::sdk_out::{SdkOut, SettlementAdmission, SettlementFrames};

use super::{RunFlags, max_parallel_calls};

#[path = "sdk_stdout.rs"]
mod stdout;

pub(super) fn open_stdout() -> io::Result<impl Write> {
    stdout::open()
}

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);
const INPUT_QUEUE_CAPACITY: usize = 32;
const REPLY_BATCH: usize = 16;
const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";
const STDOUT_RETRY_INTERVAL: Duration = Duration::from_millis(1);

#[derive(Debug)]
pub(super) enum SessionOpenError {
    Interrupted,
    Disconnected,
    BrokenOutput(anyhow::Error),
    InvalidStart(anyhow::Error),
}

pub(super) struct SessionOpen<'a> {
    pub(super) out: SdkOut,
    pub(super) callbacks: Arc<CallbackHub>,
    pub(super) callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    pub(super) cancel: &'a CancelSignal,
    pub(super) run_id: String,
    pub(super) ready_env: Option<&'a BTreeMap<String, String>>,
}

pub(super) struct BridgeHandle {
    cutoff: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
    out: SdkOut,
}

impl BridgeHandle {
    /// Signal bridge cutoff and await bounded drain (`min(now + CANCEL_SETTLE_GRACE, shutdown_deadline)`),
    /// observing signal deadline updates immediately while waiting.
    pub(super) async fn drain(mut self) {
        if let Some(cutoff) = self.cutoff.take() {
            let _ = cutoff.send(());
        }
        let fallback = Instant::now() + CANCEL_SETTLE_GRACE;
        let mut shutdown_rx = self.out.subscribe_shutdown_deadline();
        loop {
            let effective =
                (*shutdown_rx.borrow_and_update()).map_or(fallback, |dl| fallback.min(dl));
            tokio::select! {
                biased;
                res = &mut self.task => {
                    drop(res);
                    return;
                },
                changed = shutdown_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                },
                () = tokio::time::sleep_until(effective) => {
                    tracing::warn!(
                        "SDK bridge did not exit within cutoff drain grace; aborting"
                    );
                    self.task.abort();
                    drop((&mut self.task).await);
                    return;
                },
            }
        }
    }
}

impl Drop for BridgeHandle {
    fn drop(&mut self) {
        if let Some(cutoff) = self.cutoff.take() {
            let _ = cutoff.send(());
        }
        if !self.task.is_finished() {
            self.task.abort();
        }
    }
}

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    pub(super) out: SdkOut,
    pub(super) hooks: Option<Arc<SdkHooks>>,
    incoming: mpsc::Receiver<Result<Incoming>>,
    callbacks: Arc<CallbackHub>,
    callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    structured_replies: HashMap<String, Arc<StructuredReply>>,
    diag: Arc<DiagnosticPolicy>,
    offline_replay: bool,
    replies: ReplyChannels,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("run_id", &self.run_id)
            .finish_non_exhaustive()
    }
}

struct DiagnosticPolicy {
    default_middleware: ResolvedMiddleware,
    metadata_only: bool,
    max_output_bytes: usize,
}

impl Default for DiagnosticPolicy {
    fn default() -> Self {
        Self {
            default_middleware: ResolvedMiddleware::default(),
            metadata_only: false,
            max_output_bytes: RunnerConfig::default().max_output_bytes,
        }
    }
}

struct StructuredReply {
    schema: Option<Value>,
    policy: ResolvedMiddleware,
}

/// Match the limits and defaults of the corresponding CLI flags.
pub(super) fn run_flags(request: &StartRequest) -> Result<RunFlags> {
    let defaults = RunnerConfig::default();
    let max_parallel_calls = match option_count("max_parallel", request.max_parallel.as_ref())? {
        Some(value) => max_parallel_calls(value)
            .map_err(|reason| anyhow!("SDK option `max_parallel` {reason}"))?,
        None => defaults.max_parallel_calls,
    };
    Ok(RunFlags {
        max_output_bytes: option_bytes("excerpt_bytes", request.excerpt_bytes.as_ref())?
            .unwrap_or(defaults.max_output_bytes),
        max_node_output_bytes: option_bytes(
            "max_node_output_bytes",
            request.max_node_output_bytes.as_ref(),
        )?
        .unwrap_or(defaults.max_node_output_bytes),
        max_parallel_calls,
        ..RunFlags::default()
    })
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

impl Session {
    /// Opens the session; callback tool calls sent through `callbacks` reach the host
    /// once the run starts, and the hub closes when the host goes away.
    pub(super) async fn open_with(
        inputs: SessionOpen<'_>,
    ) -> std::result::Result<(Self, StartRequest), SessionOpenError> {
        if inputs.cancel.is_cancelled() {
            return Err(SessionOpenError::Interrupted);
        }
        let (receiver, disconnected) = spawn_stdin_reader(Arc::clone(&inputs.callbacks))
            .map_err(SessionOpenError::BrokenOutput)?;
        let mut session = Self {
            run_id: inputs.run_id,
            disconnected,
            out: inputs.out,
            hooks: None,
            incoming: receiver,
            callbacks: inputs.callbacks,
            callback_calls: inputs.callback_calls,
            structured_replies: HashMap::new(),
            diag: Arc::new(DiagnosticPolicy::default()),
            offline_replay: false,
            replies: ReplyChannels::default(),
        };
        let ready = EngineFrame::Ready {
            run_id: &session.run_id,
            version: env!("CARGO_PKG_VERSION"),
            protocol: PROTOCOL,
            capabilities: CAPABILITIES,
            env: inputs.ready_env,
        };
        let receipt = send(&session.out, &ready).map_err(SessionOpenError::BrokenOutput)?;
        tokio::select! {
            biased;
            () = inputs.cancel.cancelled() => return Err(SessionOpenError::Interrupted),
            res = session.out.wait_for_flush(receipt) => {
                res.context("SDK stdout did not write ready before the startup deadline")
                    .map_err(SessionOpenError::BrokenOutput)?;
            },
        }
        let request = tokio::select! {
            biased;
            () = inputs.cancel.cancelled() => return Err(SessionOpenError::Interrupted),
            () = session.out.broken() => {
                return Err(SessionOpenError::BrokenOutput(anyhow!(STDOUT_STOPPED)));
            },
            request = session.incoming.recv() => request,
        };
        match request {
            None => Err(SessionOpenError::Disconnected),
            Some(Err(err)) => Err(SessionOpenError::InvalidStart(err)),
            Some(Ok(Incoming::Start(request))) => Ok((session, request)),
            Some(Ok(_)) => Err(SessionOpenError::InvalidStart(anyhow!(
                "expected an SDK run plan"
            ))),
        }
    }

    /// Populates structured schemas, per-agent policies, and `DiagnosticPolicy`.
    pub(super) fn set_structured_replies(&mut self, spec: &PipelineSpec, max_output_bytes: usize) {
        let default_middleware = spec.default_middleware();
        self.diag = Arc::new(DiagnosticPolicy {
            metadata_only: spec.has_any_pii() && default_middleware.pii.is_none(),
            default_middleware,
            max_output_bytes,
        });
        self.structured_replies.clear();
        for (name, agent) in &spec.agents {
            let policy = spec.resolved_middleware(name).expect("declared agent");
            self.structured_replies.insert(
                name.clone(),
                Arc::new(StructuredReply {
                    schema: agent.output_schema.clone(),
                    policy,
                }),
            );
        }
    }

    pub(super) fn set_offline_replay(&mut self) {
        self.offline_replay = true;
    }

    fn is_offline_replay(&self) -> bool {
        self.offline_replay
    }

    fn diagnostic_policy(&self) -> Arc<DiagnosticPolicy> {
        Arc::clone(&self.diag)
    }

    fn agent_structured_reply(&self, name: &str) -> Option<Arc<StructuredReply>> {
        self.structured_replies.get(name).map(Arc::clone)
    }

    pub(super) fn start_managed(
        self,
        redactor: Arc<Redactor>,
        sink: Arc<SdkEventSink>,
    ) -> Result<(ScriptRun, BridgeHandle)> {
        let started = StdoutFrame::json(&EngineFrame::Started, FrameGate::None)?;
        self.out
            .enqueue_line(started)
            .context("queuing the SDK started frame")?;
        let out = self.out.clone();
        let (events, receiver) = mpsc::unbounded_channel();
        let (cutoff_tx, cutoff_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            self.run_bridge_task(events, redactor, sink, cutoff_rx)
                .await;
        });
        let handle = BridgeHandle {
            cutoff: Some(cutoff_tx),
            task,
            out,
        };
        Ok((ScriptRun::external(receiver), handle))
    }

    async fn run_bridge_task(
        mut self,
        events: mpsc::UnboundedSender<ScriptEvent>,
        redactor: Arc<Redactor>,
        sink: Arc<SdkEventSink>,
        cutoff: oneshot::Receiver<()>,
    ) {
        let ReplyChannels {
            sender,
            mut candidates,
            mut immediate,
        } = std::mem::take(&mut self.replies);
        let channels = BridgeChannels {
            events,
            sender,
            redactor: Arc::clone(&redactor),
        };
        let mut ctx = BridgeContext {
            session: &mut self,
            redactor: redactor.as_ref(),
            cutoff: Some(cutoff),
        };
        let mut replies = ReplyReceiver {
            sink: &sink,
            candidates: &mut candidates,
            immediate: &mut immediate,
        };
        run_bridge(&mut ctx, &channels, &mut replies).await;
    }

    fn resolve_hook(&self, id: NonZeroU64, abort: Option<String>) {
        if let Some(hooks) = &self.hooks {
            hooks.resolve(id, abort);
        } else {
            tracing::debug!(
                hook.id = %id,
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

type StdinChannels = (mpsc::Receiver<Result<Incoming>>, oneshot::Receiver<()>);

/// Spawns the `orno-sdk-stdin` reader thread.
fn spawn_stdin_reader(callbacks: Arc<CallbackHub>) -> Result<StdinChannels> {
    let (incoming, receiver) = mpsc::channel(INPUT_QUEUE_CAPACITY);
    let (connection, disconnected) = oneshot::channel();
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
                callbacks.close();
            }
            drop(connection);
        })
        .context("starting the SDK protocol reader")?;
    Ok((receiver, disconnected))
}

/// Forwards host frames until stdin ends; true when a `finish` or `fail` was queued.
fn read_requests(incoming: &mpsc::Sender<Result<Incoming>>) -> bool {
    let mut terminal = false;
    for line in io::stdin().lock().lines() {
        let message = line
            .context("reading an SDK run request")
            .and_then(|line| Incoming::decode(&line).map_err(Into::into));
        let invalid = message.is_err();
        let ends_run = matches!(message, Ok(Incoming::Finish { .. } | Incoming::Fail { .. }));
        if incoming.blocking_send(message).is_err() || invalid {
            break;
        }
        terminal |= ends_run;
    }
    terminal
}

/// The paths a finished call's reply can take back to the bridge.
struct ReplyChannels {
    sender: ReplySender,
    candidates: mpsc::UnboundedReceiver<ExternalSettlement>,
    immediate: mpsc::UnboundedReceiver<ExternalReply>,
}

impl Default for ReplyChannels {
    fn default() -> Self {
        let (candidates_tx, candidates) = mpsc::unbounded_channel();
        let (immediate_tx, immediate) = mpsc::unbounded_channel();
        Self {
            sender: ReplySender {
                candidates: candidates_tx,
                immediate: immediate_tx,
            },
            candidates,
            immediate,
        }
    }
}

struct ReplySender {
    candidates: mpsc::UnboundedSender<ExternalSettlement>,
    immediate: mpsc::UnboundedSender<ExternalReply>,
}

impl ReplySender {
    fn for_call(&self, id: NonZeroU64) -> Self {
        #[cfg(not(feature = "test-transport"))]
        let _ = id;
        let candidates = self.candidates.clone();
        #[cfg(feature = "test-transport")]
        let candidates = test_reply_gate(id, candidates);
        Self {
            candidates,
            immediate: self.immediate.clone(),
        }
    }

    fn host_call(self, id: NonZeroU64, request: CallRequest) -> Result<HostCall, ScriptError> {
        Ok(
            HostCall::external_with_settlement(id, request, self.candidates)?
                .with_immediate_replies(self.immediate),
        )
    }
}

struct ReplyReceiver<'a> {
    sink: &'a SdkEventSink,
    candidates: &'a mut mpsc::UnboundedReceiver<ExternalSettlement>,
    immediate: &'a mut mpsc::UnboundedReceiver<ExternalReply>,
}

enum BridgeReply {
    Settlement(ExternalSettlement),
    Immediate(ExternalReply),
}

impl ReplyReceiver<'_> {
    async fn recv(&mut self) -> Option<BridgeReply> {
        tokio::select! {
            biased;
            Some(reply) = self.immediate.recv() => Some(BridgeReply::Immediate(reply)),
            Some(candidate) = self.candidates.recv() => Some(BridgeReply::Settlement(candidate)),
            else => None,
        }
    }

    fn try_recv(&mut self) -> Option<BridgeReply> {
        self.immediate
            .try_recv()
            .ok()
            .map(BridgeReply::Immediate)
            .or_else(|| self.candidates.try_recv().ok().map(BridgeReply::Settlement))
    }

    fn try_recv_immediate(&mut self) -> Option<ExternalReply> {
        self.immediate.try_recv().ok()
    }

    fn len(&self) -> usize {
        self.immediate.len() + self.candidates.len()
    }

    fn retire_candidates(&mut self) {
        self.candidates.close();
        while self.candidates.try_recv().is_ok() {}
    }
}

struct BridgeContext<'a> {
    session: &'a mut Session,
    redactor: &'a Redactor,
    cutoff: Option<oneshot::Receiver<()>>,
}

struct BridgeChannels {
    events: mpsc::UnboundedSender<ScriptEvent>,
    sender: ReplySender,
    redactor: Arc<Redactor>,
}

enum BridgeExit {
    Cutoff,
    Finished(Result<Option<Value>, ScriptError>),
}

enum NextStep {
    Request(Incoming),
    Cutoff,
}

enum SettleExit {
    Done(Result<(), ScriptError>),
    Cutoff,
}

async fn await_cutoff(cutoff: &mut Option<oneshot::Receiver<()>>) {
    match cutoff {
        Some(rx) => {
            let _ = rx.await;
            *cutoff = None;
        },
        None => std::future::pending::<()>().await,
    }
}

async fn run_bridge(
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    replies: &mut ReplyReceiver<'_>,
) {
    let mut in_flight = InFlight::with_diagnostic_policy(ctx.session.diagnostic_policy());
    match drive_bridge(ctx, channels, replies, &mut in_flight).await {
        BridgeExit::Cutoff => {},
        BridgeExit::Finished(mut result) => {
            if ctx.session.out.is_broken()
                && ctx
                    .session
                    .out
                    .deadline()
                    .is_some_and(|limit| Instant::now() >= limit)
            {
                await_cutoff(&mut ctx.cutoff).await;
                ctx.session.callbacks.close();
                ctx.session.close_hooks();
                return;
            }
            in_flight.retire_candidates(replies);
            if let Err(err) =
                in_flight.drain_immediate_replies(&ctx.session.out, replies, ctx.redactor)
                && !ctx.session.out.is_broken()
                && !matches!(result, Err(ScriptError::ProtocolFailure { .. }))
            {
                result = Err(err);
            }
            ctx.session.callbacks.close();
            ctx.session.close_hooks();
            if channels.events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!("the SDK run ended before its callback settled");
            }
            if ctx.cutoff.is_some() {
                await_cutoff(&mut ctx.cutoff).await;
            }
        },
    }
    in_flight.retire_candidates(replies);
    if let Err(err) = in_flight.drain_immediate_replies(&ctx.session.out, replies, ctx.redactor) {
        tracing::warn!(%err, "immediate reply blocked by privacy rules during teardown drain");
    }
    ctx.session.callbacks.close();
    ctx.session.close_hooks();
}

enum IncomingAction {
    Continue,
    Finish(Result<Option<Value>, ScriptError>),
}

async fn drive_bridge(
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    replies: &mut ReplyReceiver<'_>,
    in_flight: &mut InFlight,
) -> BridgeExit {
    let mut seq = HashMap::new();
    let mut reply_count = 0;
    let terminal = loop {
        let step = match next_request(ctx, in_flight, replies, &mut reply_count).await {
            Ok(NextStep::Request(request)) => request,
            Ok(NextStep::Cutoff) => return BridgeExit::Cutoff,
            Err(err) => return BridgeExit::Finished(Err(err)),
        };
        match handle_incoming(step, ctx, channels, &mut seq, in_flight) {
            Ok(IncomingAction::Finish(terminal)) => break terminal,
            Ok(IncomingAction::Continue) => {},
            Err(err) => return BridgeExit::Finished(Err(err)),
        }
    };
    match in_flight.settle_replies(ctx, replies).await {
        SettleExit::Cutoff => BridgeExit::Cutoff,
        SettleExit::Done(Ok(())) => BridgeExit::Finished(terminal),
        SettleExit::Done(Err(err)) => BridgeExit::Finished(Err(err)),
    }
}

fn handle_incoming(
    request: Incoming,
    ctx: &mut BridgeContext<'_>,
    channels: &BridgeChannels,
    seq: &mut HashMap<String, u32>,
    in_flight: &mut InFlight,
) -> Result<IncomingAction, ScriptError> {
    match request {
        Incoming::Call(call) => {
            let id = call.id;
            let (call, pending) = prepare_call(
                call,
                seq,
                channels.sender.for_call(id),
                ctx.session,
                &channels.redactor,
            )
            .map_err(|err| protocol_error(&err))?;
            in_flight.calls.insert(id, pending);
            channels
                .events
                .send(ScriptEvent::Call(call))
                .map_err(|_| ScriptError::Cancelled)?;
            Ok(IncomingAction::Continue)
        },
        Incoming::Finish { output } => Ok(IncomingAction::Finish(Ok(output))),
        Incoming::Fail {
            message,
            error_type,
            stack,
        } => {
            let message = if error_type.is_empty() {
                message
            } else {
                format!("{error_type}: {message}")
            };
            Ok(IncomingAction::Finish(Err(ScriptError::Exception {
                message,
                stack,
            })))
        },
        Incoming::ToolResult { id, ok, content } => {
            ctx.session
                .callbacks
                .resolve(id.get(), CallbackReply { ok, content });
            Ok(IncomingAction::Continue)
        },
        Incoming::HookResult { id, abort } => {
            ctx.session.resolve_hook(id, abort);
            Ok(IncomingAction::Continue)
        },
        Incoming::Cancel { id } => {
            if ctx.session.is_offline_replay() {
                tracing::debug!(
                    sdk.call_id = id,
                    "ignoring cancel during offline SDK replay"
                );
            } else {
                in_flight.cancel(id, &ctx.session.callbacks, ctx.session.hooks.as_deref());
            }
            Ok(IncomingAction::Continue)
        },
        Incoming::Start(_) => Err(ScriptError::Engine(
            "SDK run was already started".to_string(),
        )),
        _ => Err(ScriptError::Engine("unsupported SDK request".to_owned())),
    }
}

async fn next_request(
    ctx: &mut BridgeContext<'_>,
    in_flight: &mut InFlight,
    replies: &mut ReplyReceiver<'_>,
    reply_count: &mut usize,
) -> Result<NextStep, ScriptError> {
    let request = loop {
        // Raw hosts can flood commands. Give inbound traffic a turn between reply batches,
        // and keep reading input while the single bridge frame in stdout is blocked.
        if *reply_count == REPLY_BATCH {
            *reply_count = 0;
            match ctx.session.incoming.try_recv() {
                Ok(request) => break request,
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(ScriptError::Cancelled),
                Err(mpsc::error::TryRecvError::Empty) => {},
            }
        }
        let writing = in_flight.writing.is_some();
        let settling = in_flight.settling.is_some();
        let sink = replies.sink;
        tokio::select! {
            biased;
            () = ctx.session.out.broken() => return Err(stdout_stopped()),
            () = await_cutoff(&mut ctx.cutoff) => return Ok(NextStep::Cutoff),
            result = in_flight.wait_written(), if writing => { result?; }
            capacity = reserve_settlement(sink), if settling => {
                let candidate = in_flight.settling.take().expect("reserved for a settlement");
                in_flight.commit_reply(capacity?, ctx.redactor, candidate)?;
            },
            Some(reply) = replies.recv(), if !writing && !settling => {
                in_flight.receive_reply(&ctx.session.out, ctx.redactor, reply)?;
                *reply_count += 1;
            },
            request = ctx.session.incoming.recv() => break request.ok_or(ScriptError::Cancelled)?,
            Some(call) = ctx.session.callback_calls.recv(), if !writing && !settling => {
                in_flight.queue_callback(&ctx.session.out, &ctx.session.callbacks, call)?;
                *reply_count = 0;
            },
        }
    };
    request
        .map(NextStep::Request)
        .map_err(|err| protocol_error(&err))
}

// Native regression hosts hold only the second call's real reply.
#[cfg(feature = "test-transport")]
fn test_reply_gate<T: Send + 'static>(
    id: NonZeroU64,
    replies: mpsc::UnboundedSender<T>,
) -> mpsc::UnboundedSender<T> {
    use std::io::Read;
    use std::net::{Ipv4Addr, SocketAddr, TcpStream};

    if id.get() != 2 {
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
    calls: HashMap<NonZeroU64, PendingCall>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<NonZeroU64>,
    writing: Option<BridgeWrite>,
    settling: Option<ExternalSettlement>,
    reply_window: Arc<ReplyWindow>,
    diag: Arc<DiagnosticPolicy>,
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
    reply_id: Option<NonZeroU64>,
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
}

struct EncodedSettlement {
    disposition: SettlementDisposition,
    outcome: EncodedReply,
}

enum EncodedReply {
    Wire { line: Vec<u8>, reply: ExternalReply },
    ProtocolFailure { message: String },
}

struct SettlementSnapshot<'a> {
    tail: Result<(bool, Option<StdoutFrame>)>,
    snapshot: &'a RedactionSnapshot<'a>,
    diag: &'a DiagnosticPolicy,
}

enum CommitError {
    ProtocolFailure(String),
    Other(anyhow::Error),
}

fn prepare_settlement_frames(
    envelope: &EventEnvelope,
    tail: Option<StdoutFrame>,
    outcome: EncodedReply,
) -> serde_json::Result<(SettlementFrames, CallResult, Option<String>)> {
    let event = SdkEventSink::encode_event(envelope)?;
    let (tail, reply, recorded_result, protocol_failure) = match outcome {
        EncodedReply::Wire { line, mut reply } => {
            let result = if reply.ok {
                CallResult::Resolved(reply.value)
            } else {
                if let Some(obj) = reply.value.as_object_mut() {
                    obj.remove("node_id");
                }
                CallResult::Rejected(reply.value)
            };
            (
                tail,
                Some(StdoutFrame::new(line, FrameGate::None)),
                result,
                None,
            )
        },
        EncodedReply::ProtocolFailure { message } => (
            None,
            None,
            CallResult::ProtocolFailure {
                message: message.clone(),
            },
            Some(message),
        ),
    };
    Ok((
        SettlementFrames { event, tail, reply },
        recorded_result,
        protocol_failure,
    ))
}

fn build_recorded_call(
    event: &Event,
    candidate: &ExternalSettlement,
    result: CallResult,
) -> Option<RecordedCall> {
    let Event::NodeFinished {
        node_id,
        metadata,
        failure,
        ..
    } = event
    else {
        return None;
    };
    let request_hash = candidate.request_hash()?.to_owned();
    Some(RecordedCall {
        node_id: node_id.clone(),
        metadata: metadata.clone(),
        request_hash,
        failure: failure.clone(),
        result,
        usage: candidate.usage(),
    })
}

impl Drop for InFlight {
    fn drop(&mut self) {
        // Signal-driven teardown can abort the bridge without polling settlement again.
        self.reply_window.retire_grace();
    }
}

impl InFlight {
    fn with_diagnostic_policy(diag: Arc<DiagnosticPolicy>) -> Self {
        Self {
            calls: HashMap::new(),
            cancelled: BTreeSet::new(),
            writing: None,
            settling: None,
            reply_window: Arc::default(),
            diag,
        }
    }

    fn cancel(&mut self, id: NonZeroU64, hub: &CallbackHub, hooks: Option<&SdkHooks>) {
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
            BridgeReply::Immediate(reply) => self.queue_reply(out, redactor, reply),
        }
    }

    fn retire_candidates(&mut self, replies: &mut ReplyReceiver<'_>) {
        self.reply_window.retire_grace();
        drop(self.settling.take());
        replies.retire_candidates();
    }

    fn commit_reply(
        &mut self,
        slot: SettlementSlot<'_>,
        redactor: &Redactor,
        candidate: ExternalSettlement,
    ) -> Result<(), ScriptError> {
        let id = candidate.reply().id;
        let call = self.reply_call(id)?;
        let sink_out = slot.sink.out.clone();
        let deltas = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref());
        let diag = self.diag.as_ref();
        let commit = |tail, snapshot: &RedactionSnapshot<'_>| {
            Self::commit_settlement_under_snapshot(
                &self.reply_window,
                call,
                slot,
                candidate,
                SettlementSnapshot {
                    tail,
                    snapshot,
                    diag,
                },
            )
        };
        let result = if let Some(deltas) = deltas {
            deltas.finish_for_settlement(redactor, commit)
        } else {
            redactor.with_snapshot(|snapshot| commit(Ok((true, None)), snapshot))
        };
        let receipt = result.map_err(|error| match error {
            CommitError::ProtocolFailure(message) => ScriptError::ProtocolFailure { message },
            CommitError::Other(error) => {
                if sink_out.is_broken() {
                    stdout_stopped()
                } else {
                    protocol_error(&error)
                }
            },
        })?;
        self.writing = receipt.map(|flushed| BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn commit_settlement_under_snapshot(
        reply_window: &ReplyWindow,
        call: &PendingCall,
        slot: SettlementSlot<'_>,
        candidate: ExternalSettlement,
        input: SettlementSnapshot<'_>,
    ) -> std::result::Result<Option<oneshot::Receiver<io::Result<bool>>>, CommitError> {
        let SettlementSnapshot {
            tail,
            snapshot,
            diag,
        } = input;
        let SettlementSlot {
            sink,
            mut seq,
            permit,
        } = slot;
        let (deltas_safe, tail) = tail.map_err(CommitError::Other)?;
        let encoded = call
            .encode_settlement_reply(snapshot, diag, &candidate, deltas_safe)
            .map_err(CommitError::Other)?;
        let mut event = candidate.node_finished(encoded.disposition);
        ExternalSettlement::protect_terminal_fields(&mut event, snapshot);
        let envelope = EventEnvelope::new(*seq + 1, event);
        let (frames, recorded_result, protocol_failure) =
            prepare_settlement_frames(&envelope, tail, encoded.outcome)
                .map_err(|err| CommitError::Other(err.into()))?;
        let recorded_call = build_recorded_call(&envelope.event, &candidate, recorded_result);
        let admission = SettlementAdmission { permit, frames };
        let (admitted, receipt) = sink
            .out
            .enqueue_settlement_with_hook(
                admission,
                |push| {
                    if reply_window.is_open() {
                        candidate.commit(|_| push().map(|()| encoded.disposition))
                    } else {
                        Ok(false)
                    }
                },
                || {
                    if let Some(recorded) = recorded_call {
                        sink.record_settlement_to_tape(&envelope.event, recorded);
                    }
                },
            )
            .map_err(|err| CommitError::Other(err.into()))?;
        if admitted {
            *seq += 1;
            sink.note_terminal(envelope.event);
            if let Some(message) = protocol_failure {
                return Err(CommitError::ProtocolFailure(message));
            }
        }
        Ok(receipt)
    }

    fn encode_immediate_frame(
        call: &PendingCall,
        diag: &DiagnosticPolicy,
        redactor: &Redactor,
        mut reply: ExternalReply,
        deltas_safe: bool,
    ) -> std::result::Result<StdoutFrame, CommitError> {
        redactor.with_snapshot(|snapshot| {
            let line = match call
                .encode_original_reply(snapshot, &mut reply, deltas_safe, true)
                .map_err(CommitError::Other)?
            {
                Some(line) => line,
                None => match call
                    .encode_privacy_failure(snapshot, reply, &call.node_id)
                    .map_err(CommitError::Other)?
                {
                    Some((line, _)) => line,
                    None => {
                        return Err(CommitError::ProtocolFailure(protect_protocol_failure(
                            diag,
                            snapshot,
                            "SDK reply blocked by privacy rules",
                        )));
                    },
                },
            };
            Ok(StdoutFrame::new(line, FrameGate::None))
        })
    }

    fn queue_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        reply: ExternalReply,
    ) -> Result<(), ScriptError> {
        let id = reply.id;
        let call = self.reply_call(id)?;
        let deltas_safe = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref())
            .map_or(Ok(true), SdkDeltas::finish)
            .map_err(|err| protocol_error(&err))?;
        let frame =
            Self::encode_immediate_frame(call, self.diag.as_ref(), redactor, reply, deltas_safe)
                .map_err(|error| match error {
                    CommitError::ProtocolFailure(message) => {
                        ScriptError::ProtocolFailure { message }
                    },
                    CommitError::Other(err) => protocol_error(&err),
                })?;
        let flushed = out.enqueue_frame(frame).map_err(|error| {
            if out.is_broken() {
                stdout_stopped()
            } else {
                protocol_error(&error.into())
            }
        })?;
        self.writing = Some(BridgeWrite {
            reply_id: Some(id),
            flushed,
        });
        Ok(())
    }

    fn drain_immediate_replies(
        &mut self,
        out: &SdkOut,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let mut protocol_failure = None;
        while let Some(reply) = replies.try_recv_immediate() {
            let id = reply.id;
            let Ok(call) = self.reply_call(id) else {
                tracing::debug!(sdk.call_id = %id, "skipping immediate reply with no in-flight call");
                continue;
            };
            let deltas_safe = match call
                .agent
                .as_ref()
                .and_then(|agent| agent.deltas.as_deref())
                .map_or(Ok(true), SdkDeltas::finish)
            {
                Ok(safe) => safe,
                Err(error) => {
                    tracing::debug!(sdk.call_id = %id, %error, "SDK delta finish failed during cutoff drain");
                    break;
                },
            };
            match Self::encode_immediate_frame(
                call,
                self.diag.as_ref(),
                redactor,
                reply,
                deltas_safe,
            ) {
                Ok(frame) => {
                    if let Err(error) = out.enqueue_line(frame) {
                        tracing::debug!(sdk.call_id = %id, %error, "SDK stdout closed during immediate reply drain");
                        break;
                    }
                    self.calls.remove(&id);
                    self.cancelled.remove(&id);
                },
                Err(CommitError::ProtocolFailure(message)) => {
                    self.calls.remove(&id);
                    self.cancelled.remove(&id);
                    if protocol_failure.is_none() {
                        protocol_failure = Some(ScriptError::ProtocolFailure { message });
                    }
                },
                Err(CommitError::Other(error)) => {
                    tracing::debug!(sdk.call_id = %id, %error, "encoding immediate reply failed during cutoff drain");
                    break;
                },
            }
        }
        match protocol_failure {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn reply_call(&self, id: NonZeroU64) -> Result<&PendingCall, ScriptError> {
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
    async fn settle_replies(
        &mut self,
        ctx: &mut BridgeContext<'_>,
        replies: &mut ReplyReceiver<'_>,
    ) -> SettleExit {
        if let Some(hooks) = &ctx.session.hooks {
            hooks.stop_dispatch();
        }
        let publication_deadline = ctx.session.out.deadline();
        let deadline = Instant::now() + CANCEL_SETTLE_GRACE;
        let deadline = publication_deadline.map_or(deadline, |limit| deadline.min(limit));
        // The bridge stops reading host frames after `finish` or `fail`, while the host still
        // reads ours, so a `tool_call` written now would run a host function for nothing.
        // Offline replay never dispatches callbacks, so skip callback cutoff waiting there.
        let cutoff =
            (!ctx.session.is_offline_replay()).then(|| ctx.session.callbacks.close_dispatch());
        *self.reply_window.lock() = ReplyPhase::Grace(deadline);
        let drained = tokio::select! {
            biased;
            () = await_cutoff(&mut ctx.cutoff) => {
                self.retire_candidates(replies);
                if let Some(cutoff) = cutoff {
                    cutoff.seal_admission();
                    ctx.session.callbacks.finish_dispatch();
                }
                return SettleExit::Cutoff;
            },
            result = timeout_at(deadline, self.drain_replies(&ctx.session.out, replies, ctx.redactor)) => {
                result.unwrap_or(Ok(()))
            },
            () = ctx.session.out.broken() => Err(stdout_stopped()),
        };
        self.retire_candidates(replies);
        let drained = drained.and_then(|()| {
            if ctx.session.out.is_broken() {
                Err(stdout_stopped())
            } else {
                Ok(())
            }
        });
        if drained.is_err()
            && let Some(cutoff) = &cutoff
        {
            // Preserve accepted failures without enrolling work on a failed writer.
            cutoff.seal_admission();
        }
        if !self.cancelled.is_empty() {
            tracing::warn!(
                sdk.call_ids = ?self.cancelled,
                "cancelled SDK calls did not reply before the run ended"
            );
        }
        if let Some(cutoff) = cutoff {
            // Closing sent callbacks earlier could free their agents' slots ahead of earlier cancels.
            ctx.session.callbacks.finish_dispatch();
            // Issued refusals keep publication open, up to the run's absolute deadline.
            tokio::select! {
                biased;
                () = await_cutoff(&mut ctx.cutoff) => return SettleExit::Cutoff,
                _ = timeout_at(publication_deadline.unwrap_or(deadline), cutoff.release()) => {},
            }
        }
        SettleExit::Done(drained)
    }

    async fn drain_replies(
        &mut self,
        out: &SdkOut,
        replies: &mut ReplyReceiver<'_>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let queued = replies.len();
        self.flush_reply(replies.sink, redactor).await?;
        for _ in 0..queued {
            let Some(reply) = replies.try_recv() else {
                break;
            };
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink, redactor).await? {
                return Ok(());
            }
        }
        while !self.cancelled.is_empty()
            && let Some(reply) = replies.recv().await
        {
            self.receive_reply(out, redactor, reply)?;
            if !self.flush_reply(replies.sink, redactor).await? {
                break;
            }
        }
        Ok(())
    }

    async fn flush_reply(
        &mut self,
        sink: &SdkEventSink,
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
        diag: &DiagnosticPolicy,
        candidate: &ExternalSettlement,
        deltas_safe: bool,
    ) -> Result<EncodedSettlement> {
        let original = candidate.reply();
        let mut reply = ExternalReply {
            id: original.id,
            ok: original.ok,
            value: original.value.clone(),
        };
        if let Some(line) = self.encode_original_reply(snapshot, &mut reply, deltas_safe, false)? {
            return Ok(EncodedSettlement {
                disposition: SettlementDisposition::Original,
                outcome: EncodedReply::Wire { line, reply },
            });
        }
        let outcome = match self.encode_privacy_failure(snapshot, reply, candidate.node_id())? {
            Some((line, reply)) => EncodedReply::Wire { line, reply },
            None => EncodedReply::ProtocolFailure {
                message: protect_protocol_failure(
                    diag,
                    snapshot,
                    "SDK reply blocked by privacy rules",
                ),
            },
        };
        Ok(EncodedSettlement {
            disposition: SettlementDisposition::PrivacyBlocked,
            outcome,
        })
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
    ) -> Result<Option<(Vec<u8>, ExternalReply)>> {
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
            return Ok(Some((line, reply)));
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
            return Ok(Some((line, reply)));
        }
        Ok(None)
    }

    fn protect_reply(
        &self,
        reply: &mut ExternalReply,
        snapshot: &RedactionSnapshot<'_>,
        allow_admission_error: bool,
    ) -> bool {
        let structured = self
            .structured_reply
            .as_deref()
            .filter(|sr| reply.ok && sr.schema.is_some());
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

fn protect_protocol_failure(
    diag: &DiagnosticPolicy,
    snapshot: &RedactionSnapshot<'_>,
    raw: &str,
) -> String {
    protect_diagnostic_with_snapshot(
        raw,
        snapshot,
        &diag.default_middleware,
        diag.metadata_only,
        diag.max_output_bytes,
    )
}

fn valid_reply_failure(value: &Value, allow_admission_error: bool) -> bool {
    value["message"].is_string()
        && (NodeFailure::deserialize(value).is_ok()
            || (allow_admission_error && CallAdmissionError::deserialize(value).is_ok()))
}

impl StructuredReply {
    fn safe_text(&self, snapshot: &RedactionSnapshot<'_>, reply: &Value) -> Option<Value> {
        let schema = self.schema.as_ref()?;
        let answer = reply.get("json")?;
        if !valid_output_schema(schema, answer) {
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
    id: NonZeroU64,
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
            &EngineFrame::text_delta(self.id, &self.node_id, text),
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
            tracing::debug!(sdk.call_id = %self.id, error = %err, "SDK delta encoding failed");
        }
    }
}

/// The `tool_call` frame for `call`; `None` when nothing waits for it any more, as after
/// its agent call was cancelled.
fn callback_frame(hub: &CallbackHub, call: CallbackCall) -> Option<EngineFrame<'static>> {
    if !hub.is_pending(call.id) {
        tracing::debug!(
            callback.id = call.id,
            "skipping a callback nothing waits for"
        );
        return None;
    }
    Some(EngineFrame::ToolCall {
        id: NonZeroU64::new(call.id).expect("callback hub issues positive IDs"),
        tool: call.tool,
        args: call.args,
        agent_node_id: call.agent_node_id,
    })
}

fn prepare_call(
    call: Call,
    seq: &mut HashMap<String, u32>,
    replies: ReplySender,
    session: &Session,
    redactor: &Arc<Redactor>,
) -> Result<(HostCall, PendingCall)> {
    let kind = HostKind::from(call.kind);
    ensure!(
        kind == HostKind::Agent || !call.stream,
        "only agent calls stream"
    );
    ensure!(
        kind == HostKind::Cmd || call.payload.is_object(),
        "SDK call payload must be an object"
    );
    if matches!(kind, HostKind::Worktree | HostKind::Merge) {
        ensure!(call.name == kind.as_str(), "invalid SDK operation name");
    }
    let ordinal = seq.entry(call.name.clone()).or_default();
    *ordinal = ordinal
        .checked_add(1)
        .context("SDK call sequence exhausted")?;
    let request = CallRequest {
        kind,
        name: call.name,
        seq: *ordinal,
        payload: call.payload,
        metadata: CallMetadata {
            phase: call.phase,
            label: call.label,
        },
    };
    let host_call = replies
        .host_call(call.id, request)
        .context("preparing SDK host call")?;
    let mut pending = PendingCall {
        kind,
        node_id: Arc::from(host_call.node_id()),
        structured_reply: (kind == HostKind::Agent)
            .then(|| session.agent_structured_reply(&host_call.name))
            .flatten(),
        agent: None,
    };
    if kind != HostKind::Agent {
        return Ok((host_call, pending));
    }
    let (controls, agent) = build_agent_controls(
        call.id,
        &pending.node_id,
        call.stream,
        &session.out,
        redactor,
    );
    pending.agent = Some(agent);
    Ok((host_call.with_controls(controls), pending))
}

fn build_agent_controls(
    id: NonZeroU64,
    node_id: &Arc<str>,
    stream: bool,
    out: &SdkOut,
    redactor: &Arc<Redactor>,
) -> (CallControls, AgentCall) {
    let (handle, signal) = cancel_pair();
    let deltas = stream.then(|| {
        Arc::new(SdkDeltas {
            id,
            node_id: Arc::clone(node_id),
            out: out.clone(),
            redactor: Mutex::new(Some(DeltaRedactor::new(Arc::clone(redactor)))),
        })
    });
    let controls = CallControls {
        cancel: Some(signal),
        stream: deltas
            .clone()
            .map(|deltas| -> Arc<dyn StreamObserver> { deltas }),
    };
    (
        controls,
        AgentCall {
            cancel: handle,
            deltas,
        },
    )
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

fn stdout_stopped() -> ScriptError {
    ScriptError::Engine(STDOUT_STOPPED.to_string())
}

pub(super) async fn send_finished(out: &SdkOut, outcome: &ScriptRunOutcome) -> Result<()> {
    let error = match (&outcome.ok, &outcome.error) {
        (_, Some(error)) => Some(error.to_string()),
        (false, None) => Some("run was interrupted".to_owned()),
        (true, None) => None,
    };
    let finished = EngineFrame::Finished {
        ok: outcome.ok,
        error: error.as_deref(),
    };
    let receipt = send(out, &finished)?;
    out.wait_for_terminal_flush(receipt).await.map(drop)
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

pub(super) struct SdkEventSink {
    out: SdkOut,
    redactor: Option<Arc<Redactor>>,
    recorder: OnceLock<Arc<TapeRecorder>>,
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

async fn reserve_settlement(sink: &SdkEventSink) -> Result<SettlementSlot<'_>, ScriptError> {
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
            recorder: OnceLock::new(),
            seq: tokio::sync::Mutex::new(0),
            terminal: Mutex::new(TerminalEvents::default()),
        })
    }

    pub(super) fn attach_recorder(&self, recorder: Arc<TapeRecorder>) {
        assert!(
            self.recorder.set(recorder).is_ok(),
            "one tape recorder per SDK event sink"
        );
    }

    pub(super) fn record_settlement_to_tape(&self, event: &Event, call: RecordedCall) {
        if let Some(recorder) = self.recorder.get() {
            recorder.capture_event(event);
            recorder.record_settled_call(call);
        }
    }

    fn encode_event(envelope: &EventEnvelope) -> serde_json::Result<StdoutFrame> {
        let event = serde_json::value::to_raw_value(envelope)?;
        StdoutFrame::json(&EngineFrame::Event { event: &event }, FrameGate::None)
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
                self.out
                    .enqueue_reserved_event_with_hook(permit, frame, || {
                        if let Some(recorder) = self.recorder.get() {
                            recorder.capture_event(&envelope.event);
                        }
                    })?;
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
    Callback { id: u64, hub: Arc<CallbackHub> },
}

fn encode_reply(
    snapshot: &RedactionSnapshot<'_>,
    reply: &ExternalReply,
) -> Result<Option<Vec<u8>>> {
    encode_frame(
        snapshot,
        &EngineFrame::reply(reply.id, reply.ok, &reply.value),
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
pub(in crate::commands::run) mod tests;

#[cfg(test)]
mod rust_custom_tests;
