mod callbacks;
mod cancel_settle;
mod cutoff;
mod deltas;
mod hooks;
mod replay;
mod reply_privacy;
mod run_deadline;
mod session_open;
mod settlement;
mod slow_stdout;
mod stdout_failure;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::num::NonZeroU64;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use orno_core::agent::{HookAbort, HookContext, LlmCallKind, LoopHooks, cancel_pair};
use orno_core::error::{ScriptError, ToolError};
use orno_core::events::{
    BudgetKind, Event, EventSink, InMemorySink, Redactor, RunFailure, valid_output_schema,
};
use orno_core::execution::sdk_protocol::{
    Call, ClientFrame as Incoming, EngineFrame, HookKind, StartRequest,
};
use orno_core::execution::{RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape};
use orno_core::node::{CallControls, NodeRegistry};
use orno_core::pipeline::{BashEnv, CallbackToolSpec, PipelineSpec};
use orno_core::script::{
    CallRequest, ExternalReply, ExternalSettlement, HostCall, HostKind, ScriptEvent, ScriptRun,
};
use orno_core::tool::{
    CallbackCall, CallbackHub, CallbackToolHandler, ToolHandler, ToolInvocation,
};
use serde_json::{Value, json};
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::oneshot;

use super::calls::prepare_call;
use super::channels::{BridgeReply, ReplyChannels, ReplyReceiver, ReplySender};
use super::deltas::callback_frame;
use super::in_flight::{AgentCall, BridgeWrite, InFlight, PendingCall, ReplyWindow};
use super::settlement::{BridgeContext, SettleExit};
use super::sink::{SettlementSlot, reserve_settlement};
use super::{
    BridgeHandle, CANCEL_SETTLE_GRACE, FrameGate, STDOUT_STOPPED, ScriptRunOutcome, SdkEventSink,
    SdkOut, Session, SessionOpen, SessionOpenError, StdoutFrame, open_stdout, wait_for_flush,
};
use crate::commands::run::sdk_hooks::SdkHooks;
use crate::commands::run::sdk_out;
use orno_core::execution::sdk_host::DiagnosticPolicy;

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
    UnboundedReceiver<ExternalSettlement>,
) {
    let (frames, incoming) = mpsc::channel(1);
    let (connection, disconnected) = oneshot::channel();
    let (candidates, held) = mpsc::unbounded_channel();
    let mut replies = ReplyChannels::default();
    if hold_candidate {
        replies.sender.candidates = candidates;
    }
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
            diag: Arc::new(DiagnosticPolicy::default()),
            offline_replay: false,
            replies,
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

pub(super) fn fixture_id(id: u64) -> NonZeroU64 {
    NonZeroU64::new(id).expect("positive fixture ID")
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
        out: SdkOut::new(io::sink(), sdk_out::SDK_OUT_MAX_QUEUED_BYTES).unwrap(),
        hooks: None,
        incoming,
        callbacks: Arc::clone(hub),
        callback_calls: calls,
        structured_replies: HashMap::new(),
        diag: Arc::new(DiagnosticPolicy::default()),
        offline_replay: false,
        replies: ReplyChannels::default(),
    };
    (session, frames)
}

fn event_sink(out: SdkOut) -> Arc<SdkEventSink> {
    SdkEventSink::new(out, None)
}

fn start_bridge(session: Session, redactor: &Arc<Redactor>) -> (ScriptRun, BridgeHandle) {
    let sink = event_sink(session.out.clone());
    session
        .start_managed(Arc::clone(redactor), sink)
        .expect("start the SDK bridge")
}

async fn next_call(script: &mut ScriptRun) -> HostCall {
    match tokio::time::timeout(STEP_BOUND, script.next()).await {
        Ok(Some(ScriptEvent::Call(call))) => call,
        other => panic!("the call never reached the runner: {other:?}"),
    }
}

/// Ends the bridge task and checks it exits without a panic.
async fn stop_bridge(mut handle: BridgeHandle) {
    if let Some(cutoff) = handle.cutoff.take() {
        let _ = cutoff.send(());
    }
    tokio::time::timeout(STEP_BOUND, &mut handle.task)
        .await
        .expect("the bridge task stops at the cutoff")
        .expect("the bridge task exits normally");
}

/// The bridge's result, once its task has also stopped.
async fn bridge_result(
    mut script: ScriptRun,
    handle: BridgeHandle,
) -> Result<Option<Value>, ScriptError> {
    let event = tokio::time::timeout(STEP_BOUND, script.next())
        .await
        .expect("the bridge ends");
    let Some(ScriptEvent::Finished(result)) = event else {
        panic!("expected the bridge's result, got {event:?}");
    };
    stop_bridge(handle).await;
    result
}

async fn assert_no_event(script: &mut ScriptRun) {
    let mut next = std::pin::pin!(script.next());
    let polled = poll_once(&mut next).await;
    assert!(polled.is_pending(), "{polled:?}");
}

/// Requests are read in order, so this call arriving proves the earlier ones were handled.
async fn wait_until_read(
    requests: &mpsc::Sender<anyhow::Result<Incoming>>,
    script: &mut ScriptRun,
) {
    requests
        .try_send(frame(json!({"type": "call", "id": 99, "kind": "cmd",
            "name": "probe", "payload": {}})))
        .expect("queue the probe call");
    assert_eq!(next_call(script).await.node_id(), "probe#1");
}

/// Runs settlement alone, with `replies` as the calls' direct answers.
async fn settle(
    in_flight: &mut InFlight,
    session: &mut Session,
    replies: &mut UnboundedReceiver<ExternalReply>,
    redactor: &Redactor,
) -> Result<(), ScriptError> {
    let sink = event_sink(session.out.clone());
    let (_candidates, mut candidates) = mpsc::unbounded_channel();
    let mut ctx = BridgeContext {
        session,
        redactor,
        cutoff: None,
    };
    let mut replies = ReplyReceiver {
        sink: &sink,
        candidates: &mut candidates,
        immediate: replies,
    };
    match in_flight.settle_replies(&mut ctx, &mut replies).await {
        SettleExit::Done(result) => result,
        SettleExit::Cutoff => panic!("settlement was cut off without a cutoff"),
    }
}

fn register_agent(in_flight: &mut InFlight, node_id: &str) {
    let (cancel, _signal) = cancel_pair();
    in_flight.calls.insert(
        fixture_id(1),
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

/// Polls `future` exactly once with the test task's waker.
async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

pub(in crate::commands::run) fn session_with_output(
    out: SdkOut,
) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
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
        diag: Arc::new(DiagnosticPolicy::default()),
        offline_replay: false,
        replies: ReplyChannels::default(),
    };
    (session, requests)
}

const STARTED_LINE: &[u8] = b"{\"type\":\"started\"}\n";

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

#[derive(Clone, Default)]
pub(in crate::commands::run) struct NotifyingFrames {
    pub(in crate::commands::run) captured: CapturedFrames,
    notify: Arc<tokio::sync::Notify>,
}

impl NotifyingFrames {
    pub(in crate::commands::run) fn reply_ids(&self) -> std::collections::BTreeSet<u64> {
        let bytes = self.captured.0.lock().unwrap();
        String::from_utf8_lossy(&bytes)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|frame| frame["type"] == "reply")
            .filter_map(|frame| frame["id"].as_u64())
            .collect()
    }

    pub(in crate::commands::run) async fn wait_for_reply_ids(&self, expected: &[u64]) {
        loop {
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            let seen = self.reply_ids();
            if expected.iter().all(|id| seen.contains(id)) {
                return;
            }
            notified.await;
        }
    }
}

impl Write for NotifyingFrames {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.captured.write(bytes)?;
        self.notify.notify_waiters();
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.captured.flush()?;
        self.notify.notify_waiters();
        Ok(())
    }
}

struct PausedSettlementWriter {
    captured: CapturedFrames,
    reply_id: Option<u64>,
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
        reply_id: Option<u64>,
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

fn reply_fixture_plan(
    schema: Option<Value>,
    defaults: &Value,
    agent_policy: &Value,
) -> PipelineSpec {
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
    PipelineSpec::from_plan_value(
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "middleware": defaults,
            "agents": {"helper": agent},
        }),
        &[],
    )
    .expect("valid fixture plan")
}

// Reasoning delta filtering tests end.

pub(in crate::commands::run) fn drain_captured_frames(
    out: &SdkOut,
    captured: &CapturedFrames,
) -> Vec<Value> {
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
    let bytes = captured.0.lock().unwrap();
    std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("SDK frame"))
        .collect()
}

fn prepare_test_agent(out: &SdkOut, redactor: &Arc<Redactor>, stream: bool) -> PendingCall {
    let call: Call = serde_json::from_value(json!({
        "id": 41, "kind": "agent", "name": "helper", "stream": stream,
        "payload": {"prompt": "hello"},
    }))
    .expect("agent call");
    let (session, _requests) = session_with_output(out.clone());
    let replies = ReplyChannels::default().sender;
    let (_, pending) = prepare_call(call, &mut HashMap::new(), replies, &session, redactor)
        .expect("prepare agent call");
    pending
}

fn external_tape_header(
    run_id: &str,
    workflow: Option<&str>,
    spec: &PipelineSpec,
) -> orno_core::execution::TapeHeader {
    orno_core::execution::TapeHeader {
        format_version: orno_core::execution::TAPE_FORMAT_VERSION,
        host: orno_core::execution::TapeHost::Python,
        workflow: workflow.map(str::to_owned),
        script: None,
        run_id: run_id.to_owned(),
        clock_ms: 0.0,
        env: BTreeMap::new(),
        policy_digest: orno_core::execution::TapeHeader::policy_digest(spec),
        refused: None,
    }
}

fn wait_for_tape_call_line(path: &std::path::Path) -> Value {
    let deadline = Instant::now() + STEP_BOUND;
    loop {
        if let Ok(raw) = std::fs::read_to_string(path)
            && let Some(line) = raw.lines().find_map(|line| {
                let parsed: Value = serde_json::from_str(line).ok()?;
                (parsed["type"] == "call").then_some(parsed)
            })
        {
            return line;
        }
        assert!(Instant::now() < deadline, "tape never captured call line");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn replay_inputs(
    run_id: &str,
    spec: &PipelineSpec,
    plan_value: Value,
    tape: orno_core::execution::ReplayTape,
) -> ScriptRunInputs {
    ScriptRunInputs {
        run_id: run_id.to_owned(),
        spec: Arc::new(spec.clone()),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at: tokio::time::Instant::now(),
    }
}

fn frame_from_value(value: Value) -> anyhow::Result<Incoming> {
    Ok(serde_json::from_value(value).expect("valid incoming frame"))
}

struct SdkTestChildGuard {
    child: std::process::Child,
    exited: bool,
}

impl SdkTestChildGuard {
    fn new(child: std::process::Child) -> Self {
        Self {
            child,
            exited: false,
        }
    }

    fn wait_bounded(&mut self, bound: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll child exit") {
                self.exited = true;
                return status;
            }
            if Instant::now() >= deadline {
                drop(self.child.kill());
                reap_child_bounded(&mut self.child, Duration::from_secs(2));
                self.exited = true;
                panic!("child did not exit within {bound:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn reap_child_bounded(child: &mut std::process::Child, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for SdkTestChildGuard {
    fn drop(&mut self) {
        if !self.exited {
            drop(self.child.kill());
            reap_child_bounded(&mut self.child, Duration::from_secs(2));
        }
    }
}

#[test]
fn reply_window_and_in_flight_cancel_edge_paths() {
    let window = ReplyWindow::default();
    assert!(window.is_open());
    // Retiring before grace starts leaves Live open.
    window.retire_grace();
    assert!(window.is_open());

    let future = tokio::time::Instant::now() + Duration::from_secs(10);
    window.begin_grace(future);
    assert!(window.is_open());
    window.retire_grace();
    assert!(!window.is_open());

    // Dropping InFlight retires an active grace window cleanly.
    let mut in_flight = InFlight::with_diagnostic_policy(Arc::new(DiagnosticPolicy::default()));
    let shared_window = Arc::clone(&in_flight.reply_window);
    shared_window.begin_grace(future);
    assert!(shared_window.is_open());

    // Cancelling an unknown call or a non-agent call is a safe no-op.
    let (hub, _rx) = CallbackHub::new();
    let id1 = NonZeroU64::new(1).expect("nz");
    in_flight.cancel(id1, &hub, None);
    in_flight.calls.insert(
        id1,
        PendingCall {
            kind: HostKind::Cmd,
            node_id: Arc::from("cmd#1"),
            structured_reply: None,
            agent: None,
        },
    );
    in_flight.cancel(id1, &hub, None);
    assert!(in_flight.cancelled.is_empty());

    drop(in_flight);
    assert!(!shared_window.is_open());
}
