use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use orno_core::agent::cancel_pair;
use orno_core::error::{NodeError, ScriptError};
use orno_core::events::{Event, EventSink, Redactor};
use orno_core::execution::sdk_protocol::{ClientFrame as Incoming, RefusalKind};
use orno_core::execution::{
    InterruptStage, ManagedHooks, OnMiss, PreparedRun, ReplayHooks, ReplayTape, RunBindings,
    RunBuilder, RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape, TAPE_FORMAT_VERSION,
    TapeHeader, TapeHost, TapeRecorder,
};
use orno_core::node::{
    NodeExecutor, NodeRegistry, NodeRequest, NodeResponse, ShellNodeRequest, ShellOutput,
};
use orno_core::pipeline::PipelineSpec;
use serde_json::{Value, json};
use tokio::time::timeout;

use super::super::flags::SdkRunArgs;
use super::{SdkRefusal, run_sdk, sdk, secrets};
use crate::commands::run::sdk::tests::{
    CapturedFrames, NotifyingFrames, drain_captured_frames, session_with_output,
};
use crate::commands::run::sdk_out::SdkOut;

const TEST_BOUND: Duration = Duration::from_secs(10);
const MARKER_REPLAY_CHILD_ENV: &str = "ORNO_TEST_SDK_MARKER_REPLAY_TAPE";

#[test]
fn sdk_refusal_redacts_secrets_and_guarantees_non_empty_message() {
    let redactor = Redactor::new(&BTreeMap::from([(
        "API_KEY".to_owned(),
        "top-secret-token".to_owned(),
    )]));

    let direct = anyhow::Error::new(SdkRefusal {
        kind: RefusalKind::PlanInvalid,
        message: "invalid header top-secret-token".to_owned(),
    });
    let redacted = secrets::redacted_error(&redactor, direct);
    let refusal = redacted
        .downcast_ref::<SdkRefusal>()
        .expect("redacted_error preserves SdkRefusal");
    assert_eq!(refusal.kind, RefusalKind::PlanInvalid);
    assert!(!refusal.message.contains("top-secret-token"), "{refusal:?}");
    assert!(refusal.message.contains("***"), "{refusal:?}");

    let wrapped = anyhow::Error::new(SdkRefusal {
        kind: RefusalKind::PreflightFailed,
        message: "inner failure top-secret-token".to_owned(),
    })
    .context("outer preflight context top-secret-token");
    let redacted = secrets::redacted_error(&redactor, wrapped);
    let refusal = redacted
        .downcast_ref::<SdkRefusal>()
        .expect("redacted_error preserves wrapped SdkRefusal");
    assert_eq!(refusal.kind, RefusalKind::PreflightFailed);
    let rendered = format!("{redacted:#}");
    assert!(!rendered.contains("top-secret-token"), "{rendered}");
    assert!(rendered.contains("outer preflight context"), "{rendered}");
    assert!(rendered.contains("inner failure"), "{rendered}");

    let empty = anyhow::Error::new(SdkRefusal {
        kind: RefusalKind::PreflightFailed,
        message: String::new(),
    });
    let redacted = secrets::redacted_error(&redactor, empty);
    let refusal = redacted
        .downcast_ref::<SdkRefusal>()
        .expect("empty SdkRefusal preserved");
    assert_eq!(refusal.kind, RefusalKind::PreflightFailed);
    assert_eq!(refusal.message, "***");
}

struct SecretMarkerShell;

#[async_trait::async_trait]
impl NodeExecutor for SecretMarkerShell {
    async fn execute(
        &self,
        _run_id: &str,
        _id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("marker replay fixture expects only shell calls");
    }

    async fn run_shell(
        &self,
        _run_id: &str,
        _id: &str,
        _request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        Ok(ShellOutput {
            stdout: "token=super-secret-value\n".to_owned(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn marker_replay_plan() -> Value {
    json!({
        "workflow": "marker-replay",
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30},
        "agents": {
            "helper": {
                "model": "m",
                "provider": "openai",
                "headers": {"Authorization": {"$secret": "API_KEY"}},
                "policy": {
                    "max_iterations": 1,
                    "max_total_tokens": 1000,
                    "max_tool_calls": 0,
                    "max_subagent_depth": 0,
                    "allow_mutations": false,
                    "allow_network": false
                }
            }
        },
        "commands": {"spy": {"argv": ["echo", "unused"]}}
    })
}

fn sdk_tape_header(workflow: &str, run_id: &str, spec: &PipelineSpec) -> TapeHeader {
    TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Python,
        workflow: Some(workflow.to_owned()),
        script: None,
        run_id: run_id.to_owned(),
        clock_ms: 0.0,
        env: BTreeMap::new(),
        policy_digest: TapeHeader::policy_digest(spec),
        refused: None,
    }
}

fn marker_seed_inputs(
    resolved: PipelineSpec,
    plan_value: Value,
    recorder: Arc<TapeRecorder>,
) -> ScriptRunInputs {
    ScriptRunInputs {
        run_id: "run_marker_replay".to_owned(),
        spec: Arc::new(resolved),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: None,
        },
        started_at: tokio::time::Instant::now(),
    }
}

async fn record_marker_replay_tape(tape_path: &Path, plan_value: &Value) {
    let secrets_map = BTreeMap::from([("API_KEY".to_owned(), "super-secret-value".to_owned())]);
    let spec = PipelineSpec::from_plan_value(plan_value.clone(), &["API_KEY".to_owned()])
        .expect("valid plan");
    let resolved = spec.resolve_secrets(&secrets_map).expect("resolve secrets");
    let redactor = Arc::new(Redactor::for_pipeline(
        &spec,
        &secrets_map,
        secrets::host_env,
    ));
    let header = sdk_tape_header("marker-replay", "run_marker_replay", &spec);
    let recorder = TapeRecorder::create_external(tape_path, header)
        .await
        .expect("create external tape");
    let frames = NotifyingFrames::default();
    let out = SdkOut::new(frames.clone(), 64 * 1024).expect("start stdout");
    let sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    sink.attach_recorder(Arc::clone(&recorder));
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(&spec, RunnerConfig::default().max_output_bytes);
    let (script, bridge) = session
        .start_managed(Arc::clone(&redactor), Arc::clone(&sink))
        .expect("start managed session");
    let call = serde_json::from_value(json!({
        "type": "call", "id": 1, "kind": "cmd", "name": "spy", "payload": {"args": []}
    }))
    .expect("call frame");
    requests.try_send(Ok(call)).expect("send call");
    let mut registry = NodeRegistry::new();
    registry.register("shell", Arc::new(SecretMarkerShell));
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
    let inputs = marker_seed_inputs(
        resolved,
        spec.to_plan_value().expect("plan value"),
        Arc::clone(&recorder),
    );
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(script)));
    tokio::select! {
        early = &mut run => panic!("marker seed run ended before reply 1: {early:?}"),
        res = timeout(TEST_BOUND, frames.wait_for_reply_ids(&[1])) => {
            res.expect("marker seed reply 1 flushed");
        }
    }
    requests
        .try_send(Ok(Incoming::Finish {
            output: Some(json!("got ***")),
        }))
        .expect("send finish");
    let outcome = timeout(TEST_BOUND, run).await.expect("record run finishes");
    assert!(outcome.ok, "{outcome:?}");
    bridge.drain().await;
    recorder.finish().await.expect("finish tape");
    assert_eq!(out.shutdown(), crate::commands::run::sdk_out::Drain::Clean);
    assert_marker_seed_tape_has_call(tape_path);
}

fn assert_marker_seed_tape_has_call(tape_path: &Path) {
    let raw = std::fs::read_to_string(tape_path).expect("read marker seed tape");
    let calls: Vec<Value> = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("tape JSON"))
        .filter(|entry| entry["type"] == "call")
        .collect();
    assert_eq!(calls.len(), 1, "expected 1 call line in marker seed: {raw}");
    assert_eq!(calls[0]["node_id"], "spy#1");
}

struct TestChildGuard {
    child: Child,
    exited: bool,
}

impl TestChildGuard {
    fn new(child: Child) -> Self {
        Self {
            child,
            exited: false,
        }
    }

    fn wait_bounded(&mut self, bound: Duration) -> ExitStatus {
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

fn reap_child_bounded(child: &mut Child, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

impl Drop for TestChildGuard {
    fn drop(&mut self) {
        if !self.exited {
            drop(self.child.kill());
            reap_child_bounded(&mut self.child, Duration::from_secs(2));
        }
    }
}

fn spawn_pipe_reader(mut pipe: impl Read + Send + 'static) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        drop(pipe.read_to_end(&mut buf));
        drop(tx.send(buf));
    });
    rx
}

async fn assert_marker_strict_replay_preserves_stars() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("marker.ndjson");
    let plan_value = marker_replay_plan();
    record_marker_replay_tape(&tape_path, &plan_value).await;
    let recorded = std::fs::read_to_string(&tape_path).expect("read recorded tape");
    assert!(recorded.contains(r"token=***\n"), "{recorded}");
    assert!(!recorded.contains("super-secret-value"), "{recorded}");

    let thread = std::thread::current();
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", thread.name().expect("test name"), "--nocapture"])
        .env(MARKER_REPLAY_CHILD_ENV, &tape_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn strict replay child");
    let stdout_rx = spawn_pipe_reader(child.stdout.take().expect("child stdout"));
    let stderr_rx = spawn_pipe_reader(child.stderr.take().expect("child stderr"));
    let mut stdin = child.stdin.take().expect("child stdin");
    let mut guard = TestChildGuard::new(child);
    for frame in [
        json!({"type": "start", "plan": plan_value, "env": {}, "secrets": {}}),
        json!({"type": "call", "id": 1, "kind": "cmd", "name": "spy", "payload": {"args": []}}),
        json!({"type": "finish", "output": "got ***"}),
    ] {
        writeln!(stdin, "{frame}").expect("write stdin frame");
    }
    drop(stdin);
    let status = guard.wait_bounded(TEST_BOUND);
    let stdout = String::from_utf8(
        stdout_rx
            .recv_timeout(TEST_BOUND)
            .expect("bounded stdout read"),
    )
    .expect("UTF-8 stdout");
    let stderr = String::from_utf8(
        stderr_rx
            .recv_timeout(TEST_BOUND)
            .expect("bounded stderr read"),
    )
    .expect("UTF-8 stderr");
    assert!(status.success(), "{stdout}\n{stderr}");
    assert_marker_replay_frames(&stdout);
}

fn assert_marker_replay_frames(stdout: &str) {
    let frames: Vec<Value> = stdout
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str(line).expect("NDJSON frame"))
        .collect();
    let ready = frames.iter().find(|f| f["type"] == "ready").expect("ready");
    assert_eq!(ready["run_id"], "run_marker_replay");
    assert_eq!(ready["env"], json!({}));
    assert!(frames.iter().any(|f| f["type"] == "started"));
    let reply = frames.iter().find(|f| f["type"] == "reply").expect("reply");
    assert_eq!(reply["id"], 1);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["stdout"], "token=***\n");
    let run_finished = frames
        .iter()
        .find(|f| f["event"]["event"]["type"] == "run_finished")
        .expect("run_finished");
    assert_eq!(run_finished["event"]["event"]["ok"], true);
    assert_eq!(run_finished["event"]["event"]["output"], json!("got ***"));
    let finished = frames
        .iter()
        .find(|f| f["type"] == "finished")
        .expect("finished");
    assert_eq!(finished["ok"], true);
}

struct StartGate {
    inner: Arc<sdk::SdkEventSink>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl EventSink for StartGate {
    async fn record(&self, event: Event) {
        let is_start = matches!(event, Event::RunStarted { .. });
        self.inner.record(event).await;
        if is_start {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

async fn start_gate_prepared_run(
    tape_path: &Path,
    spec: &PipelineSpec,
    redactor: &Arc<Redactor>,
    out: &SdkOut,
) -> (PreparedRun, Arc<sdk::SdkEventSink>, Arc<StartGate>) {
    let header = sdk_tape_header("start-gate-demo", "run_start_gate", spec);
    let recorder = TapeRecorder::create_external(tape_path, header)
        .await
        .expect("create tape");
    let sdk_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(redactor)));
    sdk_sink.attach_recorder(Arc::clone(&recorder));
    let gate = Arc::new(StartGate {
        inner: Arc::clone(&sdk_sink),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let prepared = RunBuilder::new(spec.clone(), gate.clone(), Arc::clone(redactor))
        .preflight(&BTreeMap::new())
        .expect("preflight")
        .start(
            RunBindings {
                run_id: "run_start_gate".to_owned(),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                started_at: tokio::time::Instant::now(),
                tape: ScriptTape {
                    recorder: Some(recorder),
                    replay: None,
                },
            },
            std::future::pending(),
        )
        .await
        .expect("start prepared");
    (prepared, sdk_sink, gate)
}

fn assert_before_script_live_frames(out: &SdkOut, captured: &CapturedFrames) {
    let frames = drain_captured_frames(out, captured);
    assert!(frames.iter().any(|f| f["type"] == "started"));
    assert!(
        frames
            .iter()
            .any(|f| f["event"]["event"]["type"] == "run_started")
    );
}

async fn record_before_script_run_started_true(
    tape_path: &Path,
    spec: &PipelineSpec,
    redactor: &Arc<Redactor>,
) {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 64 * 1024).expect("start stdout");
    let (prepared, sdk_sink, gate) = start_gate_prepared_run(tape_path, spec, redactor, &out).await;
    let (session, _requests) = session_with_output(out.clone());
    let (cancel_handle, cancel_signal) = cancel_pair();
    let (script_slot, bridge_slot) = (Arc::new(Mutex::new(None)), Arc::new(Mutex::new(None)));
    let (s_in, b_in, r_in) = (
        Arc::clone(&script_slot),
        Arc::clone(&bridge_slot),
        Arc::clone(redactor),
    );
    let hooks = ManagedHooks {
        before_run_started: move || {
            let (script, bridge) = session
                .start_managed(r_in, sdk_sink)
                .map_err(|err| ScriptError::Engine(err.to_string()))?;
            *s_in.lock().unwrap() = Some(script);
            *b_in.lock().unwrap() = Some(bridge);
            Ok(())
        },
        start: move |_| Ok(script_slot.lock().unwrap().take().unwrap()),
        stop: || {},
        before_terminal: move || async move {
            let bridge = bridge_slot.lock().unwrap().take();
            if let Some(bridge) = bridge {
                bridge.drain().await;
            }
        },
    };
    let mut live = Box::pin(prepared.run_with_drain(&cancel_signal, hooks));
    tokio::select! {
        early = &mut live => panic!("run ended before StartGate: {early:?}"),
        entered = timeout(TEST_BOUND, gate.entered.notified()) => entered.expect("start gate"),
    }
    cancel_handle.cancel();
    gate.release.notify_one();
    let completion = timeout(TEST_BOUND, live).await.expect("live interrupt");
    assert!(completion.started);
    assert_eq!(
        completion.interrupt_stage,
        Some(InterruptStage::BeforeScript)
    );
    assert_before_script_live_frames(&out, &captured);
}

async fn assert_before_script_replay_omits_started(
    tape_path: &Path,
    plan_value: Value,
    spec: PipelineSpec,
    redactor: Arc<Redactor>,
) {
    let tape = ReplayTape::load(tape_path, OnMiss::Fail).expect("load strict tape");
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 64 * 1024).expect("start replay stdout");
    let replay_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let runner = ScriptRunner::new(
        replay_sink,
        Arc::new(NodeRegistry::new()),
        redactor,
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: tape.header().run_id.clone(),
        spec: Arc::new(spec),
        env: tape.header().env.clone(),
        clock_ms: tape.header().clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at: tokio::time::Instant::now(),
    };
    let (_cancel_handle, cancel_signal) = cancel_pair();
    let started_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let started_flag = Arc::clone(&started_called);
    let hooks = ReplayHooks {
        before_run_started: move || {
            started_flag.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        },
        start: |_| panic!("before_script replay must not start script"),
        before_terminal: || async {},
    };
    let (outcome, cancelled) = timeout(
        TEST_BOUND,
        runner.run_replay_with(inputs, &cancel_signal, hooks),
    )
    .await
    .expect("replay finishes");
    assert!(!cancelled && !started_called.load(std::sync::atomic::Ordering::SeqCst));
    assert!(!outcome.ok && outcome.error.is_none());
    sdk::send_finished(&out, &outcome).await.expect("finished");
    assert_before_script_replay_frames(&drain_captured_frames(&out, &captured));
}

fn assert_before_script_replay_frames(frames: &[Value]) {
    assert!(
        frames.iter().all(|f| f["type"] != "started"),
        "strict replay of BeforeScript must omit Started: {frames:?}"
    );
    assert!(
        frames
            .iter()
            .any(|f| f["event"]["event"]["type"] == "run_started")
    );
    let run_finished = frames
        .iter()
        .find_map(|f| {
            let ev = &f["event"]["event"];
            (ev["type"] == "run_finished").then_some(ev)
        })
        .expect("replayed run_finished event");
    assert_eq!(run_finished["ok"], false, "{run_finished}");
    assert!(run_finished["error"].is_null(), "{run_finished}");
    assert!(
        run_finished["failed_nodes"]
            .as_array()
            .is_some_and(|nodes| nodes.iter().any(|n| n == "<interrupted>")),
        "expected <interrupted> in failed_nodes: {run_finished}"
    );
    assert_eq!(
        frames.last().expect("finished"),
        &json!({"type": "finished", "ok": false, "error": "run was interrupted"})
    );
}

async fn assert_start_gate_before_script_true_recording_and_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("start-gate.ndjson");
    let plan_value = json!({
        "workflow": "start-gate-demo",
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "commands": {"noop": {"argv": ["echo", "never"]}}
    });
    let spec = PipelineSpec::from_plan_value(plan_value.clone(), &[]).expect("valid plan");
    let redactor = Arc::new(Redactor::default());
    record_before_script_run_started_true(&tape_path, &spec, &redactor).await;

    let raw = std::fs::read_to_string(&tape_path).expect("read tape");
    let entries: Vec<Value> = raw
        .lines()
        .map(|line| serde_json::from_str(line).expect("tape JSON"))
        .collect();
    assert!(!entries.iter().any(|e| e["type"] == "call"), "{entries:?}");
    assert_eq!(
        entries.last().expect("terminal marker"),
        &json!({"type": "interrupted", "stage": "before_script", "run_started": true})
    );
    assert_before_script_replay_omits_started(&tape_path, plan_value, spec, redactor).await;
}

#[tokio::test]
async fn sdk_replay_redactor_preserves_literal_redaction_marker_and_start_gate_before_script_true()
{
    if let Ok(tape) = std::env::var(MARKER_REPLAY_CHILD_ENV) {
        run_sdk(SdkRunArgs {
            host: Some("python".to_owned()),
            replay: Some(PathBuf::from(tape)),
            record: None,
            resume: None,
        })
        .await
        .expect("strict replay with literal *** succeeds");
        return;
    }
    assert_marker_strict_replay_preserves_stars().await;
    assert_start_gate_before_script_true_recording_and_replay().await;
}
