//! Rust embedders use custom nodes through the external `ScriptRun` channel.

#![cfg(feature = "script")]

mod deadlines;
mod dispatch;
mod failures;
mod names;
mod privacy;
mod replay;
mod resume;
mod size_caps;

use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use orno_core::error::{NodeError, ScriptError};
use orno_core::events::{
    BudgetKind, CallMetadata, Event, EventSink, InMemorySink, NodeFailure, Redactor, RunFailure,
};
use orno_core::execution::{
    OnMiss, ReplayTape, RunnerConfig, ScriptRef, ScriptRunInputs, ScriptRunOutcome, ScriptRunner,
    ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder,
};
use orno_core::node::{
    CustomNodeRequest, NodeExecutor, NodeRegistry, NodeRequest, NodeResponse, ShellNodeRequest,
    ShellOutput,
};
use orno_core::pipeline::PipelineSpec;
use orno_core::script::{
    CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptLimits, ScriptRun, ScriptVm,
};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

const BOUND: Duration = Duration::from_secs(10);
const RUN_ID: &str = "run_custom_fixture";
const RESULT_EMAIL: &str = "fixture-result@example.invalid";
const RESULT_SECRET: &str = "fixture-output-secret-token";
const INPUT_SECRET: &str = "fixture-input-secret-token";
const DIAGNOSTIC_MARKER: &str = "sample-diagnostic-label";
const PANIC_MARKER: &str = "sample-panic-label";

const BLOCKED_INPUT: &str = "fixture-blocked-custom-input";
const BLOCKED_OUTPUT: &str = "fixture-blocked-custom-output";

const OVERSIZED_MARKER: &str = "result-mark";
const OVERSIZED_RESULT_MARKER: &str = "large-value";
const BYTE_CAP: usize = 64;

fn unicode_result(suffix: &str) -> Value {
    let marker = if suffix.is_empty() {
        OVERSIZED_MARKER
    } else {
        OVERSIZED_RESULT_MARKER
    };
    json!({ "echo": format!("{marker}{}{suffix}", "é".repeat(21)) })
}

struct AcknowledgeDrop<'a>(&'a FixtureExecutor);

impl Drop for AcknowledgeDrop<'_> {
    fn drop(&mut self) {
        self.0.wait_dropped.store(true, Ordering::Release);
        self.0.wait_stopped.notify_one();
    }
}

struct PanicOnDrop;

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("{PANIC_MARKER}");
    }
}

#[derive(Default)]
struct FixtureExecutor {
    custom_tag: Option<&'static str>,
    seen: Mutex<Vec<(String, Value)>>,
    entered: Notify,
    release: Notify,
    wait_dropped: AtomicBool,
    wait_stopped: Notify,
    ready_after_release: Option<Duration>,
    result_ready: Notify,
}

impl FixtureExecutor {
    fn seen(&self) -> Vec<(String, Value)> {
        self.seen.lock().expect("fixture lock").clone()
    }

    fn custom_output(&self, payload: Value) -> Value {
        if payload["emit"] == true {
            json!({ "email": RESULT_EMAIL, "text": RESULT_SECRET, "visible": 17 })
        } else if payload == "produce blocked result" {
            json!({"nested": [{"value": BLOCKED_OUTPUT, "token": RESULT_SECRET}]})
        } else if payload["opaque_fixture"] == true {
            payload
        } else if let Some(suffix) = payload["unicode_result_suffix"].as_str() {
            unicode_result(suffix)
        } else if payload.get("item").is_some() {
            json!({ "accepted": true })
        } else if let Some(tag) = self.custom_tag {
            json!({"executor": tag, "echo": payload})
        } else {
            json!({ "echo": payload })
        }
    }
}

#[async_trait]
impl NodeExecutor for FixtureExecutor {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let output = match request {
            NodeRequest::Custom(request) => {
                self.seen
                    .lock()
                    .expect("fixture lock")
                    .push((request.name, request.payload.clone()));
                if request.payload == "wait" {
                    let _acknowledge_drop = AcknowledgeDrop(self);
                    self.entered.notify_one();
                    self.release.notified().await;
                } else if request.payload == "panic on drop" {
                    let _panic_on_drop = PanicOnDrop;
                    self.entered.notify_one();
                    std::future::pending::<()>().await;
                } else if let Some(advance) = self.ready_after_release {
                    self.entered.notify_one();
                    self.release.notified().await;
                    advance_in_current_poll(advance).await;
                    self.result_ready.notify_one();
                } else {
                    self.entered.notify_one();
                }
                if request.payload == "after timeout" {
                    assert!(
                        self.wait_dropped.load(Ordering::Acquire),
                        "the waiting executor still owns work after its slot was reused"
                    );
                }
                if request.payload == "typed-failure" {
                    return Err(NodeError::Execution {
                        id: id.to_owned(),
                        source: Box::new(std::io::Error::other(format!(
                            "custom fixture failed: {DIAGNOSTIC_MARKER}"
                        ))),
                    });
                }
                assert!(request.payload != "panic fixture", "{PANIC_MARKER}");
                self.custom_output(request.payload)
            },
            NodeRequest::Agent(request) => {
                self.seen
                    .lock()
                    .expect("fixture lock")
                    .push(("agent".into(), json!(request.initial_prompt)));
                json!({
                    "output": "built-in agent",
                    "finish_reason": "stop",
                    "total_usage": {"input_tokens": 0, "output_tokens": 0},
                })
            },
            _ => panic!("unexpected fixture request: {request:?}"),
        };
        Ok(NodeResponse {
            node_id: id.to_owned(),
            output,
        })
    }

    async fn run_shell(
        &self,
        _run_id: &str,
        _id: &str,
        request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        assert_eq!(request.command, "fixture");
        self.seen
            .lock()
            .expect("fixture lock")
            .push((request.command, json!(request.args)));
        Ok(ShellOutput {
            stdout: "built-in".into(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

async fn advance_in_current_poll(duration: Duration) {
    let before = Instant::now();
    let mut advance = std::pin::pin!(tokio::time::advance(duration));
    // Tokio advances the paused clock before yielding. Keep this executor poll uninterrupted.
    poll_fn(|cx| {
        assert!(advance.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(Instant::now() - before, duration);
}

#[derive(Default)]
struct HoldCommandStart {
    sink: InMemorySink,
    held: Notify,
    release: Notify,
}

#[async_trait]
impl EventSink for HoldCommandStart {
    async fn record(&self, event: Event) {
        let hold =
            matches!(&event, Event::NodeStarted { node_id, .. } if node_id == "custom/overlap#1");
        self.sink.record(event).await;
        if hold {
            self.held.notify_one();
            self.release.notified().await;
        }
    }
}

struct Run {
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    sink: Arc<InMemorySink>,
}

struct RecordedSink {
    observer: Arc<InMemorySink>,
    sink: Arc<dyn EventSink>,
    config: RunnerConfig,
}

impl Run {
    fn new(
        plan: Value,
        registry: NodeRegistry,
        redactor: Arc<Redactor>,
        config: RunnerConfig,
    ) -> Self {
        let sink = Arc::new(InMemorySink::new());
        Self {
            runner: ScriptRunner::new(sink.clone(), Arc::new(registry), redactor, config),
            inputs: Self::inputs(plan),
            sink,
        }
    }

    fn inputs(plan: Value) -> ScriptRunInputs {
        let spec = PipelineSpec::from_plan_value(plan.clone(), &[]).expect("valid plan");
        ScriptRunInputs {
            run_id: RUN_ID.into(),
            spec: Arc::new(spec),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: Instant::now(),
        }
    }

    async fn record(
        plan: Value,
        registry: NodeRegistry,
        redactor: Arc<Redactor>,
        path: &Path,
    ) -> Self {
        Self::record_with_config(plan, registry, redactor, path, RunnerConfig::default()).await
    }

    async fn record_with_config(
        plan: Value,
        registry: NodeRegistry,
        redactor: Arc<Redactor>,
        path: &Path,
        config: RunnerConfig,
    ) -> Self {
        let sink = Arc::new(InMemorySink::new());
        Self::record_with_sink(
            plan,
            registry,
            redactor,
            path,
            RecordedSink {
                observer: sink.clone(),
                sink,
                config,
            },
        )
        .await
    }

    async fn record_with_sink(
        plan: Value,
        registry: NodeRegistry,
        redactor: Arc<Redactor>,
        path: &Path,
        RecordedSink {
            observer,
            sink,
            config,
        }: RecordedSink,
    ) -> Self {
        let mut inputs = Self::inputs(plan);
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "fixture.js".into(),
                blake3: "0".repeat(64),
            }),
            run_id: RUN_ID.into(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(&inputs.spec),
            refused: None,
        };
        let recorder = TapeRecorder::create(path, header, sink)
            .await
            .expect("new tape");
        let runner = ScriptRunner::new(recorder.clone(), Arc::new(registry), redactor, config);
        inputs.tape.recorder = Some(recorder);
        Self {
            runner,
            inputs,
            sink: observer,
        }
    }

    async fn record_with_held_command(
        spec: Value,
        registry: NodeRegistry,
        path: &Path,
    ) -> (Self, Arc<HoldCommandStart>, Arc<Redactor>) {
        let redactor = Arc::new(Redactor::default());
        let held = Arc::new(HoldCommandStart::default());
        let run = Self::record_with_sink(
            spec,
            registry,
            redactor.clone(),
            path,
            RecordedSink {
                observer: Arc::new(held.sink.clone()),
                sink: held.clone(),
                config: RunnerConfig::default(),
            },
        )
        .await;
        (run, held, redactor)
    }

    async fn drive<T>(
        &self,
        drive_client: impl AsyncFnOnce(&mut Client) -> T,
    ) -> (ScriptRunOutcome, T) {
        let (events, incoming) = mpsc::unbounded_channel();
        let (replies, received) = mpsc::unbounded_channel();
        let mut client = Client {
            events,
            replies,
            received,
        };
        let (outcome, result) = tokio::time::timeout(BOUND, async {
            tokio::join!(
                self.runner
                    .run_with(self.inputs.clone(), |_| Ok(ScriptRun::external(incoming))),
                drive_client(&mut client)
            )
        })
        .await
        .expect("run and caller complete");
        if outcome.ok {
            assert!(
                matches!(
                    client.received.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ),
                "each admitted or rejected request settled once through run completion"
            );
        }
        (outcome, result)
    }

    async fn sync_tape(&self) {
        self.inputs
            .tape
            .recorder
            .as_ref()
            .expect("recorder")
            .finish()
            .await
            .expect("sync tape");
    }

    fn node_frames(&self) -> Vec<Value> {
        self.sink
            .snapshot()
            .into_iter()
            .filter_map(|envelope| {
                matches!(
                    envelope.event,
                    Event::NodeStarted { .. } | Event::NodeFinished { .. }
                )
                .then(|| serde_json::to_value(envelope.event).expect("event JSON"))
            })
            .collect()
    }
}

fn fixture_id(id: u32) -> NonZeroU64 {
    NonZeroU64::new(u64::from(id)).expect("positive fixture ID")
}

struct Client {
    events: mpsc::UnboundedSender<ScriptEvent>,
    replies: mpsc::UnboundedSender<ExternalReply>,
    received: mpsc::UnboundedReceiver<ExternalReply>,
}

impl Client {
    fn custom(&self, id: u32, node: (&str, u32), payload: Value, timeout: Option<Duration>) {
        let (name, seq) = node;
        let request = HostCall::external_custom(
            fixture_id(id),
            CustomNodeRequest {
                name: name.into(),
                payload,
            },
            seq,
            timeout,
            self.replies.clone(),
        )
        .expect("external custom call");
        self.events
            .send(ScriptEvent::Call(request))
            .expect("submit custom call");
    }

    fn command(&self, id: u32, name: &str, seq: u32) {
        let call = HostCall::external(
            fixture_id(id),
            CallRequest {
                kind: HostKind::Cmd,
                name: name.into(),
                seq,
                payload: json!({ "args": ["value"] }),
                metadata: CallMetadata::default(),
            },
            self.replies.clone(),
        )
        .expect("external command");
        self.events
            .send(ScriptEvent::Call(call))
            .expect("submit built-in call");
    }

    async fn reply(&mut self, id: u32) -> ExternalReply {
        let reply = self.received.recv().await.expect("call reply");
        assert_eq!(reply.id, fixture_id(id));
        reply
    }

    fn take_replies(&mut self) -> mpsc::UnboundedReceiver<ExternalReply> {
        let (replies, received) = mpsc::unbounded_channel();
        self.replies = replies;
        std::mem::replace(&mut self.received, received)
    }

    fn finish(&mut self) {
        assert!(matches!(
            self.received.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        self.events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after answers");
    }
}

fn plan(quota: u32) -> Value {
    json!({
        "budget": { "max_agent_calls": 1, "max_cmd_calls": quota, "max_total_tokens": 1, "max_cost_usd": 0.01, "timeout_secs": 30 },
        "commands": { "custom/overlap": { "argv": ["fixture"] } }
    })
}

fn registry(executor: &Arc<FixtureExecutor>, names: &[&str]) -> NodeRegistry {
    let mut registry = NodeRegistry::new();
    registry.register("shell", executor.clone());
    for name in names {
        registry
            .register_custom(name, executor.clone())
            .expect("register custom");
    }
    registry
}

fn rejected(reply: &ExternalReply, expected_id: &str) {
    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["node_id"], expected_id);
    assert!(
        reply.value["kind"]
            .as_str()
            .is_some_and(|kind| !kind.is_empty())
    );
    assert!(
        reply.value["message"]
            .as_str()
            .is_some_and(|message| !message.is_empty())
    );
}

fn typed_rejection(reply: &ExternalReply, expected_id: &str, kind: &str) {
    rejected(reply, expected_id);
    assert_eq!(reply.value["kind"], kind);
}

fn tape_entries(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .expect("read tape")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("tape line"))
        .filter(|line| line["type"] == "call")
        .collect()
}

fn assert_recorded_privacy_refusal(run: &Run, entry: &Value, reply: &Value, id: &str) {
    let frames = run.node_frames();
    let [started, finished]: [&Value; 2] = frames
        .iter()
        .filter(|frame| frame["node_id"] == id)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one lifecycle pair for the privacy refusal");
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["ok"], false);
    let typed = serde_json::from_value::<NodeFailure>(finished["failure"].clone())
        .expect("typed terminal failure");
    assert!(matches!(typed, NodeFailure::PrivacyBlocked));
    assert_eq!(entry["node_id"], id);
    assert_eq!(entry["failure"], finished["failure"]);
    let mut recorded_detail = reply.clone();
    recorded_detail
        .as_object_mut()
        .expect("typed rejection")
        .remove("node_id");
    assert_eq!(entry["result"]["rejected"], recorded_detail);
}

fn assert_protected(run: &Run, path: &Path, reply: &Value, markers: &[&str]) {
    for surface in [
        reply.to_string(),
        serde_json::to_string(&run.sink.snapshot()).expect("event JSON"),
        std::fs::read_to_string(path).expect("recorded tape"),
    ] {
        for marker in markers {
            assert!(
                !surface.contains(marker),
                "raw fixture marker appeared on a public surface"
            );
        }
    }
}

fn assert_custom_still_unpublished(run: &Run, client: &mut Client) {
    assert!(matches!(
        client.received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let events = run.sink.snapshot();
    let custom_events: Vec<_> = events
        .iter()
        .filter(|frame| frame.event.node_id() == Some("custom/ok#1"))
        .map(|frame| &frame.event)
        .collect();
    assert!(
        matches!(custom_events.as_slice(), [Event::NodeStarted { .. }]),
        "{custom_events:?}"
    );
}

fn assert_wall_clock_cutoff(outcome: &ScriptRunOutcome) {
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{outcome:?}"
    );
}

async fn custom_reply(client: &mut Client, payload: &Value) -> ExternalReply {
    client.custom(81, ("ok", 1), payload.clone(), None);
    let reply = client.reply(81).await;
    client.finish();
    reply
}

fn recording_plan(quota: u32, middleware: bool) -> Value {
    let mut spec = plan(quota);
    if middleware {
        spec["middleware"]["pii"] = json!({ "recognizers": [
            { "kind": "regex", "id": "control", "pattern": "^unused-fixture-value$", "action": "block" },
        ] });
    }
    spec
}
