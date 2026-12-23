//! Rust embedders use custom nodes through the external `ScriptRun` channel.
#![cfg(feature = "script")]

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
const PRIVATE_NAME: &str = "privateNode";
const PRIVATE_OVERLAP: &str = "privateOverlap";
const BLOCKED_INPUT: &str = "fixture-blocked-custom-input";
const BLOCKED_OUTPUT: &str = "fixture-blocked-custom-output";
const OVERSIZED_INPUT_MARKER: &str = "öö";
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

#[derive(Default)]
struct HoldCustomFinish {
    sink: InMemorySink,
    held: Notify,
    release: Notify,
}

#[async_trait]
impl EventSink for HoldCustomFinish {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "custom/ok#1") {
            self.held.notify_one();
            self.release.notified().await;
        }
        self.sink.record(event).await;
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

async fn accepted_calls(client: &mut Client) -> Vec<Value> {
    client.custom(11, ("overlap", 1), json!("shadow"), None);
    typed_rejection(
        &client.reply(11).await,
        "custom/overlap#1",
        "duplicate_node_id",
    );
    client.command(12, "custom/overlap", 1);
    let command = client.reply(12).await;
    assert!(
        command.ok && command.value["ok"] == true,
        "{:?}",
        command.value
    );
    assert_eq!(command.value["stdout"], "built-in");
    let opaque = opaque_payload();
    client.custom(13, ("ok", 1), opaque.clone(), None);
    let first = client.reply(13).await;
    assert!(first.ok);
    assert_eq!(first.value, opaque);
    client.custom(14, ("ok", 1), json!("different request"), None);
    typed_rejection(&client.reply(14).await, "custom/ok#1", "duplicate_node_id");
    client.custom(15, ("ok", 2), json!(["second"]), None);
    let second = client.reply(15).await;
    assert!(second.ok);
    assert_eq!(second.value, json!({"echo": ["second"]}));
    vec![command.value, first.value, second.value]
}

fn opaque_payload() -> Value {
    json!({
        "opaque_fixture": true,
        "workspace": {"name": "absent", "path": "synthetic"},
        "total_usage": {"input_tokens": 80, "output_tokens": 200, "cost_usd": 3.0}
    })
}

#[tokio::test]
async fn built_in_priority_and_unique_custom_ids_preserve_quota_tape_and_strict_replay() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("custom.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let live = Run::record(
        plan(3),
        registry(&fixture, &["overlap", "ok"]),
        Arc::default(),
        &path,
    )
    .await;
    let (recorded_outcome, recorded_replies) = live
        .drive(async |client| {
            let replies = accepted_calls(client).await;
            client.finish();
            replies
        })
        .await;
    assert!(recorded_outcome.ok, "{recorded_outcome:?}");
    assert!(recorded_outcome.failed_nodes.is_empty());
    assert_eq!(
        fixture.seen(),
        [
            ("fixture".into(), json!(["value"])),
            ("ok".into(), opaque_payload()),
            ("ok".into(), json!(["second"])),
        ]
    );
    live.sync_tape().await;
    let frames = assert_recorded_built_in_and_custom_calls(&live, &path, &recorded_replies);

    let no_live_calls = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(3),
        registry(&no_live_calls, &["overlap", "ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    replay.inputs.tape.replay =
        Some(ReplayTape::load(&path, OnMiss::Fail).expect("unique tape ids"));
    let (replayed_outcome, replayed_replies) = replay
        .drive(async |client| {
            let replies = accepted_calls(client).await;
            client.finish();
            replies
        })
        .await;
    assert!(replayed_outcome.ok, "{replayed_outcome:?}");
    assert_eq!(replayed_replies, recorded_replies);
    assert_eq!(replay.node_frames(), frames);
    assert!(no_live_calls.seen().is_empty());
}

fn assert_recorded_built_in_and_custom_calls(
    run: &Run,
    path: &Path,
    replies: &[Value],
) -> Vec<Value> {
    let entries = tape_entries(path);
    let ids = ["custom/overlap#1", "custom/ok#1", "custom/ok#2"];
    assert_eq!(
        entries
            .iter()
            .map(|line| line["node_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ids
    );
    assert_ne!(entries[1]["request_hash"], entries[2]["request_hash"]);
    for (entry, reply) in entries.iter().zip(replies) {
        assert_eq!(entry["result"]["resolved"], *reply);
    }
    assert_eq!(
        entries[1]["usage"],
        json!({"total_tokens": 0, "input_tokens": 0, "output_tokens": 0})
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 6);
    let (pairs, _) = frames.as_chunks::<2>();
    for ((pair, id), kind) in pairs.iter().zip(ids).zip(["cmd", "custom/ok", "custom/ok"]) {
        assert_eq!(pair[0]["type"], "node_started");
        assert_eq!(pair[1]["type"], "node_finished");
        for event in pair {
            assert_eq!(event["node_id"], id);
            assert_eq!(event["node_kind"], kind);
        }
        assert_eq!(pair[1]["ok"], true);
    }
    frames
}

#[tokio::test]
async fn a_custom_and_a_command_use_the_same_quota_before_the_next_call_is_refused() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(2),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(21, ("ok", 1), json!("first"), None);
            assert!(client.reply(21).await.ok);
            client.command(22, "custom/overlap", 1);
            assert!(client.reply(22).await.ok);
            client.custom(23, ("ok", 2), json!("over quota"), None);
            client
                .events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("queue normal finish");
        })
        .await;
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::CmdCalls
            })
        ),
        "{outcome:?}"
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 4);
    assert!(frames.iter().all(|event| event["node_id"] != "custom/ok#2"));
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("first")),
            ("fixture".into(), json!(["value"]))
        ]
    );
}

#[tokio::test]
async fn custom_nodes_share_the_parallel_slot_and_a_duplicate_never_waits_for_it() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(3),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_parallel_calls: 1,
            ..RunnerConfig::default()
        },
    );
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(31, ("ok", 1), json!("wait"), None);
            fixture.entered.notified().await;
            client.command(32, "custom/overlap", 1);
            client.custom(33, ("ok", 2), json!("queued"), None);
            client.custom(34, ("ok", 2), json!("duplicate queued"), None);
            typed_rejection(&client.reply(34).await, "custom/ok#2", "duplicate_node_id");
            client.custom(35, ("ok", 1), json!("duplicate running"), None);
            typed_rejection(&client.reply(35).await, "custom/ok#1", "duplicate_node_id");
            let during = run.node_frames();
            assert_eq!(during.len(), 1);
            assert_eq!(during[0]["node_id"], "custom/ok#1");
            fixture.release.notify_one();
            assert_eq!(client.reply(31).await.value, json!({"echo": "wait"}));
            assert_eq!(client.reply(32).await.value["stdout"], "built-in");
            assert_eq!(client.reply(33).await.value, json!({"echo": "queued"}));
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("wait")),
            ("fixture".into(), json!(["value"])),
            ("ok".into(), json!("queued")),
        ]
    );
    let queued: Vec<_> = run
        .node_frames()
        .into_iter()
        .filter(|event| event["node_id"] == "custom/ok#2")
        .map(|event| event["type"].clone())
        .collect();
    assert_eq!(queued, [json!("node_started"), json!("node_finished")]);
}

#[tokio::test]
async fn declared_agent_has_priority_over_a_colliding_custom_call() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &["overlapAgent", "ok"]);
    registry.register("agent", fixture.clone());
    let run = Run::new(
        plan_with_colliding_agent(),
        registry,
        Arc::default(),
        RunnerConfig::default(),
    );

    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(36, ("overlapAgent", 1), json!("shadow"), None);
            typed_rejection(
                &client.reply(36).await,
                "custom/overlapAgent#1",
                "duplicate_node_id",
            );
            let agent = HostCall::external(
                fixture_id(37),
                CallRequest {
                    kind: HostKind::Agent,
                    name: "custom/overlapAgent".into(),
                    seq: 1,
                    payload: json!({"prompt": "built-in prompt"}),
                    metadata: CallMetadata::default(),
                },
                client.replies.clone(),
            )
            .expect("external agent");
            client
                .events
                .send(ScriptEvent::Call(agent))
                .expect("submit agent");
            let answer = client.reply(37).await;
            assert!(answer.ok, "{:?}", answer.value);
            assert_eq!(answer.value["text"], "built-in agent");

            client.custom(38, ("ok", 1), json!("remaining quota"), None);
            assert_eq!(
                client.reply(38).await.value,
                json!({"echo": "remaining quota"})
            );
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("agent".into(), json!("built-in prompt")),
            ("ok".into(), json!("remaining quota")),
        ]
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 4);
    for event in &frames[..2] {
        assert_eq!(event["node_id"], "custom/overlapAgent#1");
        assert_eq!(event["node_kind"], "agent");
    }
}

fn plan_with_colliding_agent() -> Value {
    let mut spec = plan(1);
    spec["agents"] = json!({"custom/overlapAgent": {
        "model": "fixture",
        "provider": "openai",
        "price": { "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 },
        "allowed_tools": [],
        "policy": {
            "max_iterations": 1,
            "max_total_tokens": 1,
            "max_tool_calls": 0,
            "max_subagent_depth": 0,
            "allow_mutations": false,
            "allow_network": false
        }
    }});
    spec
}

#[tokio::test]
async fn malformed_custom_invocation_names_never_reach_execution_or_node_events() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(1),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );

    let (outcome, ()) = run
        .drive(async |client| {
            for (id, name) in [(74, "bad/name"), (75, "9leadingDigit"), (76, "écho")] {
                let request = HostCall::external_custom(
                    fixture_id(id),
                    CustomNodeRequest {
                        name: name.into(),
                        payload: json!("invalid"),
                    },
                    1,
                    None,
                    client.replies.clone(),
                );
                if let Ok(request) = request {
                    client
                        .events
                        .send(ScriptEvent::Call(request))
                        .expect("submit");
                    let answer = client.reply(id).await;
                    assert!(!answer.ok, "{name}: {:?}", answer.value);
                    assert!(answer.value["kind"].is_string());
                    assert!(answer.value["message"].is_string());
                }
            }
            assert!(run.node_frames().is_empty());
            assert!(fixture.seen().is_empty());
            client.custom(77, ("ok", 1), json!("valid control"), None);
            assert_eq!(
                client.reply(77).await.value,
                json!({"echo": "valid control"})
            );
            client.finish();
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(run.node_frames().len(), 2);
    assert_eq!(fixture.seen(), [("ok".into(), json!("valid control"))]);
}

#[tokio::test]
async fn an_unregistered_custom_name_cannot_dispatch_to_the_built_in_executor() {
    let fixture = Arc::new(FixtureExecutor::default());
    let bare_sentinel = Arc::new(FixtureExecutor::default());
    let prefixed_sentinel = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &[]);
    registry.register("unknown", bare_sentinel.clone());
    registry.register("custom/unknown", prefixed_sentinel.clone());
    let run = Run::new(plan(1), registry, Arc::default(), RunnerConfig::default());
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(34, ("unknown", 1), json!(null), None);
            let reply = client.reply(34).await;
            client.finish();
            reply
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    typed_rejection(&reply, "custom/unknown#1", "no_executor_registered");
    assert_eq!(reply.value["node_kind"], "custom/unknown");
    assert!(matches!(
        run.sink.snapshot().last().map(|event| &event.event),
        Some(Event::RunFinished { failed_nodes, .. }) if failed_nodes == &["custom/unknown#1"]
    ));
    assert!(fixture.seen().is_empty());
    assert!(bare_sentinel.seen().is_empty());
    assert!(prefixed_sentinel.seen().is_empty());
}

#[test]
fn custom_registration_accepts_ascii_names_and_refuses_reserved_invalid_and_duplicate_names() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &["Alpha_1-next"]);
    for name in [
        "Alpha_1-next",
        "agent",
        "cmd",
        "shell",
        "worktree",
        "merge",
        "",
        "1alpha",
        "x/y",
        "with space",
        "Écho",
    ] {
        assert!(
            registry.register_custom(name, fixture.clone()).is_err(),
            "{name:?}"
        );
    }
    let request = NodeRequest::Custom(CustomNodeRequest {
        name: "Alpha_1-next".into(),
        payload: json!([1, "two"]),
    });
    assert_eq!(
        serde_json::to_value(request).expect("map-shaped tagged request"),
        json!({"kind": "custom", "name": "Alpha_1-next", "payload": [1, "two"]})
    );
}

#[tokio::test]
async fn a_duplicate_custom_registration_preserves_the_original_executor() {
    let original = Arc::new(FixtureExecutor {
        custom_tag: Some("original"),
        ..FixtureExecutor::default()
    });
    let replacement = Arc::new(FixtureExecutor {
        custom_tag: Some("replacement"),
        ..FixtureExecutor::default()
    });
    let mut registry = registry(&original, &["ok"]);
    assert!(registry.register_custom("ok", replacement.clone()).is_err());

    let run = Run::new(plan(1), registry, Arc::default(), RunnerConfig::default());
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(39, ("ok", 1), json!("still registered"), None);
            let reply = client.reply(39).await;
            client.finish();
            reply
        })
        .await;

    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(
        reply.value,
        json!({"executor": "original", "echo": "still registered"})
    );
    assert_eq!(original.seen(), [("ok".into(), json!("still registered"))]);
    assert!(replacement.seen().is_empty());
}

#[test]
fn custom_host_call_rejects_zero_sequence_and_timeout() {
    let (replies, mut received) = mpsc::unbounded_channel();
    for (seq, timeout) in [(0, None), (1, Some(Duration::ZERO))] {
        let refused = HostCall::external_custom(
            fixture_id(35),
            CustomNodeRequest {
                name: "ok".into(),
                payload: json!(null),
            },
            seq,
            timeout,
            replies.clone(),
        );
        assert!(refused.is_err(), "seq={seq}, timeout={timeout:?}");
    }
    assert!(matches!(
        received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn custom_name_privacy_blocks_dispatch_and_custom_content_is_protected_before_and_after_execution()
 {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("protected.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(2);
    spec["commands"][format!("custom/{PRIVATE_OVERLAP}")] = json!({"argv": ["fixture"]});
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "email", "id": "contact", "action": "redact" },
        { "kind": "regex", "id": "identity", "action": "block",
          "pattern": format!("^({PRIVATE_NAME}|{PRIVATE_OVERLAP})$") }
    ] });
    let redactor = Arc::new(Redactor::default());
    redactor.register(INPUT_SECRET);
    redactor.register(RESULT_SECRET);
    let run = Run::record(
        spec,
        registry(&fixture, &[PRIVATE_NAME, PRIVATE_OVERLAP, "visible"]),
        redactor,
        &path,
    )
    .await;
    let (outcome, refusal) = run
        .drive(async |client| drive_name_privacy_calls(&run, client).await)
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["privacy-refusal:41"]);
    assert_eq!(
        fixture.seen(),
        [(
            "visible".into(),
            json!({
                "email": "[REDACTED:EMAIL]", "text": "***", "emit": true,
            })
        )]
    );
    run.sync_tape().await;
    let entries = tape_entries(&path);
    let [blocked, redacted] = entries.as_slice() else {
        panic!("the eventless collision must have no tape entry: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, blocked, &refusal, "privacy-refusal:41");
    assert_eq!(
        redacted["result"]["resolved"],
        json!({
            "email": "[REDACTED:EMAIL]", "text": "***", "visible": 17,
        })
    );
    assert_protected(
        &run,
        &path,
        &refusal,
        &[
            PRIVATE_NAME,
            PRIVATE_OVERLAP,
            INPUT_SECRET,
            "fixture-input@example.invalid",
            RESULT_EMAIL,
            RESULT_SECRET,
        ],
    );
}

async fn drive_name_privacy_calls(run: &Run, client: &mut Client) -> Value {
    client.custom(40, (PRIVATE_OVERLAP, 1), json!("shadow"), None);
    let collision = client.reply(40).await;
    typed_rejection(&collision, "privacy-refusal:40", "duplicate_node_id");
    assert!(!collision.value.to_string().contains(PRIVATE_OVERLAP));
    assert!(run.node_frames().is_empty());

    client.custom(41, (PRIVATE_NAME, 1), json!("never dispatched"), None);
    let refusal = client.reply(41).await;
    typed_rejection(&refusal, "privacy-refusal:41", "privacy_blocked");
    client.custom(
        42,
        ("visible", 1),
        json!({
            "email": "fixture-input@example.invalid",
            "text": INPUT_SECRET,
            "emit": true,
        }),
        None,
    );
    let reply = client.reply(42).await;
    assert!(reply.ok, "{:?}", reply.value);
    assert_eq!(
        reply.value,
        json!({
            "email": "[REDACTED:EMAIL]", "text": "***", "visible": 17,
        })
    );
    client.finish();
    refusal.value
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

#[rstest]
#[case::blocked_input(json!({"nested": [{"value": BLOCKED_INPUT, "token": INPUT_SECRET}]}), vec![])]
#[case::blocked_result(
    json!("produce blocked result"),
    vec![("ok".into(), json!("produce blocked result"))]
)]
#[tokio::test]
async fn custom_content_block_settles_privately(
    #[case] payload: Value,
    #[case] expected_dispatches: Vec<(String, Value)>,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("content-refusal.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(1);
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "regex", "id": "input", "pattern": format!("^{BLOCKED_INPUT}$"), "action": "block" },
        { "kind": "regex", "id": "result", "pattern": format!("^{BLOCKED_OUTPUT}$"), "action": "block" },
    ] });
    let redactor = Arc::new(Redactor::default());
    redactor.register(INPUT_SECRET);
    redactor.register(RESULT_SECRET);
    let run = Run::record(spec, registry(&fixture, &["ok"]), redactor, &path).await;

    let (outcome, refusal) = run
        .drive(async |client| {
            client.custom(44, ("ok", 1), payload, None);
            let refusal = client.reply(44).await;
            typed_rejection(&refusal, "custom/ok#1", "privacy_blocked");
            client.finish();
            refusal.value
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_eq!(fixture.seen(), expected_dispatches);
    run.inputs
        .tape
        .recorder
        .as_ref()
        .expect("recorder")
        .finish()
        .await
        .expect("sync tape");
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("one recorded privacy refusal: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, entry, &refusal, "custom/ok#1");
    assert!(ReplayTape::load(&path, OnMiss::Fail).is_ok());
    assert_protected(
        &run,
        &path,
        &refusal,
        &[BLOCKED_INPUT, BLOCKED_OUTPUT, INPUT_SECRET, RESULT_SECRET],
    );
}

#[tokio::test]
async fn a_registered_custom_executor_error_is_protected_and_settles_before_a_successful_sibling() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("executor-error.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let redactor = Arc::new(Redactor::default());
    redactor.register(DIAGNOSTIC_MARKER);
    let run = Run::record(plan(2), registry(&fixture, &["ok"]), redactor, &path).await;

    let (outcome, rejection) = run
        .drive(async |client| {
            client.custom(47, ("ok", 1), json!("typed-failure"), None);
            let rejection = client.reply(47).await;
            rejected(&rejection, "custom/ok#1");
            client.custom(48, ("ok", 2), json!("continues"), None);
            let sibling = client.reply(48).await;
            assert!(sibling.ok);
            assert_eq!(sibling.value, json!({"echo": "continues"}));
            client.finish();
            rejection.value
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("typed-failure")),
            ("ok".into(), json!("continues"))
        ]
    );
    assert_eq!(rejection["kind"], "executor_error");
    let error = rejection["error"]
        .as_str()
        .expect("typed executor diagnostic");
    assert!(error.contains("custom fixture failed: ***"), "{error}");

    let frames = run.node_frames();
    let [started, failed, sibling_started, sibling_finished] = frames.as_slice() else {
        panic!("one lifecycle pair per executor call: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(started["node_id"], "custom/ok#1");
    assert_eq!(failed["type"], "node_finished");
    assert_eq!(failed["node_id"], "custom/ok#1");
    assert_eq!(failed["ok"], false);
    assert_eq!(failed["failure"]["kind"], "executor_error");
    assert_eq!(failed["failure"]["error"], error);
    assert_eq!(sibling_started["type"], "node_started");
    assert_eq!(sibling_started["node_id"], "custom/ok#2");
    assert_eq!(sibling_finished["type"], "node_finished");
    assert_eq!(sibling_finished["node_id"], "custom/ok#2");
    assert_eq!(sibling_finished["ok"], true);

    assert_recorded_executor_error(&run, &path, &rejection, failed).await;
}

async fn assert_recorded_executor_error(run: &Run, path: &Path, rejection: &Value, failed: &Value) {
    run.sync_tape().await;
    let entries = tape_entries(path);
    let [failed_call, sibling_call] = entries.as_slice() else {
        panic!("one tape entry per executor call: {entries:?}");
    };
    assert_eq!(failed_call["node_id"], "custom/ok#1");
    assert_eq!(failed_call["failure"], failed["failure"]);
    assert_eq!(failed_call["result"]["rejected"]["kind"], rejection["kind"]);
    assert_eq!(
        failed_call["result"]["rejected"]["error"],
        rejection["error"]
    );
    assert_eq!(
        failed_call["result"]["rejected"]["message"],
        rejection["message"]
    );
    assert_eq!(sibling_call["node_id"], "custom/ok#2");
    assert_eq!(
        sibling_call["result"]["resolved"],
        json!({"echo": "continues"})
    );
    for surface in [
        rejection.to_string(),
        serde_json::to_string(&run.sink.snapshot()).expect("events JSON"),
        std::fs::read_to_string(path).expect("recorded tape"),
    ] {
        assert!(
            !surface.contains(DIAGNOSTIC_MARKER),
            "raw executor error was published"
        );
    }
}

#[rstest]
#[case::in_task(false)]
#[case::on_drop(true)]
#[tokio::test(start_paused = true)]
async fn custom_executor_panic_settles_with_a_generic_diagnostic(#[case] panic_on_drop: bool) {
    const NODE_ID: &str = "custom/panic#1";
    const DIAGNOSTIC: &str = "custom executor panicked";

    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("executor-panic.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let redactor = Arc::new(Redactor::default());
    redactor.register(PANIC_MARKER);
    let run = Run::record(
        recording_plan(1, false),
        registry(&fixture, &["panic"]),
        redactor,
        &path,
    )
    .await;
    let (outcome, (reply, mut replies)) = run
        .drive(async |client| {
            if panic_on_drop {
                let limit = Duration::from_secs(2);
                client.custom(49, ("panic", 1), json!("panic on drop"), Some(limit));
                fixture.entered.notified().await;
                tokio::time::advance(limit + Duration::from_millis(1)).await;
            } else {
                client.custom(49, ("panic", 1), json!("panic fixture"), None);
            }
            // Let an unsettled call close the reply channel when its task unwinds.
            let mut replies = client.take_replies();
            let reply = replies.recv().await;
            if let Some(reply) = &reply {
                client
                    .events
                    .send(ScriptEvent::Finished(Err(ScriptError::Exception {
                        message: reply.value["message"]
                            .as_str()
                            .expect("reply message")
                            .into(),
                        stack: String::new(),
                    })))
                    .expect("propagate the rejection to the run result");
            }
            (reply, replies)
        })
        .await;

    assert!(
        !format!("{:?}", outcome.error).contains(PANIC_MARKER),
        "the run error exposed the synthetic panic marker"
    );
    let failure = json!(NodeFailure::ExecutorError {
        error: DIAGNOSTIC.into()
    });
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one executor lifecycle pair: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], NODE_ID);
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["failure"], failure);

    let reply = reply.expect("executor panic settles with a reply");
    assert_eq!(reply.id, fixture_id(49));
    assert!(replies.try_recv().is_err(), "expected only one reply");
    assert!(!reply.ok);
    assert_eq!(outcome.failed_nodes, [NODE_ID]);
    assert!(
        matches!(&outcome.error, Some(RunFailure::Exception { message, .. }) if message == DIAGNOSTIC)
    );
    assert!(matches!(
        &run.sink.snapshot().last().expect("run-finished event").event,
        Event::RunFinished { ok: false, error: Some(RunFailure::Exception { message, .. }), .. }
            if message == DIAGNOSTIC
    ));

    run.sync_tape().await;
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("expected one recorded executor panic: {entries:?}");
    };
    assert_eq!(entry["node_id"], NODE_ID);
    assert_eq!(entry["order"], json!([0, 1]));
    assert_eq!(entry["failure"], failure);
    let mut rejection = failure;
    rejection["message"] = json!(DIAGNOSTIC);
    assert_eq!(entry["result"]["rejected"], rejection);
    rejection["node_id"] = json!(NODE_ID);
    assert_eq!(reply.value, rejection);
    assert_protected(&run, &path, &reply.value, &[PANIC_MARKER]);
}

fn assert_size_refusal(
    run: &Run,
    reply: &ExternalReply,
    id: &str,
    (side, marker): (&str, &str),
) -> Value {
    let frames = run.node_frames();
    let [finished]: [&Value; 1] = frames
        .iter()
        .filter(|event| event["type"] == "node_finished" && event["node_id"] == id)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one terminal event for the size refusal");
    for surface in [&reply.value, finished] {
        assert!(
            !surface.to_string().contains(marker),
            "oversized {side} marker appeared on a public surface"
        );
    }
    typed_rejection(reply, id, "executor_error");
    assert_eq!(finished["ok"], false);
    let failure = finished["failure"].clone();
    let NodeFailure::ExecutorError { error } =
        serde_json::from_value(failure.clone()).expect("typed terminal failure")
    else {
        panic!("expected an executor error for oversized {side}");
    };
    assert!(error.to_ascii_lowercase().contains(side), "{error}");
    assert!(
        error
            .split(|character: char| !character.is_ascii_digit())
            .any(|number| number.parse::<usize>() == Ok(BYTE_CAP)),
        "size diagnostic lacks the configured byte cap: {error}"
    );
    assert_eq!(
        reply.value,
        json!({ "kind": "executor_error", "error": error, "message": error, "node_id": id })
    );
    failure
}

#[tokio::test(start_paused = true)]
async fn earlier_call_deadline_drops_the_executor_before_the_queued_call_reuses_its_slot() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(2),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_parallel_calls: 1,
            ..RunnerConfig::default()
        },
    );
    let limit = Duration::from_secs(2);
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("wait"), Some(limit));
            fixture.entered.notified().await;
            let entered_at = Instant::now();
            client.custom(62, ("ok", 2), json!("after timeout"), None);

            assert_running_just_before_deadline(&run, &fixture, client, limit).await;
            tokio::time::advance(Duration::from_millis(2)).await;

            let reply = client.reply(61).await;
            assert_eq!(
                Instant::now() - entered_at,
                limit + Duration::from_millis(1),
                "a later timer advanced virtual time while awaiting the custom reply"
            );
            typed_rejection(&reply, "custom/ok#1", "timed_out");
            assert_eq!(reply.value["limit_secs"], limit.as_secs());
            assert!(reply.value["stderr_tail"].is_null());
            let sibling = client.reply(62).await;
            assert!(sibling.ok, "{sibling:?}");
            assert_eq!(sibling.value, json!({"echo": "after timeout"}));
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_custom_timeout(&run, limit);
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("wait")),
            ("ok".into(), json!("after timeout"))
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn earlier_remaining_run_deadline_times_out_the_active_custom_call() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(1);
    let full_budget = Duration::from_secs(15);
    let remaining = Duration::from_secs(4);
    spec["budget"]["timeout_secs"] = json!(full_budget.as_secs());
    let mut run = Run::new(
        spec,
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    let elapsed = full_budget
        .checked_sub(remaining)
        .expect("remaining run budget");
    run.inputs.started_at = Instant::now() - elapsed;
    let (outcome, mut replies) = run
        .drive(async |client| {
            client.custom(63, ("ok", 1), json!("wait"), Some(Duration::from_secs(20)));
            fixture.entered.notified().await;

            assert_running_just_before_deadline(&run, &fixture, client, remaining).await;
            tokio::time::advance(Duration::from_millis(2)).await;

            // Keep the actual reply receiver until the runner has finished tearing down.
            client.take_replies()
        })
        .await;
    assert_eq!(
        Instant::now() - run.inputs.started_at,
        full_budget + Duration::from_millis(1),
        "the run did not settle on the first tick after its configured deadline"
    );
    assert_eq!(fixture.seen(), [("ok".into(), json!("wait"))]);
    assert!(
        fixture.wait_dropped.load(Ordering::Acquire),
        "the run deadline must drop its active custom executor"
    );
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{outcome:?}"
    );
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_custom_timeout(&run, remaining);
    let reply = replies.try_recv();
    assert!(reply.is_err(), "the run deadline sent a reply: {reply:?}");
}

async fn assert_running_just_before_deadline(
    run: &Run,
    fixture: &FixtureExecutor,
    client: &mut Client,
    limit: Duration,
) {
    let just_before = limit
        .checked_sub(Duration::from_millis(1))
        .expect("deadline is at least one tick away");
    tokio::time::advance(just_before).await;
    tokio::task::yield_now().await;

    assert!(matches!(
        client.received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!fixture.wait_dropped.load(Ordering::Acquire));
    assert_eq!(fixture.seen(), [("ok".into(), json!("wait"))]);
    let frames = run.node_frames();
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["type"], "node_started");
    assert_eq!(frames[0]["node_id"], "custom/ok#1");
    assert!(run.sink.snapshot().iter().all(
        |frame| !matches!(&frame.event, Event::NodeTimedOut { node_id, .. } if node_id == "custom/ok#1")
    ));
}

fn assert_custom_timeout(run: &Run, applied: Duration) -> u64 {
    let events = run.sink.snapshot();
    let [started, timed_out, finished]: [&Event; 3] = events
        .iter()
        .filter(|frame| frame.event.node_id() == Some("custom/ok#1"))
        .map(|frame| &frame.event)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one start, one timeout and one terminal custom event");
    assert!(matches!(started, Event::NodeStarted { node_kind, .. } if node_kind == "custom/ok"));
    let Event::NodeTimedOut {
        limit_secs,
        elapsed_ms,
        ..
    } = timed_out
    else {
        panic!("expected the custom timeout before its finish: {timed_out:?}");
    };
    assert_eq!(*limit_secs, applied.as_secs());
    assert!(
        matches!(
            finished,
            Event::NodeFinished {
                node_kind,
                ok: false,
                failure: Some(NodeFailure::TimedOut { limit_secs, stderr_tail: None }),
                ..
            } if node_kind == "custom/ok" && *limit_secs == applied.as_secs()
        ),
        "{finished:?}"
    );
    *elapsed_ms
}

#[rstest]
#[case::earlier_call_at_deadline(2, 6, 1)]
#[case::earlier_run_after_deadline(6, 2, 2)]
#[tokio::test(start_paused = true)]
async fn ready_custom_results_obey_the_earlier_deadline(
    #[case] call_secs: u64,
    #[case] run_secs: u64,
    #[case] final_step_ms: u64,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("ready-timeout.ndjson");
    let call_limit = Duration::from_secs(call_secs);
    let run_limit = Duration::from_secs(run_secs);
    let final_step = Duration::from_millis(final_step_ms);
    let (run, outcome, reply) = run_ready_custom(&path, call_limit, run_limit, final_step).await;

    let applied = call_limit.min(run_limit);
    let elapsed_ms = assert_custom_timeout(&run, applied);
    assert_eq!(elapsed_ms, applied.as_secs() * 1000 - 1 + final_step_ms);
    let entry = ordered_custom_entry(&path);
    assert_eq!(
        entry["failure"],
        json!({"kind": "timed_out", "limit_secs": applied.as_secs()})
    );
    assert_eq!(
        entry["events"].as_array().expect("captured timeout").len(),
        1
    );
    assert_eq!(entry["events"][0]["type"], "node_timed_out");
    assert_eq!(entry["events"][0]["elapsed_ms"], elapsed_ms);
    if call_limit < run_limit {
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
        let reply = reply.expect("call deadline replies");
        typed_rejection(&reply, "custom/ok#1", "timed_out");
        assert_eq!(reply.value["limit_secs"], applied.as_secs());
        assert_eq!(entry["result"]["rejected"]["kind"], "timed_out");
        assert_eq!(entry["result"]["rejected"]["limit_secs"], applied.as_secs());
    } else {
        assert_wall_clock_cutoff(&outcome);
        assert!(outcome.failed_nodes.iter().any(|id| id == "custom/ok#1"));
        assert!(reply.is_none());
        assert_eq!(entry["result"], "unsettled");
    }
}

#[tokio::test(start_paused = true)]
async fn a_custom_result_ready_before_its_call_deadline_survives_late_publication() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("ready-before-timeout.ndjson");
    let (run, outcome, reply) = run_ready_custom(
        &path,
        Duration::from_secs(2),
        Duration::from_secs(6),
        Duration::ZERO,
    )
    .await;

    let reply = reply.expect("earlier result settles");
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, json!({"echo": "ready"}));
    assert!(outcome.failed_nodes.is_empty());
    assert!(run.sink.snapshot().iter().all(
        |frame| !matches!(&frame.event, Event::NodeTimedOut { node_id, .. } if node_id == "custom/ok#1")
    ));
    let entry = ordered_custom_entry(&path);
    assert_eq!(entry["result"]["resolved"], reply.value);
    assert_eq!(entry["failure"], Value::Null);
}

async fn run_ready_custom(
    path: &Path,
    call_limit: Duration,
    run_limit: Duration,
    final_step: Duration,
) -> (Run, ScriptRunOutcome, Option<ExternalReply>) {
    let fixture = Arc::new(FixtureExecutor {
        ready_after_release: Some(final_step),
        ..FixtureExecutor::default()
    });
    let mut spec = recording_plan(2, true);
    spec["budget"]["timeout_secs"] = json!(run_limit.as_secs());
    let (run, hold, _) =
        Run::record_with_held_command(spec, registry(&fixture, &["ok"]), path).await;
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("ready"), Some(call_limit));
            fixture.entered.notified().await;
            let started = Instant::now();
            client.command(62, "custom/overlap", 1);
            hold.held.notified().await;

            let just_before = call_limit
                .min(run_limit)
                .checked_sub(Duration::from_millis(1))
                .unwrap();
            tokio::time::advance(just_before).await;
            assert_custom_still_unpublished(&run, client);
            fixture.release.notify_one();
            fixture.result_ready.notified().await;
            assert_eq!(Instant::now() - started, just_before + final_step);
            assert_custom_still_unpublished(&run, client);

            tokio::time::advance(Duration::from_millis(250)).await;
            hold.release.notify_one();
            if run_limit < call_limit {
                return Err(client.take_replies());
            }
            let custom = client.reply(61).await;
            let built_in = client.reply(62).await;
            assert!(built_in.ok, "{built_in:?}");
            assert_eq!(built_in.value["stdout"], "built-in");
            client.finish();
            Ok(custom)
        })
        .await;
    let reply = match reply {
        Ok(reply) => Some(reply),
        Err(mut replies) => {
            assert!(replies.try_recv().is_err(), "run cutoff sent a reply");
            None
        },
    };
    assert_eq!(fixture.seen().first(), Some(&("ok".into(), json!("ready"))));
    run.sync_tape().await;
    (run, outcome, reply)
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

fn ordered_custom_entry(path: &Path) -> Value {
    let mut entries = tape_entries(path);
    assert_eq!(entries.len(), 2, "{entries:?}");
    let index = entries
        .iter()
        .position(|entry| entry["node_id"] == "custom/ok#1")
        .expect("custom tape entry");
    let entry = entries.swap_remove(index);
    assert!(entry["order"].is_array());
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
    entry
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

#[rstest]
#[case::live_without_middleware(false, false)]
#[case::live_with_middleware(false, true)]
#[case::cutoff_without_middleware(true, false)]
#[case::cutoff_with_middleware(true, true)]
#[tokio::test(start_paused = true)]
async fn custom_executor_error_is_protected_at_terminal_event_handoff(
    #[case] cutoff: bool,
    #[case] middleware: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("late-diagnostic.ndjson");
    let fixture = Arc::new(FixtureExecutor {
        ready_after_release: Some(Duration::ZERO),
        ..FixtureExecutor::default()
    });
    let mut spec = recording_plan(2, middleware);
    spec["budget"]["timeout_secs"] = json!(4);
    let (run, hold, redactor) =
        Run::record_with_held_command(spec, registry(&fixture, &["ok"]), &path).await;

    let (outcome, settlement) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("typed-failure"), None);
            fixture.entered.notified().await;
            client.command(62, "custom/overlap", 1);
            hold.held.notified().await;
            fixture.release.notify_one();
            // On this current-thread runtime the executor and task-side protection finish
            // in the same poll that signals readiness.
            fixture.result_ready.notified().await;
            assert_custom_still_unpublished(&run, client);
            redactor.register(DIAGNOSTIC_MARKER);

            if cutoff {
                tokio::time::advance(Duration::from_secs(4)).await;
                hold.release.notify_one();
                return Err(client.take_replies());
            }
            hold.release.notify_one();
            let reply = client.reply(61).await;
            assert!(client.reply(62).await.ok);
            client.finish();
            Ok(reply)
        })
        .await;

    assert!(outcome.failed_nodes.iter().any(|id| id == "custom/ok#1"));
    let reply = match settlement {
        Ok(reply) => {
            assert!(outcome.ok, "{outcome:?}");
            typed_rejection(&reply, "custom/ok#1", "executor_error");
            reply.value
        },
        Err(mut replies) => {
            assert_wall_clock_cutoff(&outcome);
            assert!(replies.try_recv().is_err(), "cutoff published a reply");
            Value::Null
        },
    };
    run.sync_tape().await;
    assert_late_executor_error(&run, &path, &reply, cutoff);
}

fn assert_late_executor_error(run: &Run, path: &Path, reply: &Value, withheld: bool) {
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
    let entries = tape_entries(path);
    let entry = entries
        .iter()
        .find(|entry| entry["node_id"] == "custom/ok#1")
        .expect("recorded executor failure");
    let failure: NodeFailure =
        serde_json::from_value(entry["failure"].clone()).expect("typed recorded failure");
    let NodeFailure::ExecutorError { error } = failure else {
        panic!("expected an executor error: {failure:?}");
    };
    assert!(error.contains("custom fixture failed: ***"));
    if withheld {
        assert_eq!(entry["result"], "unsettled");
    } else {
        let detail = &entry["result"]["rejected"];
        assert_eq!(detail["kind"], "executor_error");
        assert_eq!(detail["error"], error);
        assert!(
            !detail["message"]
                .as_str()
                .unwrap()
                .contains(DIAGNOSTIC_MARKER)
        );
        let mut expected_reply = detail.clone();
        expected_reply["node_id"] = json!("custom/ok#1");
        assert_eq!(*reply, expected_reply);
    }
    assert!(entry["order"].is_array());
    let frames = run.node_frames();
    let terminals: Vec<_> = frames
        .iter()
        .filter(|frame| frame["node_id"] == "custom/ok#1" && frame["type"] == "node_finished")
        .collect();
    let [terminal] = terminals.as_slice() else {
        panic!("expected one custom terminal event: {frames:?}");
    };
    assert_eq!(terminal["ok"], false);
    assert_eq!(
        terminal["failure"], entry["failure"],
        "terminal failure at sink handoff"
    );
    assert_protected(run, path, reply, &[DIAGNOSTIC_MARKER]);
}

#[tokio::test(start_paused = true)]
async fn cutoff_tape_distinguishes_completed_and_aborted_custom_calls() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("cutoff.ndjson");
    let completed = Arc::new(FixtureExecutor {
        ready_after_release: Some(Duration::ZERO),
        ..FixtureExecutor::default()
    });
    let expired = Arc::new(FixtureExecutor::default());
    let aborted = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&completed, &["ok"]);
    registry
        .register_custom("expired", expired.clone())
        .expect("register timed-out control");
    registry
        .register_custom("aborted", aborted.clone())
        .expect("register aborted control");
    let mut spec = recording_plan(4, false);
    spec["budget"]["timeout_secs"] = json!(4);
    let (run, hold, _) = Run::record_with_held_command(spec, registry, &path).await;

    let (outcome, mut replies) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("saved"), None);
            completed.entered.notified().await;
            client.custom(
                62,
                ("expired", 1),
                json!("wait"),
                Some(Duration::from_secs(2)),
            );
            expired.entered.notified().await;
            client.custom(63, ("aborted", 1), json!("wait"), None);
            aborted.entered.notified().await;
            client.command(64, "custom/overlap", 1);
            hold.held.notified().await;

            completed.release.notify_one();
            completed.result_ready.notified().await;
            tokio::time::advance(Duration::from_millis(2001)).await;
            expired.wait_stopped.notified().await;
            assert_eq!(run.inputs.started_at.elapsed(), Duration::from_millis(2001));
            assert_custom_still_unpublished(&run, client);
            assert!(!aborted.wait_dropped.load(Ordering::Acquire));

            tokio::time::advance(Duration::from_secs(2)).await;
            hold.release.notify_one();
            client.take_replies()
        })
        .await;
    assert_wall_clock_cutoff(&outcome);
    assert!(aborted.wait_dropped.load(Ordering::Acquire));
    assert!(
        replies.try_recv().is_err(),
        "cutoff sent a reply for a custom call"
    );
    assert_custom_cutoff_tape(&run, &path).await;
}

async fn assert_custom_cutoff_tape(run: &Run, path: &Path) {
    let frames = run.node_frames();
    for (id, ok) in [
        ("custom/ok#1", true),
        ("custom/expired#1", false),
        ("custom/aborted#1", false),
    ] {
        let [started, finished]: [&Value; 2] = frames
            .iter()
            .filter(|frame| frame["node_id"] == id)
            .collect::<Vec<_>>()
            .try_into()
            .expect("one lifecycle pair for each custom cutoff");
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["ok"], ok);
        if !ok {
            assert_eq!(finished["failure"]["kind"], "timed_out");
            assert_eq!(
                finished["failure"]["limit_secs"],
                if id == "custom/expired#1" { 2 } else { 4 }
            );
        }
    }
    run.sync_tape().await;
    let entries = tape_entries(path);
    assert!(
        ReplayTape::load(path, OnMiss::Fail).is_ok(),
        "custom tape IDs must be unique"
    );
    let entry = |id: &str| entries.iter().find(|entry| entry["node_id"] == id);
    let completed = entry("custom/ok#1").expect("cutoff retained its completed custom result");
    let expired = entry("custom/expired#1").expect("cutoff retained the completed custom timeout");
    let aborted = entry("custom/aborted#1").expect("cutoff retained the aborted custom call");
    assert_eq!(completed["failure"], Value::Null);
    assert_eq!(expired["failure"]["kind"], "timed_out");
    assert_eq!(aborted["failure"]["kind"], "timed_out");
    assert_eq!(
        expired["events"]
            .as_array()
            .expect("captured timeout")
            .len(),
        1
    );
    assert_eq!(expired["events"][0]["type"], "node_timed_out");
    assert_eq!(expired["events"][0]["limit_secs"], 2);
    let events = run.sink.snapshot();
    for entry in [completed, expired, aborted] {
        assert_eq!(entry["result"], "unsettled");
        let id = entry["node_id"].as_str().expect("custom node ID");
        let positions: Vec<_> = events
            .iter()
            .filter_map(|envelope| envelope.event.node_id())
            .enumerate()
            .filter_map(|(position, node_id)| (node_id == id).then_some(position))
            .collect();
        assert_eq!(entry["order"], json!(positions));
    }
}

#[tokio::test]
async fn strict_replay_refuses_a_changed_custom_payload_under_the_same_node_id() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("payload.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let record = Run::record(plan(1), registry(&fixture, &["ok"]), Arc::default(), &path).await;
    let (outcome, ()) = record
        .drive(async |client| {
            client.custom(71, ("ok", 1), json!({"label": "original"}), None);
            assert_eq!(
                client.reply(71).await.value,
                json!({"echo": {"label": "original"}})
            );
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    record
        .inputs
        .tape
        .recorder
        .as_ref()
        .expect("recorder")
        .finish()
        .await
        .expect("sync tape");

    let offline = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(1),
        registry(&offline, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    replay.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let (events, incoming) = mpsc::unbounded_channel();
    let (replies, received) = mpsc::unbounded_channel();
    let client = Client {
        events,
        replies,
        received,
    };
    client.custom(71, ("ok", 1), json!({"label": "different"}), None);

    let outcome = tokio::time::timeout(
        BOUND,
        replay
            .runner
            .run_with(replay.inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("strict replay misses without dispatch");

    assert!(
        matches!(outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "custom/ok#1"),
        "{outcome:?}"
    );
    assert!(offline.seen().is_empty());
}

#[tokio::test]
async fn strict_custom_replay_respects_the_current_serialized_result_cap() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("replay-size.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let spec = recording_plan(1, false);
    let config = RunnerConfig {
        max_node_output_bytes: BYTE_CAP,
        ..RunnerConfig::default()
    };
    let recorded = Run::record_with_config(
        spec.clone(),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &path,
        config.clone(),
    )
    .await;
    let payload = json!({"unicode_result_suffix": ""});
    let expected = unicode_result("");
    assert_eq!(expected.to_string().len(), BYTE_CAP);
    assert!(payload.to_string().len() < BYTE_CAP - 1);

    let (outcome, reply) = recorded
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, expected);
    assert_eq!(fixture.seen(), [("ok".into(), payload.clone())]);
    recorded.sync_tape().await;
    let entries = tape_entries(&path);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], expected);
    assert_eq!(entries[0]["order"], json!([0, 1]));

    let offline = Arc::new(FixtureExecutor::default());
    let mut same_cap = Run::new(
        spec.clone(),
        registry(&offline, &["ok"]),
        Arc::default(),
        config,
    );
    same_cap.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let (outcome, reply) = same_cap
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, expected);
    assert_eq!(same_cap.node_frames(), recorded.node_frames());
    assert!(offline.seen().is_empty());

    assert_lower_cap_refusal(spec, &path, &payload, &offline).await;
}

async fn assert_lower_cap_refusal(
    spec: Value,
    path: &Path,
    payload: &Value,
    offline: &Arc<FixtureExecutor>,
) {
    let mut lower_cap = Run::new(
        spec,
        registry(offline, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP - 1,
            ..RunnerConfig::default()
        },
    );
    lower_cap.inputs.tape.replay = Some(ReplayTape::load(path, OnMiss::Fail).expect("strict tape"));
    let (outcome, mut replies) = lower_cap
        .drive(async |client| {
            client.custom(81, ("ok", 1), payload.clone(), None);
            client.finish();
            client.take_replies()
        })
        .await;
    let frames = lower_cap.node_frames();
    if outcome.ok {
        let reply = replies.try_recv().expect("a typed refusal must settle");
        typed_rejection(&reply, "custom/ok#1", "executor_error");
        let [started, finished] = frames.as_slice() else {
            panic!("expected one rejected custom lifecycle: {frames:?}");
        };
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["ok"], false);
        assert_eq!(finished["failure"]["kind"], "executor_error");
        assert!(!reply.value.to_string().contains(OVERSIZED_MARKER));
        assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    } else {
        assert!(
            matches!(outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "custom/ok#1"),
            "{outcome:?}"
        );
        assert!(
            frames.is_empty(),
            "a replay miss must precede custom publication"
        );
    }
    assert!(replies.try_recv().is_err());
    assert!(
        !serde_json::to_string(&frames)
            .unwrap()
            .contains(OVERSIZED_MARKER)
    );
    assert!(offline.seen().is_empty());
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

const DEMO_FIELD: &str = "sample-document-label";

#[rstest]
#[case::live_without_middleware(false, false, false)]
#[case::live_with_middleware(true, false, false)]
#[case::live_refusal(true, false, true)]
#[case::resume_without_middleware(false, true, false)]
#[case::resume_with_middleware(true, true, false)]
#[case::resume_refusal(true, true, true)]
#[tokio::test]
async fn custom_terminal_publication_uses_current_protection(
    #[case] middleware: bool,
    #[case] resume: bool,
    #[case] refusal: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("terminal.ndjson");
    let spec = recording_plan(1, middleware);
    let (payload, marker) = if refusal {
        (
            json!({"opaque_fixture": true, (DEMO_FIELD): "sample text"}),
            DEMO_FIELD,
        )
    } else {
        (json!({"emit": true}), RESULT_SECRET)
    };
    let redactor = Arc::new(Redactor::default());
    let hold = Arc::new(HoldCustomFinish::default());
    let fixture = Arc::new(FixtureExecutor::default());
    let mut run = Run::record_with_sink(
        spec.clone(),
        registry(&fixture, &["ok"]),
        redactor.clone(),
        &path,
        RecordedSink {
            observer: Arc::new(hold.sink.clone()),
            sink: hold.clone(),
            config: RunnerConfig::default(),
        },
    )
    .await;
    if resume {
        let original = temp.path().join("original.ndjson");
        run.inputs.tape.replay =
            Some(record_terminal_resume_source(spec, &original, &payload).await);
    }
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(81, ("ok", 1), payload.clone(), None);
            hold.held.notified().await;
            assert!(matches!(
                client.received.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            redactor.register(marker);
            hold.release.notify_one();
            let reply = client.reply(81).await;
            client.finish();
            reply
        })
        .await;

    assert!(outcome.ok);
    assert_eq!(fixture.seen().len(), usize::from(!resume));
    run.sync_tape().await;
    assert_protected(&run, &path, &reply.value, &[marker]);
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("expected one terminal tape entry");
    };
    assert_eq!(entry["node_id"], "custom/ok#1");
    assert_eq!(entry["order"], json!([0, 1]));
    assert!(ReplayTape::load(&path, OnMiss::Fail).is_ok());
    if refusal {
        assert_eq!(entry["terminal_succeeded"], true);
        typed_rejection(&reply, "custom/ok#1", "privacy_blocked");
        let failure = serde_json::from_value::<NodeFailure>(entry["failure"].clone())
            .expect("typed recorded failure");
        assert!(matches!(failure, NodeFailure::PrivacyBlocked));
        let mut detail = reply.value.clone();
        detail
            .as_object_mut()
            .expect("typed rejection")
            .remove("node_id");
        assert_eq!(entry["result"]["rejected"], detail);
        assert_late_refusal_replays(&run, &path, &payload, &reply).await;
    } else {
        assert!(outcome.failed_nodes.is_empty());
        assert_successful_terminal_publication(&run, entry, &reply);
        let expected = json!({
            "type": "call",
            "node_id": "custom/ok#1",
            "request_hash": entry["request_hash"],
            "failure": null,
            "result": {"resolved": reply.value},
            "usage": {"total_tokens": 0, "input_tokens": 0, "output_tokens": 0},
            "events": [],
            "order": [0, 1]
        });
        assert_eq!(*entry, expected, "ordinary v1 call wire shape");
    }
}

async fn assert_late_refusal_replays(
    live: &Run,
    path: &Path,
    payload: &Value,
    live_reply: &ExternalReply,
) {
    let frames = live.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one lifecycle pair: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "custom/ok#1");
    assert_eq!(finished["ok"], true);
    assert!(finished["failure"].is_null());

    let block_path = path.with_file_name("call-block.ndjson");
    write_call_block_tape(path, &block_path);
    for replay_path in [path, block_path.as_path()] {
        let offline = Arc::new(FixtureExecutor::default());
        let mut replay = Run::new(
            live.inputs.plan_value.clone(),
            registry(&offline, &["ok"]),
            Arc::default(),
            RunnerConfig::default(),
        );
        replay.inputs.tape.replay =
            Some(ReplayTape::load(replay_path, OnMiss::Fail).expect("strict replay tape"));
        let (outcome, rejection) = replay
            .drive(async |client| custom_reply(client, payload).await)
            .await;
        assert!(outcome.ok, "{outcome:?}");
        assert!(offline.seen().is_empty());
        typed_rejection(&rejection, "custom/ok#1", "privacy_blocked");
        assert_eq!(rejection.value, live_reply.value);
        assert_eq!(
            replay.node_frames(),
            frames,
            "replay of {}",
            replay_path.display()
        );
    }
}

fn write_call_block_tape(path: &Path, block_path: &Path) {
    let recording = std::fs::read_to_string(path).expect("read ordered tape");
    let mut lines = String::new();
    for line in recording.lines() {
        let mut entry: Value = serde_json::from_str(line).expect("tape line");
        if entry["type"] == "call" {
            entry.as_object_mut().expect("call object").remove("order");
        }
        // Positions stay contiguous only while no shutdown event needs one.
        assert!(
            !(entry["type"] == "run_event" && entry["phase"] == "drain"),
            "a stripped call-block tape holds no shutdown event: {entry}"
        );
        lines.push_str(&entry.to_string());
        lines.push('\n');
    }
    std::fs::write(block_path, lines).expect("write call-block layout");
}

async fn record_terminal_resume_source(spec: Value, path: &Path, payload: &Value) -> ReplayTape {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::record(spec, registry(&fixture, &["ok"]), Arc::default(), path).await;
    let (outcome, reply) = run
        .drive(async |client| custom_reply(client, payload).await)
        .await;
    assert!(outcome.ok && reply.ok);
    assert_eq!(fixture.seen().len(), 1);
    run.sync_tape().await;
    ReplayTape::load(path, OnMiss::GoLive).expect("resumable tape")
}

fn assert_successful_terminal_publication(run: &Run, entry: &Value, reply: &ExternalReply) {
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one lifecycle pair for the custom node");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(started["node_id"], "custom/ok#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "custom/ok#1");
    assert_eq!(finished["ok"], true);
    assert!(finished["failure"].is_null());
    assert_eq!(entry["failure"], finished["failure"]);
    assert!(reply.ok);
    assert_eq!(
        reply.value,
        json!({"email": RESULT_EMAIL, "text": "***", "visible": 17})
    );
    assert_eq!(entry["result"]["resolved"], reply.value);
}

const RESUME_EMAIL: &str = "resume-fixture@example.invalid";

fn email_resume_fixture(redact: bool) -> (Value, Value) {
    let mut spec = recording_plan(1, true);
    let admitted_email = if redact {
        spec["middleware"]["pii"]["recognizers"] = json!([
            { "kind": "email", "id": "contact", "action": "redact" }
        ]);
        "[REDACTED:EMAIL]"
    } else {
        RESUME_EMAIL
    };
    (spec, json!({ "contact": admitted_email }))
}

#[rstest]
#[case::unchanged_redaction(true, true)]
#[case::starts_redacting(false, true)]
#[case::stops_redacting(true, false)]
#[tokio::test]
async fn custom_resume_reuses_a_reply_only_for_equivalent_admitted_input(
    #[case] recorded_redaction: bool,
    #[case] current_redaction: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let original = temp.path().join("original.ndjson");
    let resumed = temp.path().join("resumed.ndjson");
    let raw = json!({ "contact": RESUME_EMAIL });
    let (recorded_spec, previously_admitted) = email_resume_fixture(recorded_redaction);
    let recorded_executor = Arc::new(FixtureExecutor {
        custom_tag: Some("recorded"),
        ..FixtureExecutor::default()
    });
    let record = Run::record(
        recorded_spec,
        registry(&recorded_executor, &["ok"]),
        Arc::default(),
        &original,
    )
    .await;
    let (outcome, saved) = record
        .drive(async |client| custom_reply(client, &raw).await)
        .await;
    assert!(outcome.ok && saved.ok, "{outcome:?}, {saved:?}");
    assert_eq!(
        recorded_executor.seen(),
        [("ok".into(), previously_admitted.clone())]
    );
    assert_eq!(
        saved.value,
        json!({ "executor": "recorded", "echo": previously_admitted })
    );
    record.sync_tape().await;
    let entries = tape_entries(&original);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], saved.value);
    if recorded_redaction {
        assert_protected(&record, &original, &saved.value, &[RESUME_EMAIL]);
    }

    let (current_spec, admitted_now) = email_resume_fixture(current_redaction);
    let current_executor = Arc::new(FixtureExecutor {
        custom_tag: Some("live"),
        ..FixtureExecutor::default()
    });
    let mut resume = Run::record(
        current_spec,
        registry(&current_executor, &["ok"]),
        Arc::default(),
        &resumed,
    )
    .await;
    resume.inputs.tape.replay =
        Some(ReplayTape::load(&original, OnMiss::GoLive).expect("resumable tape"));
    let (outcome, reply) = resume
        .drive(async |client| custom_reply(client, &raw).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    if previously_admitted == admitted_now {
        assert_eq!(reply.value, saved.value);
        assert!(current_executor.seen().is_empty());
    } else {
        assert_eq!(
            reply.value,
            json!({ "executor": "live", "echo": admitted_now })
        );
        assert_eq!(current_executor.seen(), [("ok".into(), admitted_now)]);
    }
    resume.sync_tape().await;
    let entries = tape_entries(&resumed);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], reply.value);
    if current_redaction {
        assert_protected(&resume, &resumed, &reply.value, &[RESUME_EMAIL]);
    }
}

/// A strict custom call recorded before admitted-input evidence existed.
fn write_protected_custom_tape(path: &Path, format_version: u32, protected_reply: &Value) {
    let mut header = json!({
        "type": "header", "format_version": format_version,
        "script": { "path": "fixture.js", "blake3": "0".repeat(64) },
        "run_id": RUN_ID, "clock_ms": 0.0, "env": {},
    });
    let mut usage = json!({ "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 });
    if format_version == 1 {
        usage = json!({ "tokens": 0, "input_tokens": 0, "output_tokens": 0 });
    } else {
        header["host"] = json!("cli");
    }
    // The predecessor fingerprint binds the raw custom call but has no admitted-input evidence.
    let call = json!({
        "type": "call", "node_id": "custom/ok#1",
        "request_hash": "53edfb3f048fd585f12ca65650668150b9f26cd5edc0e2217b13746c11c6d1c9",
        "failure": null, "result": { "resolved": protected_reply },
        "usage": usage, "events": [],
    });
    std::fs::write(path, format!("{header}\n{call}\n")).expect("protected custom tape");
}

#[test]
fn strict_custom_replay_refuses_a_format_1_tape() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("format-1.ndjson");
    write_protected_custom_tape(&path, 1, &json!({ "echo": "***" }));

    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("format 1 is refused");

    assert!(
        matches!(&err, orno_core::error::TapeError::Header { reason, .. }
            if reason.contains("it is version 1")),
        "{err}"
    );
}

#[tokio::test]
async fn strict_custom_replay_reads_protected_results_without_the_recording_redactor() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("protected.ndjson");
    let protected_reply = json!({ "echo": "***" });
    write_protected_custom_tape(&path, TAPE_FORMAT_VERSION, &protected_reply);

    let offline = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(1),
        registry(&offline, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP,
            ..RunnerConfig::default()
        },
    );
    replay.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let payload = json!(INPUT_SECRET);
    let (outcome, answer) = replay
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && answer.ok, "{outcome:?}, {answer:?}");
    assert_eq!(answer.value, protected_reply);
    assert!(offline.seen().is_empty());
    assert_protected(&replay, &path, &answer.value, &[INPUT_SECRET]);
}

#[rstest]
#[case::input(json!({"item": BLOCKED_INPUT}), BLOCKED_INPUT, false)]
#[case::result(json!("produce blocked result"), BLOCKED_OUTPUT, true)]
#[tokio::test]
async fn custom_resume_applies_current_content_policy_before_publication(
    #[case] payload: Value,
    #[case] blocked_marker: &str,
    #[case] live_may_dispatch: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let original = temp.path().join("open-policy.ndjson");
    let resumed = temp.path().join("blocked-policy.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let spec = recording_plan(1, true);
    let record = Run::record(
        spec.clone(),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &original,
    )
    .await;
    let (outcome, original_reply) = record
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(
        outcome.ok && original_reply.ok,
        "{outcome:?}, {original_reply:?}"
    );
    assert_eq!(original_reply.value, fixture.custom_output(payload.clone()));
    assert_eq!(fixture.seen(), [("ok".into(), payload.clone())]);
    record.sync_tape().await;
    let entries = tape_entries(&original);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], original_reply.value);

    let unchanged = Arc::new(FixtureExecutor::default());
    for mode in [OnMiss::GoLive, OnMiss::Fail] {
        let mut control = Run::new(
            spec.clone(),
            registry(&unchanged, &["ok"]),
            Arc::default(),
            RunnerConfig::default(),
        );
        control.inputs.tape.replay =
            Some(ReplayTape::load(&original, mode).expect("unchanged tape"));
        let (outcome, reply) = control
            .drive(async |client| custom_reply(client, &payload).await)
            .await;
        assert!(outcome.ok && reply.ok, "{mode:?}: {outcome:?}, {reply:?}");
        assert_eq!(reply.value, original_reply.value);
        assert_eq!(control.node_frames(), record.node_frames());
        assert!(unchanged.seen().is_empty(), "{mode:?} ran the live fixture");
    }

    assert_current_content_refusal(
        spec,
        (&original, &resumed),
        &payload,
        blocked_marker,
        live_may_dispatch,
    )
    .await;
}

async fn assert_current_content_refusal(
    mut spec: Value,
    (original, resumed): (&Path, &Path),
    payload: &Value,
    blocked_marker: &str,
    live_may_dispatch: bool,
) {
    spec["middleware"]["pii"]["recognizers"][0]["pattern"] = json!(format!("^{blocked_marker}$"));
    let fixture = Arc::new(FixtureExecutor::default());
    let mut run = Run::record(spec, registry(&fixture, &["ok"]), Arc::default(), resumed).await;
    run.inputs.tape.replay =
        Some(ReplayTape::load(original, OnMiss::GoLive).expect("resumable tape"));
    let (outcome, reply) = run
        .drive(async |client| custom_reply(client, payload).await)
        .await;
    assert!(outcome.ok, "{outcome:?}");
    typed_rejection(&reply, "custom/ok#1", "privacy_blocked");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    let seen = fixture.seen();
    if live_may_dispatch && !seen.is_empty() {
        assert_eq!(seen, [("ok".into(), payload.clone())]);
    } else {
        assert!(
            seen.is_empty(),
            "blocked input reached the executor: {seen:?}"
        );
    }
    run.sync_tape().await;
    let entries = tape_entries(resumed);
    let [entry] = entries.as_slice() else {
        panic!("expected one recorded resume refusal: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, entry, &reply.value, "custom/ok#1");
    assert_protected(&run, resumed, &reply.value, &[blocked_marker]);
}

#[tokio::test]
async fn runner_exposes_only_declared_javascript_bindings_with_a_registered_custom_executor() {
    let temp = tempfile::tempdir().expect("pipeline directory");
    let path = temp.path().join("pipeline.js");
    let vm = load_binding_fixture(&path);
    let spec = vm.plan(BTreeMap::new()).expect("evaluate pipeline plan");
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        spec,
        registry(&fixture, &["rustOnly"]),
        Arc::default(),
        RunnerConfig::default(),
    );

    let outcome = tokio::time::timeout(BOUND, run.runner.run(&vm, run.inputs.clone()))
        .await
        .expect("VM run finishes");

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.output,
        Some(json!({
            "builtIn": "built-in",
            "bindings": ["undefined", "undefined", "undefined"],
            "unknown": [true, true, true, true],
        }))
    );
    assert_eq!(fixture.seen(), [("fixture".into(), json!(["from VM"]))]);
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one command lifecycle: {frames:?}");
    };
    assert_eq!(started["node_id"], "custom/overlap#1");
    assert_eq!(started["node_kind"], "cmd");
    assert_eq!(finished["node_id"], "custom/overlap#1");
    assert_eq!(finished["ok"], true);
}

fn load_binding_fixture(path: &Path) -> ScriptVm {
    let spec = plan(1);
    let body = r#"
        export async function run(ctx) {
            const builtIn = await ctx.cmd["custom/overlap"](["from VM"]);
            const missing = async (kind, invoke) => {
                try {
                    await invoke();
                    return false;
                } catch (error) {
                    return error instanceof TypeError && error.message.includes("unknown " + kind);
                }
            };
            return {
                builtIn: builtIn.stdout,
                bindings: [
                    typeof ctx.custom, typeof ctx.rustOnly, typeof ctx["custom/rustOnly"],
                ],
                unknown: [
                    await missing("agent", () => ctx.agent.rustOnly("fixture")),
                    await missing("agent", () => ctx.agent["custom/rustOnly"]("fixture")),
                    await missing("cmd", () => ctx.cmd.rustOnly([])),
                    await missing("cmd", () => ctx.cmd["custom/rustOnly"]([])),
                ],
            };
        }
    "#;
    std::fs::write(
        path,
        format!("export function plan() {{ return {spec}; }}\n{body}"),
    )
    .expect("write pipeline");
    ScriptVm::load(path, &ScriptLimits::default()).expect("load pipeline")
}

#[tokio::test]
async fn custom_serialization_caps_count_utf8_bytes_and_accept_values_at_the_limit() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("size-refusals.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::record_with_config(
        plan(4),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &path,
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP,
            ..RunnerConfig::default()
        },
    )
    .await;
    let input_at_cap = json!({"item": format!("{}x", "é".repeat(26))});
    let input_over_cap = json!({"item": "ö".repeat(27)});
    let output_at_cap = unicode_result("");
    let output_over_cap = unicode_result("x");
    for value in [&input_at_cap, &output_at_cap] {
        assert_eq!(value.to_string().len(), BYTE_CAP);
    }
    for value in [&input_over_cap, &output_over_cap] {
        let serialized = value.to_string();
        assert_eq!(serialized.len(), BYTE_CAP + 1);
        assert!(serialized.chars().count() < BYTE_CAP);
    }
    let (outcome, replies) = run
        .drive(async |client| {
            client.custom(91, ("ok", 1), input_over_cap, None);
            let over_cap_input = client.reply(91).await;

            client.custom(92, ("ok", 2), input_at_cap.clone(), None);
            let input = client.reply(92).await;
            assert!(input.ok);
            assert_eq!(input.value, json!({"accepted": true}));

            client.custom(93, ("ok", 3), json!({"unicode_result_suffix": "x"}), None);
            let over_cap_result = client.reply(93).await;

            client.custom(94, ("ok", 4), json!({"unicode_result_suffix": ""}), None);
            let output = client.reply(94).await;
            assert!(output.ok);
            assert_eq!(output.value, output_at_cap);
            client.finish();
            [over_cap_input, input, over_cap_result, output]
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), input_at_cap),
            ("ok".into(), json!({"unicode_result_suffix": "x"})),
            ("ok".into(), json!({"unicode_result_suffix": ""})),
        ]
    );
    assert_eq!(outcome.failed_nodes, ["custom/ok#1", "custom/ok#3"]);
    assert_recorded_size_boundaries(&run, &path, replies).await;
}

async fn assert_recorded_size_boundaries(run: &Run, path: &Path, replies: [ExternalReply; 4]) {
    run.sync_tape().await;
    let entries = tape_entries(path);
    assert_eq!(entries.len(), 4);
    let markers = [OVERSIZED_INPUT_MARKER, OVERSIZED_RESULT_MARKER];
    for (entry, (reply, id, refusal)) in entries.iter().zip([
        (&replies[0], "custom/ok#1", Some(("input", markers[0]))),
        (&replies[1], "custom/ok#2", None),
        (&replies[2], "custom/ok#3", Some(("result", markers[1]))),
        (&replies[3], "custom/ok#4", None),
    ]) {
        assert_eq!(entry["node_id"], id);
        if let Some(side) = refusal {
            let failure = assert_size_refusal(run, reply, id, side);
            let mut detail = reply.value.clone();
            detail
                .as_object_mut()
                .expect("typed rejection")
                .remove("node_id");
            assert_eq!(entry["failure"], failure);
            assert_eq!(entry["result"], json!({"rejected": detail}));
        } else {
            assert_eq!(entry["failure"], Value::Null);
            assert_eq!(entry["result"], json!({"resolved": reply.value}));
        }
    }
    assert_protected(
        run,
        path,
        &json!(replies.map(|reply| reply.value)),
        &markers,
    );
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
}
