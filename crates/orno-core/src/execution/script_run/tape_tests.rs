//! Recording, replay and resume of script runs, against a counting fake
//! transport so "no new LLM call" is an assertion, not a hope.

mod admission;
mod custom_dequeue;
mod cutoffs;
mod deadlines;
mod entry_digests;
mod external_tapes;
mod loading;
mod overlap;
mod positions;
mod privacy;
mod race;
mod recorder_io;
mod refusals;
mod replay;
mod request_keys;
mod resume;
mod settlement;
mod strict_fifo;
mod timeline;
mod usage;

use super::driver::Driver;
use super::observer::DeadlineSource;
use super::tests::fixture_id;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use super::tests::{
    AgentHostFixture, CONTACT_CANARY, FAILURE_CANARY, FIELD_CANARY, FakeTransport, Finished,
    Script, TapeSetup, budget, email_pii, run_script, run_script_with, script, spec_json,
    text_reply, without_kept_worktrees,
};
use super::worktree_tests::Fixture as WorktreeFixture;
use super::*;
use crate::error::{LlmError, NodeError, TapeError};
use crate::events::InMemorySink;
use crate::execution::TapeIoHooks;
use crate::node::{
    NodeExecutor, NodeRequest, NodeResponse, ShellExecutor, ShellNodeRequest, ShellOutput,
    WorktreeExecutor,
};
use crate::pipeline::Root;
use crate::script::{
    ExternalReply, ExternalSettlement, HostKind, ScriptEvent, ScriptRun, ScriptVm,
};
use crate::test_support::sink::HoldingSink;

/// Three agent calls, each fed the previous answer.
const LOOP: &str = "let t = \"draft\";\n\
    for (let i = 0; i < 3; i++) { t = (await ctx.agent.lens(`fix: ${t}`)).text; }\n\
    return t;";

fn tmp() -> tempfile::TempDir {
    tempfile::tempdir().expect("tempdir")
}

async fn record(s: &Script, transport: Arc<FakeTransport>, path: &Path) -> Finished {
    let setup = TapeSetup {
        record_to: Some(path.to_path_buf()),
        ..TapeSetup::default()
    };
    run_script_with(s, transport, 1, setup).await
}

async fn replay(
    s: &Script,
    transport: Arc<FakeTransport>,
    path: &Path,
    on_miss: OnMiss,
) -> Finished {
    let setup = TapeSetup {
        replay: Some(ReplayTape::load(path, on_miss).expect("recording loads")),
        ..TapeSetup::default()
    };
    run_script_with(s, transport, 1, setup).await
}

fn lines(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .expect("read recording")
        .lines()
        .map(str::to_string)
        .collect()
}

fn entries(path: &Path) -> Vec<Value> {
    lines(path)
        .iter()
        .map(|line| serde_json::from_str(line).expect("recorded JSON"))
        .collect()
}

fn same_stream(a: &Finished, b: &Finished) {
    assert_eq!(a.events, b.events);
    assert_eq!(a.outcome.output, b.outcome.output);
    assert_eq!(a.outcome.failed_nodes, b.outcome.failed_nodes);
}

/// A stripped tape replays as call blocks only while it holds no positioned shutdown event.
fn assert_no_drain_line(lines: &[Value]) {
    assert!(
        !lines
            .iter()
            .any(|line| line["type"] == "run_event" && line["phase"] == "drain"),
        "stripped fixture holds a shutdown event"
    );
}

fn write_tape_entries(lines: &[Value], path: &Path) {
    use std::fmt::Write as _;

    let mut contents = String::new();
    for line in lines {
        writeln!(contents, "{line}").expect("encode tape line");
    }
    std::fs::write(path, contents).expect("write tape fixture");
}

const OVERLAP_RUN_ID: &str = "run_test";
const OVERLAP_CLOCK_MS: f64 = 1_700_000_000_000.0;

const ADMISSION_RUN: &str = "run_admission";
const PRIVATE_FIRST: &str = "privateFirst";
const PRIVATE_SECOND: &str = "privateSecond";

#[derive(Clone, Copy)]
struct AdmissionRequest {
    id: u32,
    name: &'static str,
    seq: u32,
    kind: HostKind,
    publication: &'static str,
}

impl AdmissionRequest {
    const fn agent(id: u32, name: &'static str, seq: u32, publication: &'static str) -> Self {
        Self {
            id,
            name,
            seq,
            kind: HostKind::Agent,
            publication,
        }
    }

    const fn command(id: u32, seq: u32, publication: &'static str) -> Self {
        Self {
            id,
            name: "echo",
            seq,
            kind: HostKind::Cmd,
            publication,
        }
    }

    fn request(self) -> crate::script::CallRequest {
        let payload = if self.kind == HostKind::Agent {
            json!({"prompt": "privacy fixture"})
        } else {
            json!({})
        };
        crate::script::CallRequest {
            kind: self.kind,
            name: self.name.into(),
            seq: self.seq,
            payload,
            metadata: CallMetadata::default(),
        }
    }

    fn assert_reply(self, reply: &ExternalReply, rejected: bool) {
        assert_eq!(reply.id, fixture_id(self.id));
        if rejected || self.kind == HostKind::Agent {
            let kind = if rejected {
                "duplicate_node_id"
            } else {
                "privacy_blocked"
            };
            assert!(!reply.ok, "{reply:?}");
            assert_eq!(reply.value["kind"], kind, "{reply:?}");
            assert_eq!(reply.value["node_id"], self.publication);
            assert!(
                reply.value["message"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty())
            );
        } else {
            assert!(reply.ok, "{reply:?}");
            assert_eq!(
                reply.value,
                json!({"stdout":"fixture\n", "stderr":"", "exit_code":0, "signal":null,
                       "timed_out":false, "ok":true})
            );
        }
        let visible = reply.value.to_string();
        assert!(!visible.contains(PRIVATE_FIRST) && !visible.contains(PRIVATE_SECOND));
    }
}

async fn finish_admission_call(driver: &mut Driver<'_>) {
    assert!(driver.start_ready().await.is_none());
    let complete = tokio::time::timeout(
        Duration::from_secs(8),
        driver.running.tasks.join_next_with_id(),
    )
    .await
    .expect("admitted call completes")
    .expect("admitted task");
    assert!(driver.complete(complete).await.is_none());
}

fn admission_events(sink: &InMemorySink) -> Vec<Value> {
    sink.snapshot()
        .into_iter()
        .map(|envelope| serde_json::to_value(envelope.event).expect("lifecycle event JSON"))
        .collect()
}

#[derive(Default)]
struct ShellHold {
    entered: Notify,
    release: Notify,
}

#[derive(Default)]
struct AdmissionExecutor {
    shell_calls: AtomicUsize,
    shell_hold: Option<ShellHold>,
}

#[async_trait::async_trait]
impl NodeExecutor for AdmissionExecutor {
    async fn execute(
        &self,
        _: &str,
        _: &str,
        request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        panic!("unexpected untyped or private dispatch: {request:?}");
    }

    async fn run_shell(
        &self,
        _: &str,
        _: &str,
        _: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        self.shell_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(hold) = &self.shell_hold {
            hold.entered.notify_one();
            hold.release.notified().await;
        }
        Ok(ShellOutput {
            stdout: "fixture\n".into(),
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn admission_runner(
    sink: Arc<dyn EventSink>,
    tape: ScriptTape,
    executor: &Arc<AdmissionExecutor>,
    redactor: Arc<Redactor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let mut plan = spec_json(&budget(2, 20));
    plan["budget"]["max_cmd_calls"] = json!(2);
    let agent = plan["agents"]["lens"].clone();
    plan["agents"] = json!({(PRIVATE_FIRST): agent, (PRIVATE_SECOND): agent});
    let inputs = ScriptRunInputs {
        run_id: ADMISSION_RUN.into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).expect("admission plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape,
        started_at: Instant::now(),
    };
    let mut registry = NodeRegistry::new();
    registry.register("agent", executor.clone());
    registry.register("shell", executor.clone());
    let config = RunnerConfig {
        max_parallel_calls: 1,
        ..RunnerConfig::default()
    };
    (
        ScriptRunner::new(sink, Arc::new(registry), redactor, config),
        inputs,
    )
}

fn synthetic_header() -> Value {
    json!({
        "type": "header",
        "format_version": TAPE_FORMAT_VERSION,
        "host": "cli",
        "script": { "path": "external.js", "blake3": "0".repeat(64) },
        "run_id": ADMISSION_RUN,
        "clock_ms": 0.0,
        "env": {}
    })
}

struct SyntheticCallSpec<'a> {
    node_id: &'a str,
    request_hash: &'a str,
    result: Value,
    failure: Option<Value>,
    usage: CallUsage,
    events: Vec<Event>,
    order: Option<Vec<u64>>,
}

fn synthetic_call_line(spec: SyntheticCallSpec<'_>) -> Value {
    let mut line = json!({
        "type": "call",
        "node_id": spec.node_id,
        "request_hash": spec.request_hash,
        "failure": spec.failure,
        "result": spec.result,
        "usage": spec.usage,
        "events": spec.events,
    });
    if let Some(order) = spec.order {
        line["order"] = json!(order);
    }
    line
}

fn synthetic_simple_call(
    node_id: &str,
    request_hash: &str,
    result: Value,
    failure: Option<Value>,
    order: Option<Vec<u64>>,
) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id,
        request_hash,
        result,
        failure,
        usage: CallUsage::default(),
        events: Vec::new(),
        order,
    })
}

fn external_cmd_call(
    id: u32,
    seq: u32,
    arg: &str,
    reply_to: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    let request = crate::script::CallRequest {
        kind: HostKind::Cmd,
        name: "echo".into(),
        seq,
        payload: json!({ "args": [arg] }),
        metadata: CallMetadata::default(),
    };
    HostCall::external(fixture_id(id), request, reply_to).expect("external cmd call")
}

fn external_agent_call(
    id: u32,
    name: &str,
    seq: u32,
    prompt: &str,
    reply_to: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    let request = crate::script::CallRequest {
        kind: HostKind::Agent,
        name: name.into(),
        seq,
        payload: json!({ "prompt": prompt }),
        metadata: CallMetadata::default(),
    };
    HostCall::external(fixture_id(id), request, reply_to).expect("external agent call")
}

fn hashes_for_call(
    runner: &ScriptRunner,
    inputs: &ScriptRunInputs,
    call: &HostCall,
) -> (String, String) {
    let driver = Driver::new(runner, inputs);
    let policy = driver.env.guard.policy(call);
    let input = driver.env.prepare_agent_input(call, &policy);
    let ordinary = driver.env.identity.request_hash(call, input.as_ref());
    let refusal = driver.env.identity.identity_refusal_hash(call);
    (ordinary, refusal)
}

fn settled_echo() -> Value {
    json!({"resolved": {"stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}})
}

/// A recorded call that was still running when `run()` returned.
fn cut_off_call(node_id: &str, hash: &str, order: Option<Vec<u64>>) -> Value {
    synthetic_simple_call(
        node_id,
        hash,
        json!("unsettled"),
        Some(json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"})),
        order,
    )
}

fn after_script_marker(queued_id: &str, queued_hash: &str) -> Value {
    json!({
        "type": "interrupted",
        "stage": "after_script",
        "run_started": true,
        "queued": [QueuedCall::new(queued_id, queued_hash.to_owned())],
    })
}

/// The collaborators of one admission replay, kept so a test can inspect them afterwards.
#[derive(Default)]
struct AdmissionReplay {
    sink: Arc<InMemorySink>,
    executor: Arc<AdmissionExecutor>,
    redactor: Arc<Redactor>,
}

impl AdmissionReplay {
    /// A runner that replays `tape` under the admission plan with `limits` changed.
    fn runner(&self, tape: &Path, limits: &[(&str, u64)]) -> (ScriptRunner, ScriptRunInputs) {
        let (runner, mut inputs) = admission_runner(
            self.sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(tape, OnMiss::Fail).expect("tape loads")),
            },
            &self.executor,
            self.redactor.clone(),
        );
        for (limit, value) in limits {
            inputs.plan_value["budget"][*limit] = json!(value);
        }
        inputs.spec = Arc::new(
            PipelineSpec::from_plan_value(inputs.plan_value.clone(), &[]).expect("valid plan"),
        );
        (runner, inputs)
    }
}

fn write_timeline(dir: &Path, lines: Vec<Value>) -> PathBuf {
    let path = dir.join("timeline.ndjson");
    let mut entries = vec![synthetic_header()];
    entries.extend(lines);
    write_tape_entries(&entries, &path);
    path
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeadlineWinner {
    Driver,
    Watchdog,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeadlineRun {
    AwaitProbe,
    AwaitSeparate,
    Spin,
    CallInTransit,
    ReplyInTransit,
    ReplyThenWait,
    Exact,
    Omitted,
    Mismatch,
    Insufficient,
}

impl DeadlineRun {
    fn blocks_recorded_reply(self) -> bool {
        matches!(
            self,
            Self::AwaitProbe | Self::AwaitSeparate | Self::Spin | Self::CallInTransit
        )
    }

    fn body(self) -> &'static str {
        match self {
            Self::AwaitProbe | Self::CallInTransit | Self::ReplyInTransit => {
                "
                const host = ctx.cmd.probe();
                const separate = new Promise(() => {});
                return await host;"
            },
            Self::AwaitSeparate => {
                "
                const host = ctx.cmd.probe();
                const separate = new Promise(() => {});
                return await separate;"
            },
            Self::Spin => "void ctx.cmd.probe(); while (true) {}",
            Self::ReplyThenWait => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['queue']);
                await new Promise(() => {});"
            },
            Self::Exact => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['queue']);
                return reply.stdout;"
            },
            Self::Omitted => "return (await ctx.cmd.probe()).stdout;",
            Self::Mismatch => {
                "
                const reply = await ctx.cmd.probe();
                if (reply.stdout === 'probe') void ctx.cmd.echo(['different queue']);
                return reply.stdout;"
            },
            Self::Insufficient => "return await ctx.cmd.probe();",
        }
    }
}

#[derive(Default)]
struct DeadlineTrace {
    calls: Vec<String>,
    probe_args: Vec<Value>,
    staged_call: bool,
    held_reply: Option<(HostCall, Value)>,
    sent_replies: Vec<String>,
    candidates: Vec<DeadlineWinner>,
    selected: Vec<DeadlineWinner>,
}

struct DeadlineProbe {
    run: DeadlineRun,
    source: DeadlineWinner,
    cancel_at_deadline: Option<crate::agent::CancelHandle>,
    trace: std::sync::Mutex<DeadlineTrace>,
}

impl From<DeadlineSource> for DeadlineWinner {
    fn from(source: DeadlineSource) -> Self {
        match source {
            DeadlineSource::Driver => Self::Driver,
            DeadlineSource::Watchdog => Self::Watchdog,
        }
    }
}

impl DriverObserver for DeadlineProbe {
    fn polls_deadline(&self) -> bool {
        self.source == DeadlineWinner::Driver
    }

    fn holds_event(&self, event: &ScriptEvent) -> bool {
        match event {
            ScriptEvent::Call(call) => {
                let mut trace = self.trace.lock().unwrap();
                let node_id = call.node_id();
                trace.calls.push(node_id.clone());
                if node_id == "probe#1" {
                    trace.probe_args.push(call.payload["args"].clone());
                    if self.run == DeadlineRun::CallInTransit {
                        trace.staged_call = true;
                        return true;
                    }
                }
                false
            },
            ScriptEvent::Finished(Err(ScriptError::Timeout { phase: "run()", .. })) => {
                self.source == DeadlineWinner::Driver
            },
            ScriptEvent::Finished(_) => false,
        }
    }

    fn deadline_ready(&self, source: DeadlineSource) {
        self.trace.lock().unwrap().candidates.push(source.into());
        if let Some(cancel) = &self.cancel_at_deadline {
            cancel.cancel();
        }
    }

    fn deadline_resolved(&self, source: DeadlineSource, end: &End) {
        let winner = if matches!(end, End::Interrupted(_)) {
            DeadlineWinner::Cancel
        } else {
            source.into()
        };
        self.trace.lock().unwrap().selected.push(winner);
    }

    fn deliver_reply(&self, call: HostCall, value: &Value) {
        let id = call.node_id();
        let mut trace = self.trace.lock().unwrap();
        if self.run == DeadlineRun::ReplyInTransit && id == "probe#1" {
            assert!(trace.held_reply.replace((call, value.clone())).is_none());
        } else {
            trace.sent_replies.push(id);
            call.resolve(value);
        }
    }
}
