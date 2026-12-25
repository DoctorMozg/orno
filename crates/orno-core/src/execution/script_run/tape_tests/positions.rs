//! Positions of calls and run events in a recording.

mod ending_tests;
mod expiry;
mod gaps;
mod resume_slots;
mod run_events;

use super::*;
use crate::agent::{CancelHandle, CancelSignal, cancel_pair};

const ONE: &str = "return (await ctx.cmd.echo([\"a\"])).stdout;";
const TWO: &str = "const a = await ctx.cmd.echo([\"a\"]);\n\
    const b = await ctx.cmd.echo([\"b\"]);\n\
    return [a.stdout, b.stdout];";

/// A safety bound only: every replay here settles from recorded positions.
const SETTLE: Duration = Duration::from_secs(10);

fn echo_result(stdout: &str) -> Value {
    json!({"resolved": {"stdout": stdout, "stderr": "", "exit_code": 0, "signal": null,
        "timed_out": false, "ok": true}})
}

fn event_line(phase: &str, position: Option<u64>, event: &Value) -> Value {
    let mut line = json!({ "type": "run_event", "phase": phase, "event": event });
    if let Some(position) = position {
        line["position"] = json!(position);
    }
    line
}

fn starting(server: &str) -> Value {
    json!({ "type": "mcp_server_starting", "run_id": ADMISSION_RUN, "server": server,
        "transport": "stdio" })
}

fn mcp(kind: &str, server: &str) -> Value {
    json!({ "type": kind, "run_id": ADMISSION_RUN, "server": server })
}

/// The shutdown event these recordings hold, published as `probe starting`.
fn drain(position: Option<u64>) -> Value {
    event_line("drain", position, &starting("probe"))
}

fn call(node_id: &str, order: Option<Vec<u64>>) -> Value {
    synthetic_simple_call(node_id, "h", json!({"resolved": 1}), None, order)
}

fn write(dir: &Path, lines: &[Value], torn: Option<&str>) -> PathBuf {
    use std::io::Write as _;

    let path = dir.join("r.ndjson");
    let mut all = vec![synthetic_header()];
    all.extend_from_slice(lines);
    write_tape_entries(&all, &path);
    if let Some(torn) = torn {
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .expect("open tape")
            .write_all(torn.as_bytes())
            .expect("write torn final record");
    }
    path
}

/// The strict refusal text; the same file still loads for resume.
fn strict_refusal(lines: &[Value], torn: Option<&str>) -> String {
    let dir = tmp();
    let path = write(dir.path(), lines, torn);
    ReplayTape::load(&path, OnMiss::GoLive).expect("resume loads a strict refusal");
    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("strict replay refuses it");
    let message = err.to_string();
    assert!(
        message.contains("cannot be replayed in its recorded order"),
        "{message}"
    );
    // The random tempdir path must not trip the node-name checks of `assert_masked`.
    let shown = path.display().to_string();
    assert!(message.contains(&shown), "{message}");
    message.replace(&shown, "<recording>")
}

fn load(lines: &[Value], torn: Option<&str>, on_miss: OnMiss) -> ReplayTape {
    let dir = tmp();
    let path = write(dir.path(), lines, torn);
    ReplayTape::load(&path, on_miss).expect("recording loads")
}

fn assert_masked(message: &str) {
    for name in ["echo", "cmd", "probe", "lens"] {
        assert!(!message.contains(name), "{message}");
    }
}

#[derive(Default)]
struct StopSink {
    events: InMemorySink,
    stop: std::sync::Mutex<Option<(String, CancelHandle)>>,
}

impl StopSink {
    fn cancel_after(&self, node_id: &str, handle: CancelHandle) {
        *self.stop.lock().unwrap() = Some((node_id.to_owned(), handle));
    }
}

#[async_trait::async_trait]
impl EventSink for StopSink {
    async fn record(&self, event: Event) {
        let hit = matches!(&event, Event::NodeFinished { node_id, .. }
            if self.stop.lock().unwrap().as_ref().is_some_and(|(id, _)| id == node_id));
        self.events.record(event).await;
        if hit && let Some((_, handle)) = self.stop.lock().unwrap().take() {
            handle.cancel();
        }
    }
}

fn labels(sink: &InMemorySink) -> Vec<String> {
    sink.snapshot()
        .into_iter()
        .map(|entry| match entry.event {
            Event::RunStarted { .. } => "run started".to_owned(),
            Event::RunFinished { .. } => "run finished".to_owned(),
            Event::NodeStarted { node_id, .. } => format!("{node_id} started"),
            Event::NodeFinished {
                node_id, ok: true, ..
            } => format!("{node_id} finished"),
            Event::NodeFinished {
                node_id,
                failure: Some(NodeFailure::Cancelled { .. }),
                ..
            } => format!("{node_id} cancelled"),
            Event::NodeFinished { node_id, .. } => format!("{node_id} failed"),
            Event::McpServerStarting { server, .. } => format!("{server} starting"),
            Event::McpServerShuttingDown { server, .. } => format!("{server} shutting down"),
            Event::McpServerExited { server, .. } => format!("{server} exited"),
            other => serde_json::to_value(&other).expect("event JSON")["type"]
                .as_str()
                .expect("event type")
                .to_owned(),
        })
        .collect()
}

struct Replayed {
    outcome: ScriptRunOutcome,
    cancelled: bool,
    labels: Vec<String>,
}

impl Replayed {
    fn has(&self, label: &str) -> bool {
        self.labels.iter().any(|seen| seen == label)
    }

    fn assert_miss(&self, node: &str, reason: Option<&str>) {
        let Some(RunFailure::ReplayMiss {
            node_id,
            reason: got,
        }) = &self.outcome.error
        else {
            panic!("expected a replay miss at {node}: {:?}", self.outcome);
        };
        assert_eq!(node_id, node);
        if let Some(reason) = reason {
            assert_eq!(got, reason);
        }
    }

    fn interrupted(&self) -> bool {
        self.outcome
            .failed_nodes
            .iter()
            .any(|id| id == "<interrupted>")
    }
}

/// A managed VM replayed against hand-written recordings of `echo` calls.
struct Vm {
    executor: Arc<AdmissionExecutor>,
    sink: Arc<StopSink>,
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    fixture: Script,
    dir: tempfile::TempDir,
}

impl Vm {
    fn new(body: &str) -> Self {
        let mut plan = spec_json(&budget(1, 30));
        plan["budget"]["max_cmd_calls"] = json!(4);
        let agent = plan["agents"]["lens"].clone();
        plan["agents"] = json!({ (PRIVATE_FIRST): agent });
        let fixture = script(&plan, body);
        let executor = Arc::new(AdmissionExecutor::default());
        let sink = Arc::new(StopSink::default());
        let mut registry = NodeRegistry::new();
        registry.register("agent", executor.clone());
        registry.register("shell", executor.clone());
        let config = RunnerConfig {
            max_parallel_calls: 2,
            ..RunnerConfig::default()
        };
        let runner = ScriptRunner::new(sink.clone(), Arc::new(registry), Arc::default(), config);
        let inputs = ScriptRunInputs {
            run_id: ADMISSION_RUN.into(),
            spec: Arc::new(fixture.spec.clone()),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: Instant::now(),
        };
        Self {
            executor,
            sink,
            runner,
            inputs,
            fixture,
            dir: tmp(),
        }
    }

    fn hash(&self, call: &HostCall) -> String {
        hashes_for_call(&self.runner, &self.inputs, call).0
    }

    fn echo(&self, seq: u32, arg: &str, order: Option<Vec<u64>>) -> Value {
        let (tx, _) = tokio::sync::mpsc::unbounded_channel();
        let hash = self.hash(&external_cmd_call(seq, seq, arg, tx));
        synthetic_simple_call(&format!("echo#{seq}"), &hash, echo_result(arg), None, order)
    }

    fn unsettled(&self, seq: u32, arg: &str, order: Vec<u64>) -> Value {
        let (tx, _) = tokio::sync::mpsc::unbounded_channel();
        let hash = self.hash(&external_cmd_call(seq, seq, arg, tx));
        synthetic_simple_call(
            &format!("echo#{seq}"),
            &hash,
            json!("unsettled"),
            Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
            Some(order),
        )
    }

    fn tape(mut self, lines: &[Value], torn: Option<&str>) -> Self {
        let path = write(self.dir.path(), lines, torn);
        self.inputs.tape.replay =
            Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict recording loads"));
        self
    }

    async fn replay(self) -> Replayed {
        let (_handle, signal) = cancel_pair();
        self.replay_with(&signal).await
    }

    async fn replay_with(self, signal: &CancelSignal) -> Replayed {
        let (outcome, cancelled) = tokio::time::timeout(
            SETTLE,
            self.runner
                .run_replay(&self.fixture.vm, self.inputs, signal),
        )
        .await
        .expect("strict replay settles");
        assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
        Replayed {
            outcome,
            cancelled,
            labels: labels(&self.sink.events),
        }
    }

    /// `run_cancelable` drives the VM without phased run-event publication.
    async fn standalone(self) -> Replayed {
        let (_handle, signal) = cancel_pair();
        let outcome = tokio::time::timeout(
            SETTLE,
            self.runner
                .run_cancelable(&self.fixture.vm, self.inputs, &signal),
        )
        .await
        .expect("standalone replay settles");
        assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
        Replayed {
            outcome,
            cancelled: false,
            labels: labels(&self.sink.events),
        }
    }

    async fn external(self, calls: Vec<ScriptEvent>) -> Replayed {
        let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
        for call in calls {
            events.send(call).expect("queue external event");
        }
        let outcome = tokio::time::timeout(
            SETTLE,
            self.runner
                .run_with(self.inputs, |_| Ok(ScriptRun::external(incoming))),
        )
        .await
        .expect("external replay settles");
        drop(events);
        assert_eq!(self.executor.shell_calls.load(Ordering::SeqCst), 0);
        Replayed {
            outcome,
            cancelled: false,
            labels: labels(&self.sink.events),
        }
    }
}

fn two_calls_then_an_event(vm: &Vm) -> Vec<Value> {
    vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        vm.echo(2, "b", Some(vec![2, 3])),
        drain(Some(4)),
    ]
}

#[rstest::rstest]
#[case::between_calls(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![3, 4]))], 2)]
#[case::before_the_first_call(vec![("cmd#1", Some(vec![1, 2]))], 0)]
#[case::partial_order(
    vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", None), ("cmd#3", Some(vec![4, 5]))],
    2
)]
#[case::malformed_order(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![5, 3]))], 2)]
fn call_only_position_gap_is_refused(
    #[case] calls: Vec<(&str, Option<Vec<u64>>)>,
    #[case] missing: u64,
) {
    let lines: Vec<_> = calls
        .into_iter()
        .map(|(id, order)| call(id, order))
        .collect();
    let refusal = strict_refusal(&lines, None);
    assert!(
        refusal.contains(&format!("position {missing} is missing")),
        "{refusal}"
    );
    assert_masked(&refusal);
}
