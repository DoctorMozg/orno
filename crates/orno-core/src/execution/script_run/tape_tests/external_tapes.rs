//! Recordings made by an external host.

mod budget;
mod drain;
mod prepared_run;
mod protocol_failure;
mod recorder;

use super::tape::TerminalRecord;
use super::*;
use crate::agent::{CancelSignal, cancel_pair};
use crate::error::{ScriptError, TapeError, TimelineFault};
use crate::events::Event;
use crate::execution::sdk_protocol::{PreStartRefusal, RefusalKind};
use crate::execution::{ManagedHooks, RecordedCall, RunBindings, RunBuilder};
use crate::node::CallControls;

const SETTLE: Duration = Duration::from_secs(10);

fn drain_line(position: u64) -> Value {
    json!({
        "type": "run_event",
        "phase": "drain",
        "position": position,
        "event": {
            "type": "mcp_server_starting",
            "run_id": ADMISSION_RUN,
            "server": "probe",
            "transport": "stdio",
        },
    })
}

fn write_json_tape(dir: &Path, name: &str, lines: &[Value]) -> PathBuf {
    let path = dir.join(name);
    let mut all = vec![synthetic_header()];
    all.extend_from_slice(lines);
    write_tape_entries(&all, &path);
    path
}

fn ext_header(refused: Option<PreStartRefusal>) -> TapeHeader {
    TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host: TapeHost::Python,
        workflow: Some("demo".to_owned()),
        script: None,
        run_id: ADMISSION_RUN.to_owned(),
        clock_ms: 0.0,
        env: BTreeMap::new(),
        policy_digest: None,
        refused,
    }
}

fn run_finished_usage(sink: &InMemorySink) -> RunUsage {
    sink.snapshot()
        .into_iter()
        .find_map(|env| match env.event {
            Event::RunFinished { usage, .. } => Some(usage),
            _ => None,
        })
        .expect("run_finished event present")
}

fn count_probe_drain_events(sink: &InMemorySink) -> usize {
    sink.snapshot()
        .into_iter()
        .filter(|env| {
            matches!(
                &env.event,
                Event::McpServerStarting { server, .. } if server == "probe"
            )
        })
        .count()
}

struct CapturingSink {
    inner: Arc<InMemorySink>,
    recorder: Arc<TapeRecorder>,
}

#[async_trait::async_trait]
impl EventSink for CapturingSink {
    async fn record(&self, event: Event) {
        self.recorder.capture_event(&event);
        self.inner.record(event).await;
    }
}

fn two_agent_budget_plan(max_total_tokens: u64, timeout_secs: u64) -> Value {
    let mut plan = spec_json(&json!({
        "max_agent_calls": 4,
        "max_cmd_calls": 4,
        "max_total_tokens": max_total_tokens,
        "timeout_secs": timeout_secs,
    }));
    let agent = plan["agents"]["lens"].clone();
    plan["agents"] = json!({ "a": agent, "b": agent });
    plan
}

fn two_agent_runner(
    plan: Value,
    sink: Arc<dyn EventSink>,
    executor: Arc<dyn NodeExecutor>,
    redactor: Arc<Redactor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let mut registry = NodeRegistry::new();
    registry.register("agent", executor.clone());
    registry.register("shell", executor);
    let config = RunnerConfig {
        max_parallel_calls: 2,
        ..RunnerConfig::default()
    };
    let inputs = ScriptRunInputs {
        run_id: ADMISSION_RUN.to_owned(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap()),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    (
        ScriptRunner::new(sink, Arc::new(registry), redactor, config),
        inputs,
    )
}

async fn run_external_replay(
    runner: &ScriptRunner,
    inputs: ScriptRunInputs,
    incoming: tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
    limit: Duration,
) -> ScriptRunOutcome {
    let (_h, cancel) = cancel_pair();
    let (outcome, _) = tokio::time::timeout(
        limit,
        runner.run_replay_with(
            inputs,
            &cancel,
            ReplayHooks {
                before_run_started: || Ok(()),
                start: |_| Ok(ScriptRun::external(incoming)),
                before_terminal: || async {},
            },
        ),
    )
    .await
    .expect("external replay finishes");
    outcome
}
