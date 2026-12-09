//! The run-scoped spill directory lives exactly as long as the run.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use rstest::rstest;
use serde_json::json;

use super::tests::{budget, script, spec_json};
use super::*;
use crate::error::NodeError;
use crate::events::InMemorySink;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse};

/// Reports whether the run's spill dir exists when the agent call runs and
/// when the terminal event is recorded.
struct SpillProbe {
    dir: PathBuf,
    during_call: Mutex<Vec<bool>>,
    at_run_finished: Mutex<Option<bool>>,
}

#[async_trait::async_trait]
impl NodeExecutor for SpillProbe {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.during_call.lock().unwrap().push(self.dir.is_dir());
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: json!({
                "output": "ok",
                "finish_reason": "stop",
                "total_usage": { "input_tokens": 0, "output_tokens": 0 },
            }),
        })
    }
}

#[async_trait::async_trait]
impl EventSink for SpillProbe {
    async fn record(&self, event: Event) {
        if matches!(event, Event::RunFinished { .. }) {
            *self.at_run_finished.lock().unwrap() = Some(self.dir.exists());
        }
    }
}

async fn run_with_probe(run_id: &str, body: &str) -> (ScriptRunOutcome, Arc<SpillProbe>) {
    let s = script(&spec_json(&budget(4, 30)), body);
    let probe = Arc::new(SpillProbe {
        dir: std::env::temp_dir().join(format!("orno-{run_id}")),
        during_call: Mutex::new(Vec::new()),
        at_run_finished: Mutex::new(None),
    });
    let mut registry = NodeRegistry::new();
    registry.register(
        "shell",
        Arc::new(crate::node::shell::ShellExecutor::default()),
    );
    registry.register("agent", probe.clone());
    let runner = ScriptRunner::new(
        probe.clone(),
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let outcome = runner
        .run(
            &s.vm,
            ScriptRunInputs {
                run_id: run_id.to_string(),
                spec: Arc::new(s.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                plan_value: s.spec.to_plan_value().expect("spec serializes"),
                tape: ScriptTape {
                    recorder: None,
                    replay: None,
                },
                started_at: Instant::now(),
            },
        )
        .await;
    (outcome, probe)
}

#[rstest]
#[case::good_run("run_spill_ok", "await ctx.agent.lens('hi'); return 1;", true)]
#[case::failed_run(
    "run_spill_failed",
    "await ctx.agent.lens('hi'); throw new Error('boom');",
    false
)]
#[tokio::test]
async fn spill_dir_exists_during_the_run_and_is_gone_before_it_finishes(
    #[case] run_id: &str,
    #[case] body: &str,
    #[case] expect_ok: bool,
) {
    let (outcome, probe) = run_with_probe(run_id, body).await;

    assert_eq!(outcome.ok, expect_ok, "{outcome:?}");
    assert_eq!(*probe.during_call.lock().unwrap(), [true]);
    assert_eq!(*probe.at_run_finished.lock().unwrap(), Some(false));
    assert!(
        !probe.dir.exists(),
        "{} was left behind",
        probe.dir.display()
    );
}

#[tokio::test]
async fn a_run_without_agent_specs_creates_no_spill_dir() {
    let s = script(&json!({ "budget": budget(1, 30) }), "return 1;");
    let dir = std::env::temp_dir().join("orno-run_spill_no_agents");
    let mut registry = NodeRegistry::new();
    registry.register(
        "shell",
        Arc::new(crate::node::shell::ShellExecutor::default()),
    );
    let probe = Arc::new(SpillProbe {
        dir: dir.clone(),
        during_call: Mutex::new(Vec::new()),
        at_run_finished: Mutex::new(None),
    });
    registry.register("agent", probe.clone());
    let runner = ScriptRunner::new(
        Arc::new(InMemorySink::new()),
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    runner
        .run(
            &s.vm,
            ScriptRunInputs {
                run_id: "run_spill_no_agents".to_string(),
                spec: Arc::new(s.spec.clone()),
                env: BTreeMap::new(),
                clock_ms: 0.0,
                plan_value: s.spec.to_plan_value().expect("spec serializes"),
                tape: ScriptTape {
                    recorder: None,
                    replay: None,
                },
                started_at: Instant::now(),
            },
        )
        .await;

    assert!(!dir.exists());
}
