//! Replies on their way from a settled call to stdout.

mod budget;
mod commit_point;
mod failure_order;
mod reply;
mod reply_window;

use super::*;

const LATE_SETTLEMENT_TOKEN: &str = "opaque-late-settlement-fixture";

struct SettlementFixture;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for SettlementFixture {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        let orno_core::node::NodeRequest::Agent(agent) = request else {
            panic!("expected the SDK agent call");
        };
        if let Some(observer) = agent.controls.stream {
            observer.on_delta(&orno_core::llm::StreamDelta::Text {
                text: LATE_SETTLEMENT_TOKEN.into(),
            });
        }
        Ok(orno_core::node::NodeResponse {
            node_id: id.into(),
            output: json!({"output": "fixture reply", "finish_reason": LATE_SETTLEMENT_TOKEN}),
        })
    }
}

fn settlement_runner(
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let plan = json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
    });
    let inputs = ScriptRunInputs {
        run_id: "run_test".into(),
        spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: tokio::time::Instant::now(),
    };
    let mut registry = NodeRegistry::new();
    registry.register("agent", Arc::new(SettlementFixture));
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
    (runner, inputs)
}

const SETTLEMENT_STDERR: &str = "command failed: opaque-late-settlement-fixture";

struct SettlementShellFixture;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for SettlementShellFixture {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        SettlementFixture.execute(run_id, id, request).await
    }

    async fn run_shell(
        &self,
        _run_id: &str,
        _id: &str,
        _request: orno_core::node::ShellNodeRequest,
    ) -> Result<orno_core::node::ShellOutput, orno_core::error::NodeError> {
        Ok(orno_core::node::ShellOutput {
            stdout: String::new(),
            stderr: SETTLEMENT_STDERR.into(),
            exit_code: Some(3),
            signal: None,
            timed_out: false,
        })
    }
}

fn budgeted_settlement_runner(
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    budget: &Value,
    executor: Arc<dyn orno_core::node::NodeExecutor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let plan = json!({
        "budget": budget,
        "commands": {"failed": {"argv": ["fixture"]}},
        "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
            "policy": {"max_iterations": 1, "max_total_tokens": 1000, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
    });
    let inputs = ScriptRunInputs {
        run_id: "run_test".into(),
        spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: tokio::time::Instant::now(),
    };
    let mut registry = NodeRegistry::new();
    registry.register("agent", executor.clone());
    registry.register("shell", executor);
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
    (runner, inputs)
}

fn prepare_failed_command(
    id: u64,
    seq: u32,
    settlement: mpsc::UnboundedSender<ExternalSettlement>,
) -> (HostCall, InFlight) {
    let id = fixture_id(id);
    let call = HostCall::external_with_settlement(
        id,
        CallRequest {
            kind: HostKind::Cmd,
            name: "failed".into(),
            seq,
            payload: json!({}),
            metadata: orno_core::events::CallMetadata::default(),
        },
        settlement,
    )
    .expect("SDK command");
    let mut in_flight = InFlight::default();
    in_flight.calls.insert(
        id,
        PendingCall {
            kind: HostKind::Cmd,
            node_id: Arc::from(format!("failed#{seq}")),
            structured_reply: None,
            agent: None,
        },
    );
    (call, in_flight)
}

fn terminal_frames(frames: &[Value]) -> Vec<&Value> {
    frames
        .iter()
        .filter(|frame| {
            frame["type"] == "reply"
                || matches!(
                    frame["event"]["event"]["type"].as_str(),
                    Some("node_finished" | "run_finished")
                )
        })
        .collect()
}

async fn settlement_slot(sink: &SdkEventSink) -> SettlementSlot<'_> {
    tokio::time::timeout(STEP_BOUND, reserve_settlement(sink))
        .await
        .expect("settlement gets a slot")
        .expect("reserve event capacity")
}

async fn wait_for_settlement_reply(in_flight: &mut InFlight) {
    assert!(
        tokio::time::timeout(STEP_BOUND, in_flight.wait_written())
            .await
            .expect("settlement reply flushes")
            .expect("write receipt")
    );
}

async fn reserve_after_checkpoint(
    sink: &SdkEventSink,
    checkpoint: impl Future<Output = ()>,
) -> SettlementSlot<'_> {
    let permits = sdk_out::tests::hold_available_event_permits(&sink.out);
    let mut waiting = std::pin::pin!(settlement_slot(sink));
    assert!(
        std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    checkpoint.await;
    drop(permits);
    waiting.await
}

fn prepare_settlement_call(
    out: &SdkOut,
    redactor: &Arc<Redactor>,
    stream: bool,
    settlement: mpsc::UnboundedSender<ExternalSettlement>,
) -> (HostCall, InFlight) {
    let pending = prepare_test_agent(out, redactor, stream);
    let observer = pending
        .agent
        .as_ref()
        .and_then(|agent| agent.deltas.clone());
    let mut in_flight = InFlight::default();
    in_flight.calls.insert(fixture_id(41), pending);
    let call = HostCall::external_with_settlement(
        fixture_id(41),
        CallRequest {
            kind: HostKind::Agent,
            name: "helper".into(),
            seq: 1,
            payload: json!({"prompt": "hello"}),
            metadata: orno_core::events::CallMetadata::default(),
        },
        settlement,
    )
    .expect("SDK call")
    .with_controls(CallControls {
        stream: observer.map(|observer| observer as Arc<dyn orno_core::llm::StreamObserver>),
        ..Default::default()
    });
    (call, in_flight)
}
