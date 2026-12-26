//! A cutoff while nested agents and callbacks are running.

mod callback_timeout;
mod runner_cutoff;
mod teardown;

use std::io::{Error, ErrorKind};

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::agent::{Agent, AgentRequest, AgentRun};
use crate::error::ToolError;
use crate::llm::OrnoChatToolCall;
use crate::test_support::agent::{assert_paired_agent_replies, failed_descendant_lifecycle};
use crate::tool::{CallbackHub, CallbackToolHandler};

use super::*;

struct ObservedRootAgent {
    inner: Arc<LoopAgent>,
    settled: Arc<Notify>,
}

#[async_trait]
impl Agent for ObservedRootAgent {
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
        let run = self.inner.run(run_id, node_id, req).await;
        let Err(AgentError::Tool {
            source: ToolError::Invocation { source, .. },
            ..
        }) = &run.result
        else {
            panic!(
                "expected the callback refusal at the root: {:?}",
                run.result
            );
        };
        assert_eq!(
            source.downcast_ref::<Error>().map(Error::kind),
            Some(ErrorKind::BrokenPipe)
        );
        self.settled.notify_one();
        run
    }
}

fn fixture() -> Script {
    let mut spec = spec_json(&budget(1, 20));
    spec["agents"] = json!({
        "lens": agent_cfg(Some("root")),
        "middle": agent_cfg(Some("middle")),
        "leaf": agent_cfg(Some("leaf")),
    });
    for (i, (agent, tool)) in [
        ("lens", "subagent.middle"),
        ("middle", "subagent.leaf"),
        ("leaf", "callback.lookup"),
    ]
    .into_iter()
    .enumerate()
    {
        spec["agents"][agent]["allowed_tools"] = json!([tool]);
        spec["agents"][agent]["policy"]["max_subagent_depth"] = json!(2 - i);
        spec["agents"][agent]["policy"]["max_tool_calls"] = json!(3 - i);
    }
    spec["callback_tools"]["lookup"] = json!({"description":"Look up a fixture.","input_schema":{"type":"object"},"effect":"read_only"});
    script(
        &spec,
        "try { await ctx.agent.lens('x'); } catch (e) { return e.kind; }",
    )
}

fn model() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        let (tool, args) = match req.system.as_deref() {
            Some("root") => ("subagent_middle", json!({"prompt":"delegate"})),
            Some("middle") => ("subagent_leaf", json!({"prompt":"delegate"})),
            Some("leaf") => ("callback_lookup", json!({})),
            other => panic!("unexpected model request {other:?}"),
        };
        Ok(LlmResponse::tool_calls(vec![OrnoChatToolCall {
            call_id: tool.into(),
            fn_name: tool.into(),
            fn_arguments: args,
        }]))
    })
}

// Begin nested callback lifecycle tests

fn sdk_callback_runner(
    sink: Arc<dyn EventSink>,
    hub: Arc<CallbackHub>,
    wrap: impl FnOnce(Arc<LoopAgent>) -> Arc<dyn Agent>,
) -> (ScriptRunner, ScriptRunInputs) {
    let script = fixture();
    let lookup = CallbackToolHandler::new("lookup", &script.spec.callback_tools["lookup"], hub);
    let (agent, middleware) = test_loop_agent(model(), &sink, &script.spec, vec![Arc::new(lookup)]);
    let mut registry = NodeRegistry::new();
    registry.register(
        "agent",
        Arc::new(AgentExecutor::from_agent(wrap(agent)).with_middleware(middleware)),
    );
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_test".into(),
        plan_value: script.spec.to_plan_value().expect("plan serializes"),
        spec: Arc::new(script.spec),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    (runner, inputs)
}

fn assert_callback_agent_terminals(sink: &InMemorySink) {
    let events = sink.snapshot();
    assert_eq!(
        failed_descendant_lifecycle(&events, "run_test", "lens#1"),
        [
            ("start", "middle", 1),
            ("start", "leaf", 2),
            ("failure", "leaf", 2),
            ("failure", "middle", 1),
        ]
    );
    assert_paired_agent_replies(&events, "run_test", "lens#1", 3);
    let order: Vec<_> = events
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::SubagentFailed { child_agent, .. } => Some(child_agent.as_str()),
            Event::NodeFinished { node_id, ok, .. } => {
                assert_eq!(node_id, "lens#1");
                assert!(!ok);
                Some("node")
            },
            Event::RunFinished { .. } => Some("run"),
            _ => None,
        })
        .collect();
    assert_eq!(order, ["leaf", "middle", "node", "run"]);
}
