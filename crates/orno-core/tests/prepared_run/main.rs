#![cfg(feature = "script")]

#[cfg(all(unix, feature = "mcp"))]
mod deferred_mcp;
mod dispatch;
#[cfg(all(unix, feature = "mcp"))]
mod managed;

use std::collections::BTreeMap;
use std::future::pending;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use orno_core::agent::cancel_pair;
use orno_core::events::{Event, EventSink, InMemorySink, Redactor, Usage};
use orno_core::execution::{RunBindings, RunBuilder, ScriptTape, new_run_id};
use orno_core::llm::{LlmResponse, OrnoChatToolCall, ScriptedTransport};
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::{ScriptLimits, ScriptVm};
use serde_json::{Value, json};
use tokio::time::Instant;

fn agent(provider: &str, allowed_tools: &[&str]) -> Value {
    json!({
        "provider": provider, "model": "fixture", "allowed_tools": allowed_tools,
        "policy": {"max_iterations": 2, "max_total_tokens": 1000, "max_tool_calls": 1,
                   "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false},
        "price": {"input_usd_per_mtok": 1, "output_usd_per_mtok": 1},
    })
}

fn plan(agent: &Value) -> Value {
    json!({"budget": {"max_agent_calls": 1, "timeout_secs": 30}, "agents": {"worker": agent}})
}

async fn vm(dir: &Path, plan: &Value, run: &str) -> ScriptVm {
    let path = dir.join("pipeline.js");
    std::fs::write(
        &path,
        format!("export function plan() {{ return {plan}; }}\nexport async function run(ctx) {{ {run} }}"),
    ).expect("write script");
    let vm = ScriptVm::load_async(&path, &ScriptLimits::default())
        .await
        .expect("load script");
    assert_eq!(
        vm.plan_async(BTreeMap::new()).await.expect("evaluate plan"),
        *plan
    );
    vm
}

fn bindings(run_id: String, tape: ScriptTape) -> RunBindings {
    RunBindings {
        run_id,
        env: BTreeMap::new(),
        clock_ms: 0.0,
        started_at: Instant::now(),
        tape,
    }
}

fn paid_reply() -> LlmResponse {
    let mut response = LlmResponse::text("prepared reply");
    response.usage = Some(Usage {
        input_tokens: 4,
        output_tokens: 3,
        total_tokens: 7,
        ..Usage::default()
    });
    response
}

#[derive(Default)]
struct DispatchSink {
    events: InMemorySink,
    start_delay: Duration,
    on_node: Option<Box<dyn Fn() + Send + Sync>>,
}

#[async_trait]
impl EventSink for DispatchSink {
    async fn record(&self, event: Event) {
        let run_started = matches!(event, Event::RunStarted { .. });
        let node_started = matches!(event, Event::NodeStarted { .. });
        self.events.record(event).await;
        if run_started && !self.start_delay.is_zero() {
            tokio::time::sleep(self.start_delay).await;
        }
        if node_started && let Some(hook) = &self.on_node {
            hook();
        }
    }
}
