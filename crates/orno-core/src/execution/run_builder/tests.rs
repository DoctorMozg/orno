use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use crate::error::LlmError;
use crate::events::InMemorySink;
use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatToolCall};
use crate::node::{AgentNodeRequest, NodeRequest, ShellExecutor};
use crate::pipeline::RetryPolicy;
use async_trait::async_trait;
use serde_json::{Value, json};

use super::assembly::{
    BuildLoopAgentArgs, ToolAssembly, assemble_builtin_tools, build_agent_executor,
};
use super::*;

const PLAN_RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 2,
    base_delay_ms: 100,
    max_delay_ms: 1_000,
};
const LEAD_RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 5,
    base_delay_ms: 200,
    max_delay_ms: 4_000,
};

/// Replays one script per model and records the retry policy and history each call carried.
struct PerModelTransport {
    scripts: Mutex<HashMap<String, VecDeque<LlmResponse>>>,
    seen: Mutex<Vec<(String, RetryPolicy)>>,
    messages: Mutex<Vec<Arc<Vec<OrnoChatMessage>>>>,
}

impl PerModelTransport {
    fn new<const N: usize>(scripts: [(&str, Vec<LlmResponse>); N]) -> Arc<Self> {
        let scripts = scripts
            .into_iter()
            .map(|(model, replies)| (model.to_string(), VecDeque::from(replies)))
            .collect();
        Arc::new(Self {
            scripts: Mutex::new(scripts),
            seen: Mutex::new(Vec::new()),
            messages: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl LlmTransport for PerModelTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let model = req.model.to_string();
        self.seen.lock().unwrap().push((model.clone(), req.retry));
        self.messages
            .lock()
            .unwrap()
            .push(Arc::clone(&req.messages));
        self.scripts
            .lock()
            .unwrap()
            .get_mut(&model)
            .and_then(VecDeque::pop_front)
            .ok_or_else(|| LlmError::Rejected(format!("no reply left for `{model}`")))
    }
}

fn retry_json(retry: RetryPolicy) -> Value {
    json!({
        "max_attempts": retry.max_attempts,
        "base_delay_ms": retry.base_delay_ms,
        "max_delay_ms": retry.max_delay_ms,
    })
}

fn agent(model: &str, tools: &[&str], depth: u32) -> Value {
    json!({
        "model": model, "provider": "openai", "allowed_tools": tools,
        "policy": {
            "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 2,
            "max_subagent_depth": depth, "allow_mutations": false, "allow_network": false,
            "max_parse_retries": 0,
        },
    })
}

/// `lead` overrides the plan's retry and delegates to `helper`, which does not.
fn spec() -> PipelineSpec {
    let mut lead = agent("lead-model", &["subagent.helper"], 1);
    lead["retry"] = retry_json(LEAD_RETRY);
    let plan = json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "retry": retry_json(PLAN_RETRY),
        "agents": { "lead": lead, "helper": agent("helper-model", &[], 0) },
    });
    PipelineSpec::from_plan_value(plan, &[]).expect("plan is valid")
}

fn transport() -> Arc<PerModelTransport> {
    let delegate = LlmResponse::tool_calls(vec![OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "subagent_helper".into(),
        fn_arguments: json!({"prompt": "go"}),
    }]);
    PerModelTransport::new([
        ("lead-model", vec![delegate, LlmResponse::text("lead done")]),
        (
            "helper-model",
            vec![
                LlmResponse::text("helper done"),
                LlmResponse::text("helper again"),
            ],
        ),
    ])
}

#[tokio::test]
async fn retry_agent_override_beats_the_plan_for_root_and_subagent_calls() {
    let spec = spec();
    let transport = transport();
    let executor = build_agent_executor(BuildLoopAgentArgs {
        transport: transport.clone(),
        builtin_tools: Vec::new(),
        spec: &spec,
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        run_deadline: None,
        hooks: None,
    });

    for (name, node_id) in [("lead", "lead#1"), ("helper", "helper#1")] {
        let call = AgentNodeRequest::for_call(name, "start".into(), &spec.agents[name], None)
            .expect("no secrets to resolve");
        executor
            .execute("run_test", node_id, NodeRequest::Agent(Box::new(call)))
            .await
            .unwrap_or_else(|err| panic!("`{name}` runs: {err:?}"));
    }

    let seen = transport.seen.lock().unwrap().clone();
    let expected = [
        ("lead-model", LEAD_RETRY),
        ("helper-model", PLAN_RETRY),
        ("lead-model", LEAD_RETRY),
        ("helper-model", PLAN_RETRY),
    ]
    .map(|(model, retry)| (model.to_string(), retry));
    assert_eq!(seen, expected);
}

/// `caller` may call `cmd.echo`, a fixed-argv command that prints `hello-from-cmd`.
fn command_tool_spec() -> PipelineSpec {
    let mut caller = agent("caller-model", &["cmd.echo"], 0);
    caller["policy"]["allow_mutations"] = json!(true);
    caller["policy"]["allow_network"] = json!(true);
    let plan = json!({
        "budget": { "max_agent_calls": 1, "timeout_secs": 60 },
        "commands": {
            "echo": {
                "argv": ["echo", "hello-from-cmd"],
                "tool": {
                    "description": "Say hello.",
                    "effect": "mutations_and_network",
                    "allow_args": false,
                },
            },
        },
        "agents": { "caller": caller },
    });
    PipelineSpec::from_plan_value(plan, &[]).expect("plan is valid")
}

/// A command with a `tool` block reaches the model through the run's assembled tool set.
#[tokio::test]
async fn command_tools_are_registered_for_agents() {
    let spec = command_tool_spec();
    let call_echo = LlmResponse::tool_calls(vec![OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "cmd_echo".into(),
        fn_arguments: json!({}),
    }]);
    let transport =
        PerModelTransport::new([("caller-model", vec![call_echo, LlmResponse::text("done")])]);
    let redactor = Arc::new(Redactor::default());
    let builtin_tools = assemble_builtin_tools(ToolAssembly {
        redactor: &redactor,
        body_excerpt_max_bytes: 256,
        sandbox_backend: None,
        commands: &spec.commands,
        shell: &ShellExecutor::default(),
        callback_tools: &spec.callback_tools,
        callbacks: None,
    })
    .expect("literal commands assemble");
    let executor = build_agent_executor(BuildLoopAgentArgs {
        transport: transport.clone(),
        builtin_tools,
        spec: &spec,
        sink: Arc::new(InMemorySink::new()),
        redactor,
        body_excerpt_max_bytes: 256,
        run_deadline: None,
        hooks: None,
    });

    let call =
        AgentNodeRequest::for_call("caller", "say hello".into(), &spec.agents["caller"], None)
            .expect("no secrets to resolve");
    executor
        .execute("run_test", "caller#1", NodeRequest::Agent(Box::new(call)))
        .await
        .expect("the agent calls cmd.echo and finishes");

    let messages = transport.messages.lock().unwrap().clone();
    assert_eq!(messages.len(), 2, "one tool call, then the final answer");
    let fed_back = messages[1]
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
        .expect("the second request carries the tool result");
    assert!(fed_back.contains("hello-from-cmd"), "{fed_back}");
}
