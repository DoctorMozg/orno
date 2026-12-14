//! Agent assembly: builtin tool construction, sandbox preparation, executor
//! registration and `LoopAgent` construction via `Arc::new_cyclic`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Weak};
use std::time::Instant;

use anyhow::{Context, Result};

use orno_core::agent::loop_agent::LoopHooks;
use orno_core::agent::{LoopAgent, LoopAgentConfig};
use orno_core::events::{EventSink, Redactor};
use orno_core::llm::LlmTransport;
use orno_core::node::agent::AgentExecutor;
use orno_core::node::shell::ShellExecutor;
use orno_core::node::{NodeExecutor, NodeRegistry};
use orno_core::pipeline::{CallbackToolSpec, CommandSpec, PipelineSpec};
use orno_core::sandbox::{self, Bwrap, SandboxBackend};
use orno_core::tool::{
    CallbackHub, SubagentHandler, ToolHandler, builtin_handlers, callback_tool_handlers,
    command_tool_handlers,
};

/// Inputs for [`assemble_builtin_tools`], grouped under the four-parameter threshold.
pub(super) struct ToolAssembly<'a> {
    pub redactor: &'a Arc<Redactor>,
    /// The run's `--stderr-tail-bytes`: caps `SetState` excerpts and `cmd.*` failure tails.
    pub body_excerpt_max_bytes: usize,
    pub mcp_tools: Vec<Arc<dyn ToolHandler>>,
    pub sandbox_backend: Option<Arc<dyn SandboxBackend>>,
    pub commands: &'a BTreeMap<String, CommandSpec>,
    /// The run's shell executor, shared with `ctx.cmd` so command tools get the same caps.
    pub shell: &'a ShellExecutor,
    pub callback_tools: &'a BTreeMap<String, CallbackToolSpec>,
    /// The SDK session's hub; `None` outside an SDK session, where no callback tool is built.
    pub callbacks: Option<&'a Arc<CallbackHub>>,
}

/// Construct the built-in tool vector (`orno_core::tool::BUILTIN_TOOLS`),
/// then the per-MCP-server tool handlers already produced by
/// `spawn_mcp_servers`, then one `cmd.<name>` handler per command with a
/// `tool` block, then one `callback.<name>` handler per callback tool.
/// `LoopAgent` gates each call against the per-agent
/// `AgentPolicy.allowed_tools` list, so an agent that does not opt into a
/// handler cannot reach it: this vector is the availability ceiling, not
/// the default. `SetState` shares the run-level redactor so secret leaves
/// are scrubbed before state reaches the wire.
pub(super) fn assemble_builtin_tools(args: ToolAssembly<'_>) -> Result<Vec<Arc<dyn ToolHandler>>> {
    let ToolAssembly {
        redactor,
        body_excerpt_max_bytes,
        mcp_tools,
        sandbox_backend,
        commands,
        shell,
        callback_tools,
        callbacks,
    } = args;
    let mut tools = builtin_handlers(redactor, body_excerpt_max_bytes, sandbox_backend);
    tools.extend(mcp_tools);
    tools.extend(
        command_tool_handlers(commands, shell, body_excerpt_max_bytes)
            .context("building the `cmd.<name>` tools")?,
    );
    if let Some(hub) = callbacks {
        tools.extend(callback_tool_handlers(callback_tools, hub));
    }
    Ok(tools)
}

/// Resolve every sandbox of a pipeline against the working directory, as
/// `roots` and command paths are, and locate `bwrap`. `None` when the spec
/// declares no sandbox.
pub(super) fn prepare_sandboxes(
    spec: &mut PipelineSpec,
) -> Result<Option<Arc<dyn SandboxBackend>>> {
    sandbox::prepare(spec.sandbox_sites(), Path::new("."), Bwrap::locate)
        .context("the run needs a sandbox it cannot set up")
}

/// The executors of `ctx.worktree` and `ctx.merge`, present with a `git` block.
pub(crate) struct GitExecutors {
    pub(crate) worktree: Arc<dyn NodeExecutor>,
    pub(crate) merge: Arc<dyn NodeExecutor>,
}

/// The executors a run dispatches through: `shell`, the agent loop and, with
/// a `git` block, the worktree and merge executors.
pub(crate) fn build_registry(
    agent: AgentExecutor,
    shell: Arc<dyn NodeExecutor>,
    git: Option<GitExecutors>,
) -> Arc<NodeRegistry> {
    let mut registry = NodeRegistry::new();
    registry.register("shell", shell);
    if let Some(GitExecutors { worktree, merge }) = git {
        registry.register("worktree", worktree);
        registry.register("merge", merge);
    }
    registry.register("agent", Arc::new(agent));
    Arc::new(registry)
}

/// Inputs for [`build_agent_executor`]. Grouped to keep the call site
/// under the four-parameter threshold (CLAUDE.md convention).
pub(crate) struct BuildLoopAgentArgs<'a> {
    pub transport: Arc<dyn LlmTransport>,
    pub builtin_tools: Vec<Arc<dyn ToolHandler>>,
    pub spec: &'a PipelineSpec,
    pub sink: Arc<dyn EventSink>,
    pub redactor: Arc<Redactor>,
    pub body_excerpt_max_bytes: usize,
    /// The run's wall-clock end; LLM retry waits that would reach it are not taken.
    pub run_deadline: Option<Instant>,
    pub hooks: Option<Arc<dyn LoopHooks>>,
}

/// Build the `LoopAgent` inside `Arc::new_cyclic` so each
/// `SubagentHandler` can hold a `Weak<LoopAgent>` back-pointer into
/// the same agent its tool vector lives on. A plain `Arc` would
/// complete a cycle (`LoopAgent` → tools → `SubagentHandler` →
/// `LoopAgent`) and leak the agent forever; the `Weak` form breaks
/// the cycle while keeping dispatch O(1) on the hot path.
///
/// One handler per entry in `agents`: the declared form
/// `subagent.<name>` is the same string the parent's `allowed_tools`
/// references, so registration key = handler name = allowlist entry.
pub(crate) fn build_agent_executor(args: BuildLoopAgentArgs<'_>) -> AgentExecutor {
    let BuildLoopAgentArgs {
        transport,
        builtin_tools,
        spec,
        sink,
        redactor,
        body_excerpt_max_bytes,
        run_deadline,
        hooks,
    } = args;
    let middleware: BTreeMap<_, _> = spec
        .agents
        .iter()
        .map(|(name, config)| {
            let resolved = spec.middleware.resolve(Some(&config.middleware));
            (name.clone(), Arc::new(resolved))
        })
        .collect();
    let loop_agent = Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let mut tools = builtin_tools;
        for (name, cfg) in &spec.agents {
            let mut handler = SubagentHandler::new(
                format!("subagent.{name}"),
                name.clone(),
                cfg.clone(),
                weak.clone(),
                sink.clone(),
            )
            .with_middleware(Arc::clone(&middleware[name]))
            .with_retry(spec.resolved_retry(name));
            if let Some(deadline) = run_deadline {
                handler = handler.with_run_deadline(deadline);
            }
            tools.push(Arc::new(handler));
        }
        let agent = LoopAgent::new(LoopAgentConfig {
            transport,
            sink,
            redactor,
            body_excerpt_max_bytes,
            tools,
        });
        match hooks {
            Some(hooks) => agent.with_hooks(hooks),
            None => agent,
        }
    });
    let retry = spec
        .agents
        .keys()
        .map(|name| (name.clone(), spec.resolved_retry(name)))
        .collect();
    let executor = AgentExecutor::from_agent(loop_agent)
        .with_middleware(middleware)
        .with_retry(retry);
    match run_deadline {
        Some(deadline) => executor.with_run_deadline(deadline),
        None => executor,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    use async_trait::async_trait;
    use orno_core::error::LlmError;
    use orno_core::events::InMemorySink;
    use orno_core::llm::{LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatToolCall};
    use orno_core::node::shell::ShellExecutor;
    use orno_core::node::{AgentNodeRequest, NodeRequest};
    use orno_core::pipeline::RetryPolicy;
    use serde_json::{Value, json};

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
            mcp_tools: Vec::new(),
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
}
