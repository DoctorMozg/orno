//! Built-in tool vector assembly and cyclic `LoopAgent` / `SubagentHandler` wiring.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use crate::agent::loop_agent::LoopHooks;
use crate::agent::{LoopAgent, LoopAgentConfig};
use crate::events::{EventSink, Redactor};
use crate::llm::LlmTransport;
use crate::node::{AgentExecutor, ShellExecutor};
use crate::pipeline::{CallbackToolSpec, CommandSpec, PipelineSpec};
use crate::sandbox::SandboxBackend;
use crate::tool::{
    CallbackHub, SubagentHandler, ToolHandler, builtin_handlers, callback_tool_handlers,
    command_tool_handlers,
};

/// Inputs for [`assemble_builtin_tools`], grouped under the four-parameter threshold.
pub(super) struct ToolAssembly<'a> {
    pub redactor: &'a Arc<Redactor>,
    /// The run's `--stderr-tail-bytes`: caps `SetState` excerpts and `cmd.*` failure tails.
    pub body_excerpt_max_bytes: usize,
    pub sandbox_backend: Option<Arc<dyn SandboxBackend>>,
    pub commands: &'a BTreeMap<String, CommandSpec>,
    /// The run's shell executor, shared with `ctx.cmd` so command tools get the same caps.
    pub shell: &'a ShellExecutor,
    pub callback_tools: &'a BTreeMap<String, CallbackToolSpec>,
    /// The SDK session's hub; `None` outside an SDK session, where no callback tool is built.
    pub callbacks: Option<&'a Arc<CallbackHub>>,
}

/// Construct the built-in tool vector (`crate::tool::BUILTIN_TOOLS`),
/// then one `cmd.<name>` handler per command with a
/// `tool` block, then one `callback.<name>` handler per callback tool.
/// `LoopAgent` gates each call against the per-agent
/// `AgentPolicy.allowed_tools` list, so an agent that does not opt into a
/// handler cannot reach it: this vector is the availability ceiling, not
/// the default. `SetState` shares the run-level redactor so secret leaves
/// are scrubbed before state reaches the wire.
pub(super) fn assemble_builtin_tools(
    args: ToolAssembly<'_>,
) -> Result<Vec<Arc<dyn ToolHandler>>, crate::error::PipelineError> {
    let ToolAssembly {
        redactor,
        body_excerpt_max_bytes,
        sandbox_backend,
        commands,
        shell,
        callback_tools,
        callbacks,
    } = args;
    let mut tools = builtin_handlers(redactor, body_excerpt_max_bytes, sandbox_backend);
    tools.extend(command_tool_handlers(
        commands,
        shell,
        body_excerpt_max_bytes,
    )?);
    if let Some(hub) = callbacks {
        tools.extend(callback_tool_handlers(callback_tools, hub));
    }
    Ok(tools)
}

/// Inputs for [`build_agent_executor`]. Grouped to keep the call site
/// under the four-parameter threshold (CLAUDE.md convention).
pub(in crate::execution) struct BuildLoopAgentArgs<'a> {
    pub(in crate::execution) transport: Arc<dyn LlmTransport>,
    pub(in crate::execution) builtin_tools: Vec<Arc<dyn ToolHandler>>,
    pub(in crate::execution) spec: &'a PipelineSpec,
    pub(in crate::execution) sink: Arc<dyn EventSink>,
    pub(in crate::execution) redactor: Arc<Redactor>,
    pub(in crate::execution) body_excerpt_max_bytes: usize,
    /// The run's wall-clock end; LLM retry waits that would reach it are not taken.
    pub(in crate::execution) run_deadline: Option<std::time::Instant>,
    pub(in crate::execution) hooks: Option<Arc<dyn LoopHooks>>,
}

/// Build the `LoopAgent` inside `Arc::new_cyclic` so each
/// `SubagentHandler` can hold a `Weak<dyn Agent>` back-pointer into
/// the same agent its tool vector lives on. A plain `Arc` would
/// complete a cycle (`LoopAgent` → tools → `SubagentHandler` →
/// `LoopAgent`) and leak the agent forever; the `Weak` form breaks
/// the cycle while keeping dispatch O(1) on the hot path.
///
/// One handler per entry in `agents`: the declared form
/// `subagent.<name>` is the same string the parent's `allowed_tools`
/// references, so registration key = handler name = allowlist entry.
pub(in crate::execution) fn build_agent_executor(args: BuildLoopAgentArgs<'_>) -> AgentExecutor {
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
        .keys()
        .map(|name| {
            let resolved = spec.resolved_middleware(name).expect("agent is declared");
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
