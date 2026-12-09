//! Agent assembly: builtin tool construction, sandbox preparation, executor
//! registration and `LoopAgent` construction via `Arc::new_cyclic`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Weak};

use anyhow::{Context, Result};

use orno_core::agent::{LoopAgent, LoopAgentConfig};
use orno_core::events::{EventSink, Redactor};
use orno_core::llm::LlmTransport;
use orno_core::node::agent::AgentExecutor;
use orno_core::node::{NodeExecutor, NodeRegistry};
use orno_core::pipeline::PipelineSpec;
use orno_core::sandbox::{self, Bwrap};
use orno_core::tool::{SubagentHandler, ToolHandler, builtin_handlers};

/// Construct the built-in tool vector (`orno_core::tool::BUILTIN_TOOLS`)
/// and append the per-MCP-server tool handlers already produced by
/// `spawn_mcp_servers`. `LoopAgent` gates each call against the
/// per-agent `AgentPolicy.allowed_tools` list, so an agent that does
/// not opt into a handler cannot reach it: this vector is the
/// availability ceiling, not the default. `SetState` shares
/// the run-level redactor so secret leaves are scrubbed before
/// state reaches the wire.
pub(super) fn assemble_builtin_tools(
    redactor: &Arc<Redactor>,
    body_excerpt_max_bytes: usize,
    mcp_tools: Vec<Arc<dyn ToolHandler>>,
    bwrap: Option<Arc<Bwrap>>,
) -> Vec<Arc<dyn ToolHandler>> {
    let mut tools = builtin_handlers(redactor, body_excerpt_max_bytes, bwrap);
    tools.extend(mcp_tools);
    tools
}

/// Resolve every sandbox of a pipeline against the working directory, as
/// `roots` and command paths are, and locate `bwrap`. `None` when the spec
/// declares no sandbox.
pub(super) fn prepare_sandboxes(spec: &mut PipelineSpec) -> Result<Option<Arc<Bwrap>>> {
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
            tools.push(Arc::new(
                SubagentHandler::new(
                    format!("subagent.{name}"),
                    name.clone(),
                    cfg.clone(),
                    weak.clone(),
                    sink.clone(),
                )
                .with_middleware(Arc::clone(&middleware[name])),
            ));
        }
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink,
            redactor,
            body_excerpt_max_bytes,
            spill: Some(std::env::temp_dir()),
            tools,
        })
    });
    AgentExecutor::from_agent(loop_agent).with_middleware(middleware)
}
