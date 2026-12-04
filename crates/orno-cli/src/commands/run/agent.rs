//! Agent and engine assembly: builtin tool construction, tool-tape
//! wrapping, `LoopAgent` construction via `Arc::new_cyclic`, and
//! `Engine` registration.

use std::sync::{Arc, Weak};

use anyhow::{Context, Result};

use orno_core::agent::{Agent, LoopAgent, LoopAgentConfig};
use orno_core::events::{EventSink, Redactor};
use orno_core::execution::Engine;
use orno_core::execution::EngineConfig;
use orno_core::llm::LlmTransport;
use orno_core::node::agent::AgentExecutor;
use orno_core::node::{NodeExecutor, NodeRegistry};
use orno_core::pipeline::Pipeline;
use orno_core::pipeline::template::TemplateEngine;
use orno_core::tool::{
    RecordingToolHandler, ReplayToolHandler, SubagentHandler, ToolHandler, ToolTapeEntry,
    builtin_handlers,
};
use orno_core::util::{TapeFile, TapeIndex, read_tape};

use super::{RunFlags, ToolTapePair};

/// Construct the built-in tool vector (`orno_core::tool::BUILTIN_TOOLS`)
/// and append the per-MCP-server tool handlers already produced by
/// `spawn_mcp_servers`. `LoopAgent` gates each call against the
/// per-agent `AgentPolicy.allowed_tools` list, so an agent that does
/// not opt into a handler cannot reach it: this vector is the
/// availability ceiling, not the default. `SetState` shares
/// the run-level redactor so `secrets.*` leaves are scrubbed before
/// state reaches the wire.
pub(super) fn assemble_builtin_tools(
    redactor: &Arc<Redactor>,
    body_excerpt_max_bytes: usize,
    mcp_tools: Vec<Arc<dyn ToolHandler>>,
) -> Vec<Arc<dyn ToolHandler>> {
    let mut tools = builtin_handlers(redactor, body_excerpt_max_bytes);
    tools.extend(mcp_tools);
    tools
}

/// Wire the `shell` executor and the agent executor into an [`Engine`].
/// Replay passes a refusing shell executor, `run` a real one.
pub(crate) fn build_engine(
    sink: Arc<dyn EventSink>,
    loop_agent: Arc<LoopAgent>,
    shell: Arc<dyn NodeExecutor>,
    engine_config: EngineConfig,
) -> Engine {
    let mut registry = NodeRegistry::new();
    registry.register("shell", shell);
    let agent: Arc<dyn Agent> = loop_agent;
    registry.register("agent", Arc::new(AgentExecutor::from_agent(agent)));
    let registry = Arc::new(registry);
    let templates = Arc::new(TemplateEngine::new());
    Engine::new(sink, registry, templates, engine_config)
}

/// Tool tape opened before any MCP server spawns, so a conflicting record
/// path or a corrupt replay tape fails the run before side effects start.
pub(super) enum ToolTapeSource {
    None,
    Record(Arc<TapeFile>),
    Replay(Vec<ToolTapeEntry>),
}

/// Create the `--record-tool-tape` file or read and validate the
/// `--replay-tool-tape` entries. The two flags are mutually exclusive at
/// the CLI layer.
pub(super) fn open_tool_tape(flags: &RunFlags) -> Result<ToolTapeSource> {
    if let Some(path) = &flags.record_tool_tape {
        let tape = TapeFile::create(path)
            .with_context(|| format!("creating tool tape `{}`", path.display()))?;
        Ok(ToolTapeSource::Record(Arc::new(tape)))
    } else if let Some(path) = &flags.replay_tool_tape {
        let entries: Vec<ToolTapeEntry> =
            read_tape(path).with_context(|| format!("loading tool tape `{}`", path.display()))?;
        TapeIndex::new(entries.iter().map(|e| (e.key.clone(), e.seq, ())))
            .with_context(|| format!("indexing tool tape `{}`", path.display()))?;
        Ok(ToolTapeSource::Replay(entries))
    } else {
        Ok(ToolTapeSource::None)
    }
}

/// Wrap every handler in `tools` for record/replay per `source`. Returns
/// the (possibly wrapped) handler vector and the shared record tape that
/// the run path flushes after the engine returns.
pub(super) fn wrap_tool_tape(
    tools: Vec<Arc<dyn ToolHandler>>,
    source: ToolTapeSource,
    redactor: &Arc<Redactor>,
) -> Result<ToolTapePair> {
    match source {
        ToolTapeSource::None => Ok((tools, None)),
        ToolTapeSource::Record(shared) => {
            let wrapped: Vec<Arc<dyn ToolHandler>> = tools
                .into_iter()
                .map(|h| {
                    Arc::new(RecordingToolHandler::with_shared_tape(
                        h,
                        shared.clone(),
                        redactor.clone(),
                    )) as Arc<dyn ToolHandler>
                })
                .collect();
            Ok((wrapped, Some(shared)))
        },
        ToolTapeSource::Replay(entries) => {
            let mut replay_tools = Vec::with_capacity(tools.len());
            for h in tools {
                let name = h.name().to_string();
                let replay = ReplayToolHandler::from_entries(h, entries.clone())
                    .with_context(|| format!("loading tool tape for handler `{name}`"))?;
                replay_tools.push(Arc::new(replay) as Arc<dyn ToolHandler>);
            }
            Ok((replay_tools, None))
        },
    }
}

/// Inputs for [`build_loop_agent`]. Grouped to keep the call site
/// under the four-parameter threshold (CLAUDE.md convention).
pub(crate) struct BuildLoopAgentArgs<'a> {
    pub transport: Arc<dyn LlmTransport>,
    pub builtin_tools: Vec<Arc<dyn ToolHandler>>,
    pub pipeline: &'a Pipeline,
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
/// One handler per entry in `pipeline.agents`: the YAML form
/// `subagent.<name>` is the same string the parent's `allowed_tools`
/// references, so registration key = handler name = allowlist entry.
pub(crate) fn build_loop_agent(args: BuildLoopAgentArgs<'_>) -> Arc<LoopAgent> {
    let BuildLoopAgentArgs {
        transport,
        builtin_tools,
        pipeline,
        sink,
        redactor,
        body_excerpt_max_bytes,
    } = args;
    Arc::new_cyclic(|weak: &Weak<LoopAgent>| {
        let mut tools = builtin_tools;
        for (name, cfg) in &pipeline.agents {
            tools.push(Arc::new(SubagentHandler::new(
                format!("subagent.{name}"),
                name.clone(),
                cfg.clone(),
                weak.clone(),
                sink.clone(),
            )));
        }
        LoopAgent::new(LoopAgentConfig {
            transport,
            sink,
            redactor,
            body_excerpt_max_bytes,
            tools,
        })
    })
}
