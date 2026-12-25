//! `LoopAgent`, the iteration-loop implementation of [`crate::agent::Agent`].
//!
//! It enforces the five strictness dimensions in one loop. Effect and
//! tool-error denials feed back to the model as tool-result strings; a
//! transport failure emits a typed `LlmRequestFailed` next to the
//! dangling `LlmRequestStarted`.
//!
//! Entries named `subagent.<child>` in `allowed_tools` map to
//! [`crate::tool::SubagentHandler`]s holding a `Weak<LoopAgent>`. Depth is
//! gated here, before any child loop starts. Dotted declared names become
//! `subagent_<child>` on the wire because some providers reject dots in
//! `function.name`, and are mapped back when routing a tool call.
//!
//! `mod.rs` owns the struct and constructors, `privacy.rs` and `messages.rs`
//! provider-request and message privacy protection, `policy/` the effect gate
//! and parse retry, `run.rs` the loop, `turns/` the seeded history and
//! transcript, `compaction/` history overflow, and `hooks.rs` the embedder hooks.

mod compaction;
mod history;
mod hooks;
mod messages;
pub(crate) mod policy;
mod privacy;
mod run;
mod turns;

pub use hooks::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks, NoopHooks};

use std::sync::Arc;

use crate::events::redactor::Keep;
use crate::events::{EventSink, Redactor};
use crate::llm::LlmTransport;
use crate::middleware::MiddlewareStage;
use crate::middleware::pipeline::MiddlewarePipeline;
use crate::tool::ToolHandler;
use crate::tool::net_guard::{HostResolver, SystemResolver};

/// Default cap on the body excerpt captured into `LlmFailure::ApiError`
/// when the agent was constructed without a caller-supplied bound.
/// Mirrors `RunnerConfig::default().max_output_bytes` so an embedder
/// that builds the agent in isolation gets the same truncation policy
/// the CLI threads through.
const DEFAULT_BODY_EXCERPT_BYTES: usize = 2048;

/// Configuration bundle for [`LoopAgent`]. Keeps the constructor below
/// the four-parameter threshold per the project's config-struct
/// convention (CLAUDE.md). Fields are `pub` so embedders can construct
/// the struct with standard field-init syntax.
pub struct LoopAgentConfig {
    pub transport: Arc<dyn LlmTransport>,
    pub sink: Arc<dyn EventSink>,
    /// Redacts secret values out of prompt, response, and tool
    /// excerpts before they reach the wire.
    pub redactor: Arc<Redactor>,
    /// Cap for body excerpts captured into `LlmFailure::ApiError` and
    /// the `prompt_excerpt` / `system_excerpt` / `content_excerpt` /
    /// tool-call excerpt fields. Shared with the runner's
    /// `max_output_bytes` so every truncated field looks alike to log
    /// readers.
    pub body_excerpt_max_bytes: usize,
    /// Handlers for tools the agent is allowed to invoke. An empty
    /// vector means the agent can only converse — it will receive no
    /// tool definitions and any tool-call turn from the model will
    /// route through [`crate::error::AgentError::UnknownToolCalled`] since every
    /// name validates against this set.
    pub tools: Vec<Arc<dyn ToolHandler>>,
}

pub struct LoopAgent {
    config: LoopAgentConfig,
    resolver: Arc<dyn HostResolver>,
    hooks: Arc<dyn LoopHooks>,
    stages: MiddlewarePipeline,
}

impl LoopAgent {
    #[must_use]
    pub fn new(config: LoopAgentConfig) -> Self {
        Self {
            config,
            resolver: Arc::new(SystemResolver),
            hooks: Arc::new(NoopHooks),
            stages: MiddlewarePipeline::default(),
        }
    }

    /// Attach embedder hooks; subagent loops driven by this agent share them.
    #[must_use]
    pub fn with_hooks(mut self, hooks: Arc<dyn LoopHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Add a middleware stage after those already added; subagent loops driven by this agent
    /// run it too. Built-in privacy checks what it adds to requests and replies.
    #[must_use]
    pub fn with_middleware_stage(mut self, stage: Arc<dyn MiddlewareStage>) -> Self {
        self.stages.push(stage);
        self
    }

    /// Swap the DNS used by the network policy gate for a fake.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_resolver(mut self, resolver: Arc<dyn HostResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    /// Convenience constructor for embedders and tests that do not
    /// thread an `RunnerConfig` or a live secret map through. Picks
    /// the same default the runner ships with for the body cap and a
    /// no-op redactor; the wire format stays consistent across
    /// construction sites, and a test without secrets pays no
    /// redaction cost (`Redactor::is_noop() == true`).
    #[must_use]
    pub fn with_defaults(transport: Arc<dyn LlmTransport>, sink: Arc<dyn EventSink>) -> Self {
        Self::new(LoopAgentConfig {
            transport,
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: DEFAULT_BODY_EXCERPT_BYTES,
            tools: Vec::new(),
        })
    }

    /// Redact + head-truncate a user-visible string for emission into
    /// an excerpt field on an event envelope. Head truncation because
    /// prompts lead with the instruction and responses lead with the
    /// answer.
    fn excerpt_for_wire(&self, s: &str) -> String {
        self.config
            .redactor
            .redact_bounded(s, self.config.body_excerpt_max_bytes, Keep::Head)
    }

    /// Locate the handler for a tool by its declared name. Returns
    /// `None` only when the name slipped past the `allowed_tools`
    /// cross-check — treated as `AgentError::UnknownToolCalled` at the
    /// call site.
    fn find_handler(&self, tool_name: &str) -> Option<&Arc<dyn ToolHandler>> {
        self.config.tools.iter().find(|h| h.name() == tool_name)
    }
}

pub(crate) use crate::llm::wire::check_tool_alias;
pub use crate::llm::wire::wire_name;

#[cfg(test)]
mod tests;
