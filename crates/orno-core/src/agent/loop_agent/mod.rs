//! `LoopAgent`, the iteration-loop implementation of [`crate::agent::Agent`].
//!
//! Enforces strictness dimensions in one loop: effect and tool-error denials
//! feed back to the model as tool-result strings, while transport failures
//! emit `LlmRequestFailed` paired with `LlmRequestStarted`.

mod compaction;
mod guard;
mod history;
mod hooks;
pub(crate) mod policy;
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
use guard::PrivacyGuard;

/// Default body excerpt cap mirroring `RunnerConfig::default().max_output_bytes`
/// so standalone agents and runner-driven agents truncate identically.
const DEFAULT_BODY_EXCERPT_BYTES: usize = 2048;

/// Configuration bundle for [`LoopAgent`].
pub struct LoopAgentConfig {
    pub transport: Arc<dyn LlmTransport>,
    pub sink: Arc<dyn EventSink>,
    /// Redacts secret values out of prompts, responses, and tool excerpts.
    pub redactor: Arc<Redactor>,
    /// Byte cap for error body excerpts and wire event excerpt fields.
    pub body_excerpt_max_bytes: usize,
    /// Handlers for tools the agent may invoke; an empty list disables tool calls.
    pub tools: Vec<Arc<dyn ToolHandler>>,
}

pub struct LoopAgent {
    config: LoopAgentConfig,
    guard: PrivacyGuard,
    resolver: Arc<dyn HostResolver>,
    hooks: Arc<dyn LoopHooks>,
    stages: MiddlewarePipeline,
}

impl LoopAgent {
    #[must_use]
    pub fn new(config: LoopAgentConfig) -> Self {
        let guard = PrivacyGuard::new(Arc::clone(&config.redactor));
        Self {
            config,
            guard,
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

    /// Convenience constructor using the default excerpt cap and a no-op redactor.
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

    /// Redact and head-truncate text for event excerpt fields because prompts
    /// lead with instructions and responses lead with answers.
    fn excerpt_for_wire(&self, s: &str) -> String {
        self.config
            .redactor
            .redact_bounded(s, self.config.body_excerpt_max_bytes, Keep::Head)
    }

    /// Locate a registered handler by its declared tool name.
    fn find_handler(&self, tool_name: &str) -> Option<&Arc<dyn ToolHandler>> {
        self.config.tools.iter().find(|h| h.name() == tool_name)
    }
}

pub(crate) use crate::llm::wire::check_tool_alias;
pub use crate::llm::wire::wire_name;

#[cfg(test)]
mod tests;
