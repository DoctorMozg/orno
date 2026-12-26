//! Validates and assembles a managed script run and owns its shutdown boundary.

mod assembly;
mod preflight;
mod prepared;
mod recording;
mod start;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use globset::GlobSet;
use serde_json::Value;
use tokio::time::Instant;

use crate::agent::loop_agent::LoopHooks;
use crate::events::{EventSink, Redactor};
use crate::llm::{LlmTransport, ProviderDescriptor};
use crate::node::{NodeExecutor, NodeRegistry, WorkspaceProvider};
use crate::pipeline::{PipelineSpec, ValidationOptions};
use crate::sandbox::SandboxBackend;
use crate::tool::{CallbackHub, ToolHandler};

use super::script_run::InterruptStage;
use super::{RunnerConfig, ScriptRunOutcome, ScriptTape};
#[cfg(feature = "mcp")]
pub(super) use assembly::{BuildLoopAgentArgs, build_agent_executor};
pub use prepared::PreparedRun;

/// Lifecycle hooks for [`PreparedRun::run_with_drain`].
pub struct ManagedHooks<B, S, St, Bt> {
    pub before_run_started: B,
    pub start: S,
    pub stop: St,
    pub before_terminal: Bt,
}

/// Preflight or startup refused a managed run.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RunPreparationError {
    /// Invalid configuration or an unavailable runtime capability.
    #[error("{message}")]
    Setup { message: String },
    /// Startup was cancelled after draining any sessions already opened.
    #[error("run startup cancelled")]
    Cancelled {
        recording_error: Option<RunRecordingError>,
    },
    /// A referenced MCP server failed before the script started.
    #[cfg(feature = "mcp")]
    #[error("{message}")]
    Mcp {
        server: String,
        reason: String,
        message: String,
    },
}

impl RunPreparationError {
    pub(super) fn setup(redactor: &Redactor, message: impl std::fmt::Display) -> Self {
        Self::Setup {
            message: redactor.redact(&message.to_string()).into_owned(),
        }
    }
}

/// The terminal recording could not be made durable.
#[derive(Debug, thiserror::Error)]
#[error("finishing the recording: {message}")]
pub struct RunRecordingError {
    message: String,
}

/// Outcome committed after managed drain.
#[derive(Debug)]
pub struct RunCompletion {
    /// Whether a start and terminal envelope were published.
    pub started: bool,
    /// The outcome committed for this run.
    pub outcome: ScriptRunOutcome,
    /// The stage of the first cancellation received before commitment.
    pub interrupt_stage: Option<InterruptStage>,
    /// The redacted recording error, if terminal synchronization failed.
    pub recording_error: Option<RunRecordingError>,
}

/// Validates a declaration and assembles its executors against an explicit sink and redactor.
pub struct RunBuilder {
    plan: PipelineSpec,
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    config: RunnerConfig,
    transport: Option<Arc<dyn LlmTransport>>,
    callbacks: Option<Arc<CallbackHub>>,
    hooks: Option<Arc<dyn LoopHooks>>,
    tools: Vec<Arc<dyn ToolHandler>>,
    validation: ValidationOptions,
    registry: NodeRegistry,
    base_dir: PathBuf,
}

impl RunBuilder {
    /// Configure a run with the standard built-in handlers and default transport.
    #[must_use]
    pub fn new(plan: PipelineSpec, sink: Arc<dyn EventSink>, redactor: Arc<Redactor>) -> Self {
        Self {
            plan,
            sink,
            redactor,
            config: RunnerConfig::default(),
            transport: None,
            callbacks: None,
            hooks: None,
            tools: Vec::new(),
            validation: ValidationOptions::default(),
            registry: NodeRegistry::new(),
            base_dir: PathBuf::from("."),
        }
    }

    /// Set scheduler concurrency and output limits.
    #[must_use]
    pub fn with_config(mut self, config: RunnerConfig) -> Self {
        self.config = config;
        self
    }

    /// Use an injected LLM transport.
    #[must_use]
    pub fn with_transport(mut self, transport: Arc<dyn LlmTransport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Admit a provider served by the injected transport.
    #[must_use]
    pub fn with_provider(mut self, provider: ProviderDescriptor) -> Self {
        self.validation = self.validation.with_provider(provider);
        self
    }

    /// Install a custom handler and validate its declared capabilities.
    #[must_use]
    pub fn with_tool(mut self, handler: Arc<dyn ToolHandler>) -> Self {
        self.validation = self.validation.with_tool(handler.descriptor());
        self.tools.push(handler);
        self
    }

    /// Install the callback hub for the plan's declared host tools.
    #[must_use]
    pub fn with_callbacks(mut self, callbacks: Option<Arc<CallbackHub>>) -> Self {
        self.callbacks = callbacks;
        self
    }

    /// Install optional agent loop hooks at every recursion depth.
    #[must_use]
    pub fn with_hooks(mut self, hooks: Option<Arc<dyn LoopHooks>>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Resolve sandbox roots and the Git repository relative to this directory.
    #[must_use]
    pub fn with_base_dir(mut self, base_dir: impl Into<PathBuf>) -> Self {
        self.base_dir = base_dir.into();
        self
    }

    /// Install a custom executor callable by an external script.
    ///
    /// # Errors
    /// Returns an error for a reserved, malformed or duplicate name.
    pub fn register_custom(
        &mut self,
        name: &str,
        executor: Arc<dyn NodeExecutor>,
    ) -> Result<(), crate::error::NodeError> {
        self.registry.register_custom(name, executor)
    }

    /// Supply a workspace provider to a plan without managed Git.
    pub fn register_workspace_provider(&mut self, provider: Arc<dyn WorkspaceProvider>) {
        self.registry.register_workspace_provider(provider);
    }
}

/// Run-specific bindings, including the deterministic clock and optional tape.
pub struct RunBindings {
    /// Identifier shared by the runtime, sinks and tape header.
    pub run_id: String,
    /// Values passed to `run(ctx)`.
    pub env: BTreeMap<String, String>,
    /// Deterministic value for the script's clock.
    pub clock_ms: f64,
    /// Budget start, including MCP startup.
    pub started_at: Instant,
    /// The optional recorder and replay prefix.
    pub tape: ScriptTape,
}

/// A validated run before sessions or script execution begin.
pub struct RunPreparation {
    spec: PipelineSpec,
    plan_value: Value,
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    config: RunnerConfig,
    transport: Arc<dyn LlmTransport>,
    callbacks: Option<Arc<CallbackHub>>,
    hooks: Option<Arc<dyn LoopHooks>>,
    tools: Vec<Arc<dyn ToolHandler>>,
    registry: NodeRegistry,
    sandbox: Option<Arc<dyn SandboxBackend>>,
    repo: Option<PathBuf>,
    merge_matcher: Option<GlobSet>,
}

#[cfg(test)]
mod tests;
