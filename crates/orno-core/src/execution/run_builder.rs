//! Validates and assembles a managed script run and owns its shutdown boundary.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;
use tracing::instrument;

use crate::agent::loop_agent::LoopHooks;
use crate::agent::{CancelSignal, LoopAgent, LoopAgentConfig};
use crate::error::ScriptError;
use crate::events::{EventSink, GitEventSink, Redactor, RunFailure};
use crate::llm::{GenAiTransport, LlmTransport, ProviderDescriptor};
#[cfg(feature = "mcp")]
use crate::mcp::{McpSessionConfig, McpSessionPool, McpSessionStartError};
use crate::node::{
    AgentExecutor, MergeDeps, MergeExecutor, NodeExecutor, NodeRegistry, ShellExecutor,
    WorkspaceProvider, WorktreeExecutor,
};
use crate::pipeline::checks::check_endpoint;
use crate::pipeline::{CallbackToolSpec, CommandSpec, PipelineSpec, ValidationOptions};
use crate::sandbox::SandboxBackend;
use crate::script::{RunParams, ScriptRun, ScriptVm};
use crate::tool::{
    CallbackHub, SubagentHandler, ToolHandler, builtin_handlers, callback_tool_handlers,
    command_tool_handlers,
};

use super::script_run::{DeferredRun, InterruptStage, QueuedCall};
use super::{
    RunnerConfig, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape, TapeRecorder,
};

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

    /// Resolve secrets and check setup before opening a recording or starting MCP.
    ///
    /// # Errors
    /// Returns a redacted preparation error if configuration cannot be used.
    pub fn preflight(
        self,
        secrets: &BTreeMap<String, String>,
    ) -> Result<RunPreparation, RunPreparationError> {
        let redactor = &self.redactor;
        for value in Redactor::pipeline_values(&self.plan, secrets, |name| std::env::var(name).ok())
        {
            redactor.register(&value);
        }
        let setup = |message: String| RunPreparationError::Setup {
            message: redactor.redact(&message).into_owned(),
        };
        let host_workspace = self.registry.workspace_provider().is_some();
        if host_workspace && self.plan.git.is_some() {
            return Err(setup(
                "managed Git cannot be combined with a host workspace provider".to_owned(),
            ));
        }
        let plan_value = self
            .plan
            .to_plan_value()
            .map_err(|error| setup(error.to_string()))?;
        let repo = self
            .plan
            .git
            .as_ref()
            .map(|git| git.check_repo(&self.base_dir))
            .transpose();
        let options = self.validation_options(
            host_workspace,
            repo.as_ref().ok().and_then(Option::as_deref),
        );
        let mut spec = self.resolve_spec(secrets, &options)?;
        let sandbox = prepare_sandboxes(&mut spec, &self.base_dir)
            .map_err(|error| setup(format!("the run needs a sandbox it cannot set up: {error}")))?;
        // Keep sandbox setup diagnostics ahead of a missing repository.
        let repo = repo.map_err(|error| {
            setup(format!(
                "the run needs a git repository it cannot find: {error}"
            ))
        })?;
        let transport = if let Some(transport) = self.transport {
            transport
        } else {
            let providers = spec.agents.values().map(|agent| agent.provider.as_str());
            Arc::new(
                GenAiTransport::from_providers(providers, secrets)
                    .map_err(|error| setup(format!("constructing LLM transport: {error}")))?,
            )
        };
        Ok(RunPreparation {
            spec,
            plan_value,
            sink: self.sink,
            redactor: self.redactor,
            config: self.config,
            transport,
            callbacks: self.callbacks,
            hooks: self.hooks,
            tools: self.tools,
            registry: self.registry,
            sandbox,
            repo,
        })
    }

    fn validation_options(&self, host_workspace: bool, repo: Option<&Path>) -> ValidationOptions {
        let options = self.validation.clone().with_masked_schema_errors();
        if self.plan.git.is_some() {
            options
                .with_git_only_workspaces()
                .with_workspace_paths(&self.base_dir, repo)
        } else if host_workspace {
            options
        } else {
            options.with_git_only_workspaces()
        }
    }

    fn resolve_spec(
        &self,
        secrets: &BTreeMap<String, String>,
        options: &ValidationOptions,
    ) -> Result<PipelineSpec, RunPreparationError> {
        let setup = |message: String| RunPreparationError::Setup {
            message: self.redactor.redact(&message).into_owned(),
        };
        self.plan
            .validate_with(options)
            .map_err(|error| setup(error.to_string()))?;
        let spec = self
            .plan
            .resolve_secrets(secrets)
            .map_err(|error| setup(format!("resolving secrets: {error}")))?;
        for value in spec.literal_credentials().into_values() {
            self.redactor.register(&value);
        }
        for (name, config) in &spec.agents {
            check_endpoint(name, config.base_url.as_deref(), &config.headers)
                .map_err(|error| setup(error.to_string()))?;
        }
        if !spec.callback_tools.is_empty() && self.callbacks.is_none() {
            return Err(setup("callback tools require a callback hub".to_owned()));
        }
        check_mcp_features(&spec).map_err(|message| setup(message.to_owned()))?;
        Ok(spec)
    }
}

fn check_mcp_features(spec: &PipelineSpec) -> Result<(), &'static str> {
    #[cfg(not(feature = "mcp"))]
    if !spec.referenced_mcp_servers().is_empty() {
        return Err("the run requires the `mcp` Cargo feature");
    }
    #[cfg(all(feature = "mcp", not(feature = "mcp-auth")))]
    {
        use crate::pipeline::{McpAuthConfig, McpServerConfig};

        for name in spec.referenced_mcp_servers() {
            if let Some(McpServerConfig::Http(config)) = spec.mcp_servers.get(name)
                && matches!(
                    config.auth,
                    Some(
                        McpAuthConfig::OauthClientSecret { .. }
                            | McpAuthConfig::OauthPrivateKeyJwt { .. }
                    )
                )
            {
                return Err("OAuth requires the `mcp-auth` Cargo feature");
            }
        }
    }
    #[cfg(feature = "mcp-auth")]
    let _ = spec;
    Ok(())
}

fn prepare_sandboxes(
    spec: &mut PipelineSpec,
    base: &Path,
) -> Result<Option<Arc<dyn SandboxBackend>>, crate::error::SandboxError> {
    #[cfg(feature = "sandbox")]
    return crate::sandbox::prepare(spec.sandbox_sites(), base, crate::sandbox::Bwrap::locate);
    #[cfg(not(feature = "sandbox"))]
    {
        let _ = base;
        if spec.sandbox_sites().next().is_some() {
            return Err(crate::error::SandboxError::FeatureDisabled);
        }
        Ok(None)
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
}

impl RunPreparation {
    /// Start referenced MCP servers and finalize the run's executors.
    ///
    /// # Errors
    /// On startup failure or cancellation, already-open sessions are drained.
    /// Use [`ScriptRunner::run_replay`] for strict offline replay.
    #[expect(
        clippy::too_many_lines,
        reason = "one fallible handoff from validated setup to a live run"
    )]
    #[instrument(skip_all, fields(pipeline.run_id = %bindings.run_id))]
    pub async fn start(
        mut self,
        bindings: RunBindings,
        cancelled: impl Future<Output = ()>,
    ) -> Result<PreparedRun, RunPreparationError> {
        let RunBindings {
            run_id,
            env,
            clock_ms,
            started_at,
            tape,
        } = bindings;
        if tape
            .replay
            .as_ref()
            .is_some_and(super::ReplayTape::is_offline)
        {
            return Err(RunPreparationError::Setup {
                message: "strict offline replay requires ScriptRunner::run_replay".to_owned(),
            });
        }
        let sink = self.capture_sink(&tape);
        self.install_executors(&sink)?;
        let body_excerpt_max_bytes = self.config.max_output_bytes;
        #[cfg(feature = "mcp")]
        let pool = {
            let config = McpSessionConfig {
                run_id: run_id.clone(),
                started_at,
                sink: sink.clone(),
                redactor: self.redactor.clone(),
                body_excerpt_max_bytes,
                metadata_only: self.spec.has_any_pii(),
            };
            let mut pool =
                start_mcp(&mut self.spec, config, tape.recorder.as_deref(), cancelled).await?;
            self.tools.extend(pool.take_tool_handlers());
            pool
        };
        #[cfg(not(feature = "mcp"))]
        tokio::select! {
            biased;
            () = cancelled => {
                let recording_error = finish_recording(tape.recorder.as_deref(), &self.redactor,
                    Some(InterruptStage::BeforeScript), Vec::new()).await.err();
                return Err(RunPreparationError::Cancelled { recording_error });
            },
            () = std::future::ready(()) => {},
        }
        let deadline = started_at + Duration::from_secs(self.spec.budget.timeout_secs);
        self.registry.register(
            "agent",
            Arc::new(build_agent_executor(BuildLoopAgentArgs {
                transport: self.transport,
                builtin_tools: self.tools,
                spec: &self.spec,
                sink: sink.clone(),
                redactor: Arc::clone(&self.redactor),
                body_excerpt_max_bytes,
                run_deadline: Some(deadline.into_std()),
                hooks: self.hooks,
            })),
        );
        Ok(PreparedRun {
            runner: ScriptRunner::new(
                sink,
                Arc::new(self.registry),
                Arc::clone(&self.redactor),
                self.config,
            ),
            inputs: ScriptRunInputs {
                run_id,
                spec: Arc::new(self.spec),
                env,
                clock_ms,
                plan_value: self.plan_value,
                tape,
                started_at,
            },
            downstream: self.sink,
            redactor: self.redactor,
            #[cfg(feature = "mcp")]
            pool: Some(pool),
        })
    }

    fn capture_sink(&self, tape: &ScriptTape) -> Arc<dyn EventSink> {
        let sink: Arc<dyn EventSink> = match &tape.recorder {
            Some(recorder) => recorder.clone(),
            None => Arc::clone(&self.sink),
        };
        let defaults = self.spec.default_middleware();
        if self.repo.is_some() && (defaults.pii.is_some() || !self.redactor.is_noop()) {
            Arc::new(GitEventSink::new(
                sink,
                defaults,
                Arc::clone(&self.redactor),
            ))
        } else {
            sink
        }
    }

    fn install_executors(&mut self, sink: &Arc<dyn EventSink>) -> Result<(), RunPreparationError> {
        let setup = |message: String| RunPreparationError::Setup {
            message: self.redactor.redact(&message).into_owned(),
        };
        let shell = Arc::new(
            ShellExecutor::with_config(
                sink.clone(),
                self.config.max_node_output_bytes,
                Arc::clone(&self.redactor),
            )
            .with_private_capture(self.spec.default_middleware().pii.is_some())
            .with_sandbox(self.sandbox.clone()),
        );

        if let Some((repo, git)) = self.repo.take().zip(self.spec.git.clone()) {
            let worktrees = Arc::new(WorktreeExecutor::new(repo, Arc::clone(sink)));
            let merge = MergeExecutor::new(MergeDeps {
                worktrees: Arc::clone(&worktrees),
                shell: shell.clone(),
                sink: sink.clone(),
                redactor: Arc::clone(&self.redactor),
                git,
                max_output_bytes: self.config.max_output_bytes,
            })
            .map_err(|error| setup(error.to_string()))?;
            self.registry.register_workspace_provider(worktrees.clone());
            self.registry.register("worktree", worktrees);
            self.registry.register("merge", Arc::new(merge));
        }
        self.tools.extend(
            assemble_builtin_tools(ToolAssembly {
                redactor: &self.redactor,
                body_excerpt_max_bytes: self.config.max_output_bytes,
                sandbox_backend: self.sandbox.take(),
                commands: &self.spec.commands,
                shell: &shell,
                callback_tools: &self.spec.callback_tools,
                callbacks: self.callbacks.as_ref(),
            })
            .map_err(|error| setup(format!("building the `cmd.<name>` tools: {error}")))?,
        );
        self.registry.register("shell", shell);
        Ok(())
    }
}

#[cfg(feature = "mcp")]
async fn start_mcp(
    spec: &mut PipelineSpec,
    config: McpSessionConfig,
    recorder: Option<&TapeRecorder>,
    cancelled: impl Future<Output = ()>,
) -> Result<McpSessionPool, RunPreparationError> {
    let redactor = Arc::clone(&config.redactor);
    match McpSessionPool::start(spec, config, cancelled).await {
        Ok(pool) => Ok(pool),
        Err(McpSessionStartError::Cancelled) => {
            let recording_error = finish_recording(
                recorder,
                &redactor,
                Some(InterruptStage::BeforeScript),
                Vec::new(),
            )
            .await
            .err();
            Err(RunPreparationError::Cancelled { recording_error })
        },
        Err(error @ McpSessionStartError::Server { .. }) => {
            let message = redactor
                .redact(&super::render_error_chain(&error))
                .into_owned();
            let McpSessionStartError::Server { server, reason, .. } = error else {
                unreachable!()
            };
            if let Err(error) = finish_recording(recorder, &redactor, None, Vec::new()).await {
                tracing::error!(%error, "recording finalization failed");
            }
            Err(RunPreparationError::Mcp {
                server,
                reason,
                message,
            })
        },
    }
}

/// A single managed run with its initialized executors and optional MCP sessions.
pub struct PreparedRun {
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    downstream: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    #[cfg(feature = "mcp")]
    pool: Option<McpSessionPool>,
}

impl PreparedRun {
    /// Run a VM, drain sessions, finish worktrees and durably close its recording.
    #[instrument(skip_all, fields(pipeline.run_id = %self.inputs.run_id))]
    pub async fn run(self, vm: &ScriptVm, cancel: &CancelSignal) -> RunCompletion {
        tokio::select! {
            biased;
            () = cancel.cancelled() => vm.cancel(),
            () = vm.admit_console_async(&self.inputs.spec, &self.redactor) => {},
        }
        self.run_with(|params| vm.run(params), cancel, || vm.cancel())
            .await
    }

    /// Run an external callback with managed teardown.
    /// The stop callback retires external dispatch if the run is cancelled.
    #[instrument(skip_all, fields(pipeline.run_id = %self.inputs.run_id))]
    pub async fn run_with(
        mut self,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: &CancelSignal,
        stop: impl FnOnce(),
    ) -> RunCompletion {
        let mut run = if cancel.is_cancelled() {
            stop();
            DeferredRun::before_script(false)
        } else {
            self.runner
                .run_deferred(&self.inputs, start, Some(cancel), Some(stop))
                .await
        };
        self.drain().await;
        if cancel.is_cancelled() {
            run.interrupt();
        }
        // No cancellation can revise the outcome after this point.
        self.runner.clean_worktrees(&self.inputs, &mut run).await;
        let recording_error = finish_recording(
            self.inputs.tape.recorder.as_deref(),
            &self.redactor,
            run.stage,
            std::mem::take(&mut run.queued),
        )
        .await
        .err();
        if let Some(error) = &recording_error
            && run.stage.is_none()
        {
            run.outcome.ok = false;
            run.outcome.output = None;
            run.outcome.error = Some(RunFailure::Internal {
                message: error.to_string(),
            });
        }
        if run.started {
            self.downstream
                .record(run.terminal_event(&self.inputs.run_id))
                .await;
        }
        RunCompletion {
            started: run.started,
            outcome: run.outcome,
            interrupt_stage: run.stage,
            recording_error,
        }
    }

    /// Drain a prepared run whose host could not start its script.
    ///
    /// # Errors
    /// Returns the redacted error if its recording cannot be synchronized.
    pub async fn shutdown(mut self) -> Result<(), RunRecordingError> {
        self.drain().await;
        finish_recording(
            self.inputs.tape.recorder.as_deref(),
            &self.redactor,
            None,
            Vec::new(),
        )
        .await
    }

    async fn drain(&mut self) {
        #[cfg(feature = "mcp")]
        if let Some(pool) = self.pool.take() {
            pool.shutdown().await;
        }
        #[cfg(not(feature = "mcp"))]
        std::future::ready(()).await;
    }
}

async fn finish_recording(
    recorder: Option<&TapeRecorder>,
    redactor: &Redactor,
    stage: Option<InterruptStage>,
    queued: Vec<QueuedCall>,
) -> Result<(), RunRecordingError> {
    if let Some(recorder) = recorder {
        recorder.record_terminal(stage, queued);
        recorder.finish().await.map_err(|error| RunRecordingError {
            message: redactor
                .redact(&super::render_error_chain(&error))
                .into_owned(),
        })?;
    }
    Ok(())
}

/// Inputs for [`assemble_builtin_tools`], grouped under the four-parameter threshold.
struct ToolAssembly<'a> {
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
fn assemble_builtin_tools(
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
struct BuildLoopAgentArgs<'a> {
    pub transport: Arc<dyn LlmTransport>,
    pub builtin_tools: Vec<Arc<dyn ToolHandler>>,
    pub spec: &'a PipelineSpec,
    pub sink: Arc<dyn EventSink>,
    pub redactor: Arc<Redactor>,
    pub body_excerpt_max_bytes: usize,
    /// The run's wall-clock end; LLM retry waits that would reach it are not taken.
    pub run_deadline: Option<std::time::Instant>,
    pub hooks: Option<Arc<dyn LoopHooks>>,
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
fn build_agent_executor(args: BuildLoopAgentArgs<'_>) -> AgentExecutor {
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

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    use crate::error::LlmError;
    use crate::events::InMemorySink;
    use crate::llm::{LlmRequest, LlmResponse, OrnoChatMessage, OrnoChatToolCall};
    use crate::node::{AgentNodeRequest, NodeRequest};
    use crate::pipeline::RetryPolicy;
    use async_trait::async_trait;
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
