//! Live-run handoff: executor installation and eager/deferred MCP startup.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "mcp")]
use tokio::time::Instant;
use tracing::instrument;

#[cfg(feature = "mcp")]
use crate::events::RunFailure;
use crate::events::{EventSink, GitEventSink, Redactor};
use crate::node::{MergeDeps, MergeExecutor, ShellExecutor, WorktreeExecutor};
#[cfg(feature = "mcp")]
use crate::pipeline::PipelineSpec;

#[cfg(feature = "mcp")]
use super::super::deferred_mcp::{
    DeferredMcpAgentExecutor, DeferredMcpIngredients, DeferredMcpOwner,
};
#[cfg(feature = "mcp")]
use super::super::mcp_pool::{McpSessionConfig, McpSessionPool, McpSessionStartError};
use super::super::script_run::{InterruptStage, TerminalRecord};
use super::super::{ScriptRunInputs, ScriptRunner, ScriptTape, TapeRecorder};
use super::assembly::{
    BuildLoopAgentArgs, ToolAssembly, assemble_builtin_tools, build_agent_executor,
};
#[cfg(feature = "mcp")]
use super::prepared::McpLifecycle;
use super::prepared::PreparedRun;
#[cfg(feature = "mcp")]
use super::recording::sync_recorder_with_cancel;
use super::recording::{SyncBound, finish_recording};
use super::{RunBindings, RunPreparation, RunPreparationError};

#[cfg(feature = "mcp")]
struct McpSetup<'a> {
    run_id: &'a str,
    started_at: Instant,
    sink: &'a Arc<dyn EventSink>,
    body_excerpt_max_bytes: usize,
    deadline: Instant,
    tape: &'a ScriptTape,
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
    #[instrument(target = "orno_core::execution::run_builder", skip_all, fields(pipeline.run_id = %bindings.run_id))]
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
            .is_some_and(super::super::ReplayTape::is_offline)
        {
            return Err(RunPreparationError::Setup {
                message: "strict offline replay requires ScriptRunner::run_replay".to_owned(),
            });
        }
        let sink = self.capture_sink(&tape);
        self.install_executors(&sink)?;
        let body_excerpt_max_bytes = self.config.max_output_bytes;
        let deadline = started_at + Duration::from_secs(self.spec.budget.timeout_secs);
        #[cfg(feature = "mcp")]
        let mcp = self
            .prepare_mcp_and_agent(
                McpSetup {
                    run_id: &run_id,
                    started_at,
                    sink: &sink,
                    body_excerpt_max_bytes,
                    deadline,
                    tape: &tape,
                },
                cancelled,
            )
            .await?;
        #[cfg(not(feature = "mcp"))]
        {
            check_startup_cancelled(cancelled, tape.recorder.as_deref(), &self.redactor).await?;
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
        }
        Ok(PreparedRun::new(
            ScriptRunner::new(
                sink,
                Arc::new(self.registry),
                Arc::clone(&self.redactor),
                self.config,
            ),
            ScriptRunInputs {
                run_id,
                spec: Arc::new(self.spec),
                env,
                clock_ms,
                plan_value: self.plan_value,
                tape,
                started_at,
            },
            self.sink,
            self.redactor,
            #[cfg(feature = "mcp")]
            mcp,
        ))
    }

    #[cfg(feature = "mcp")]
    async fn prepare_mcp_and_agent(
        &mut self,
        setup: McpSetup<'_>,
        cancelled: impl Future<Output = ()>,
    ) -> Result<McpLifecycle, RunPreparationError> {
        let config = McpSessionConfig {
            run_id: setup.run_id.to_owned(),
            started_at: setup.started_at,
            sink: Arc::clone(setup.sink),
            redactor: Arc::clone(&self.redactor),
            body_excerpt_max_bytes: setup.body_excerpt_max_bytes,
            metadata_only: self.spec.has_any_pii(),
        };
        let defer_mcp =
            setup.tape.replay.is_some() && !self.spec.referenced_mcp_servers().is_empty();
        if defer_mcp {
            check_startup_cancelled(cancelled, setup.tape.recorder.as_deref(), &self.redactor)
                .await?;
            let (owner, runtime) = DeferredMcpOwner::new(DeferredMcpIngredients {
                spec: self.spec.clone(),
                mcp_config: config,
                transport: Arc::clone(&self.transport),
                builtin_tools: std::mem::take(&mut self.tools),
                run_deadline: Some(setup.deadline.into_std()),
                hooks: self.hooks.take(),
            });
            self.registry
                .register("agent", Arc::new(DeferredMcpAgentExecutor::new(runtime)));
            return Ok(McpLifecycle::Deferred(owner));
        }
        let mut pool = start_mcp(
            &mut self.spec,
            config,
            setup.tape.recorder.as_deref(),
            cancelled,
        )
        .await?;
        self.tools.extend(pool.take_tool_handlers());
        self.registry.register(
            "agent",
            Arc::new(build_agent_executor(BuildLoopAgentArgs {
                transport: Arc::clone(&self.transport),
                builtin_tools: std::mem::take(&mut self.tools),
                spec: &self.spec,
                sink: Arc::clone(setup.sink),
                redactor: Arc::clone(&self.redactor),
                body_excerpt_max_bytes: setup.body_excerpt_max_bytes,
                run_deadline: Some(setup.deadline.into_std()),
                hooks: self.hooks.take(),
            })),
        );
        Ok(McpLifecycle::Eager(pool))
    }

    fn capture_sink(&self, tape: &ScriptTape) -> Arc<dyn EventSink> {
        let sink: Arc<dyn EventSink> = match &tape.recorder {
            Some(recorder) if recorder.has_inner() => recorder.clone(),
            _ => Arc::clone(&self.sink),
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
        let policy = self.spec.default_middleware();
        let max = self.config.max_node_output_bytes;
        let shell = Arc::new(
            ShellExecutor::with_config(sink.clone(), max, Arc::clone(&self.redactor))
                .with_private_capture(policy.pii.is_some())
                .with_sandbox(self.sandbox.clone()),
        );
        if let Some((repo, git)) = self.repo.take().zip(self.spec.git.clone()) {
            let wt = WorktreeExecutor::with_privacy(repo, sink, &self.redactor, &policy);
            let worktrees = Arc::new(wt);
            let deps = MergeDeps {
                worktrees: Arc::clone(&worktrees),
                shell: shell.clone(),
                sink: sink.clone(),
                redactor: Arc::clone(&self.redactor),
                git,
                max_output_bytes: self.config.max_output_bytes,
            };
            let merge = match self.merge_matcher.take() {
                Some(allowed) => MergeExecutor::with_matcher(deps, allowed),
                None => MergeExecutor::new(deps).map_err(|error| setup(error.to_string()))?,
            };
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

async fn check_startup_cancelled(
    cancelled: impl Future<Output = ()>,
    recorder: Option<&TapeRecorder>,
    redactor: &Redactor,
) -> Result<(), RunPreparationError> {
    tokio::select! {
        biased;
        () = cancelled => {
            let recording_error = finish_recording(
                recorder,
                redactor,
                TerminalRecord {
                    interruption: Some(InterruptStage::BeforeScript),
                    queued: Vec::new(),
                    budget_breach: None,
                },
                SyncBound::Bounded,
            )
            .await
            .err();
            Err(RunPreparationError::Cancelled { recording_error })
        },
        () = std::future::ready(()) => Ok(()),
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
    let mut cancelled = std::pin::pin!(cancelled);
    match McpSessionPool::start(spec, config, &mut cancelled).await {
        Ok(pool) => Ok(pool),
        Err(McpSessionStartError::Cancelled) => {
            let recording_error = finish_recording(
                recorder,
                &redactor,
                TerminalRecord {
                    interruption: Some(InterruptStage::BeforeScript),
                    queued: Vec::new(),
                    budget_breach: None,
                },
                SyncBound::Bounded,
            )
            .await
            .err();
            Err(RunPreparationError::Cancelled { recording_error })
        },
        Err(error @ McpSessionStartError::Server { .. }) => {
            let message = redactor
                .redact(&crate::util::render_error_chain(&error))
                .into_owned();
            let McpSessionStartError::Server { server, reason, .. } = error else {
                unreachable!()
            };
            let server = redactor.redact(&server).into_owned();
            let reason = redactor.redact(&reason).into_owned();
            if let Some(recorder) = recorder {
                recorder.record_startup_failure(RunFailure::McpServerFailed {
                    server: server.clone(),
                    reason: reason.clone(),
                });
                if let Err(error) =
                    sync_recorder_with_cancel(recorder, &redactor, &mut cancelled).await
                {
                    tracing::event!(
                        target: "orno_core::execution::run_builder",
                        tracing::Level::ERROR,
                        %error,
                        "recording finalization failed"
                    );
                }
            }
            Err(RunPreparationError::Mcp {
                server,
                reason,
                message,
            })
        },
    }
}
