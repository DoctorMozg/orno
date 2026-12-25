//! Managed run execution, MCP/worktree drain, and terminal publication.

use std::future::Future;
use std::sync::Arc;

use tracing::instrument;

use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::{EventSink, Redactor, RunFailure};
use crate::script::{RunParams, ScriptRun, ScriptVm};

#[cfg(feature = "mcp")]
use super::super::deferred_mcp::{CancelForwardGuard, DeferredMcpOwner};
#[cfg(feature = "mcp")]
use super::super::mcp_pool::McpSessionPool;
use super::super::script_run::{DeferredRun, InterruptStage, TerminalRecord};
use super::super::{ScriptRunInputs, ScriptRunOutcome, ScriptRunner};
use super::recording::{SyncBound, finish_recording};
use super::{ManagedHooks, RunCompletion, RunRecordingError};

#[cfg(feature = "mcp")]
pub(super) enum McpLifecycle {
    None,
    Eager(McpSessionPool),
    Deferred(DeferredMcpOwner),
}

/// A single managed run with its initialized executors and optional MCP sessions.
pub struct PreparedRun {
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    downstream: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    #[cfg(feature = "mcp")]
    mcp: McpLifecycle,
}

impl PreparedRun {
    pub(super) fn new(
        runner: ScriptRunner,
        inputs: ScriptRunInputs,
        downstream: Arc<dyn EventSink>,
        redactor: Arc<Redactor>,
        #[cfg(feature = "mcp")] mcp: McpLifecycle,
    ) -> Self {
        Self {
            runner,
            inputs,
            downstream,
            redactor,
            #[cfg(feature = "mcp")]
            mcp,
        }
    }

    /// Run a VM, drain sessions, finish worktrees and durably close its recording.
    #[instrument(target = "orno_core::execution::run_builder", skip_all, fields(pipeline.run_id = %self.inputs.run_id))]
    pub async fn run(self, vm: &ScriptVm, cancel: &CancelSignal) -> RunCompletion {
        tokio::select! {
            biased;
            () = cancel.cancelled() => {},
            () = vm.admit_console_async(&self.inputs.spec, &self.redactor) => {},
        }
        // `Driver::drive` aborts the active run epoch via `ScriptRun::abort` on
        // cancel, so cancelling one run does not permanently poison `vm`.
        self.run_with(|params| vm.run(params), cancel, || {}).await
    }

    /// Run an external callback with managed teardown.
    /// The stop callback retires external dispatch if the run is cancelled.
    #[instrument(target = "orno_core::execution::run_builder", skip_all, fields(pipeline.run_id = %self.inputs.run_id))]
    pub async fn run_with(
        self,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: &CancelSignal,
        stop: impl FnOnce(),
    ) -> RunCompletion {
        self.run_with_drain(
            cancel,
            ManagedHooks {
                before_run_started: || Ok(()),
                start,
                stop,
                before_terminal: || std::future::ready(()),
            },
        )
        .await
    }

    /// Run an external callback with hooks around `RunStarted` and terminal drain.
    #[instrument(target = "orno_core::execution::run_builder", skip_all, fields(pipeline.run_id = %self.inputs.run_id))]
    pub async fn run_with_drain<B, S, St, Bt, F>(
        self,
        cancel: &CancelSignal,
        hooks: ManagedHooks<B, S, St, Bt>,
    ) -> RunCompletion
    where
        B: FnOnce() -> Result<(), ScriptError>,
        S: FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        St: FnOnce(),
        Bt: FnOnce() -> F,
        F: Future<Output = ()>,
    {
        let ManagedHooks {
            before_run_started,
            start,
            stop,
            before_terminal,
        } = hooks;
        let run = if cancel.is_cancelled() {
            stop();
            DeferredRun::before_script(false)
        } else if let Err(error) = before_run_started() {
            stop();
            return self.abort_before_start(cancel, error).await;
        } else {
            let run = {
                #[cfg(feature = "mcp")]
                let _cancel_guard = self.arm_deferred_mcp_cancel(cancel);
                Box::pin(
                    self.runner
                        .run_deferred(&self.inputs, start, Some(cancel), Some(stop)),
                )
                .await
            };
            #[cfg(feature = "mcp")]
            self.cancel_deferred_mcp();
            before_terminal().await;
            run
        };
        Box::pin(self.finish_managed_run(cancel, run)).await
    }

    async fn abort_before_start(
        mut self,
        cancel: &CancelSignal,
        error: ScriptError,
    ) -> RunCompletion {
        self.drain().await;
        let recording_error = finish_recording(
            self.inputs.tape.recorder.as_deref(),
            &self.redactor,
            TerminalRecord {
                interruption: Some(InterruptStage::BeforeScript),
                queued: Vec::new(),
                budget_breach: None,
            },
            SyncBound::Cancel(cancel),
        )
        .await
        .err();
        RunCompletion {
            started: false,
            outcome: ScriptRunOutcome {
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(RunFailure::Internal {
                    message: self.redactor.redact(&error.to_string()).into_owned(),
                }),
                kept_worktrees: Vec::new(),
            },
            interrupt_stage: None,
            recording_error,
        }
    }

    async fn finish_managed_run(
        mut self,
        cancel: &CancelSignal,
        mut run: DeferredRun,
    ) -> RunCompletion {
        self.drain().await;
        if cancel.is_cancelled() {
            run.interrupt();
        }
        // No cancellation can revise the outcome after this point.
        self.runner.clean_worktrees(&self.inputs, &mut run).await;
        let recording_error = finish_recording(
            self.inputs.tape.recorder.as_deref(),
            &self.redactor,
            TerminalRecord {
                interruption: run.stage,
                queued: std::mem::take(&mut run.queued),
                budget_breach: run.budget_breach,
            },
            SyncBound::Cancel(cancel),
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
            TerminalRecord {
                interruption: None,
                queued: Vec::new(),
                budget_breach: None,
            },
            SyncBound::Unbounded,
        )
        .await
    }

    /// Drain a prepared run interrupted before script start, recording `stage`.
    ///
    /// # Errors
    /// Returns the redacted error if its recording cannot be synchronized.
    pub async fn shutdown_interrupted(
        mut self,
        stage: InterruptStage,
    ) -> Result<(), RunRecordingError> {
        self.drain().await;
        finish_recording(
            self.inputs.tape.recorder.as_deref(),
            &self.redactor,
            TerminalRecord {
                interruption: Some(stage),
                queued: Vec::new(),
                budget_breach: None,
            },
            SyncBound::Bounded,
        )
        .await
    }

    #[cfg(feature = "mcp")]
    fn arm_deferred_mcp_cancel(&self, cancel: &CancelSignal) -> CancelForwardGuard {
        match &self.mcp {
            McpLifecycle::Deferred(owner) => owner.arm_cancel_forward(cancel),
            McpLifecycle::None | McpLifecycle::Eager(_) => CancelForwardGuard::inert(),
        }
    }

    #[cfg(feature = "mcp")]
    fn cancel_deferred_mcp(&self) {
        if let McpLifecycle::Deferred(owner) = &self.mcp {
            owner.cancel_startup(None);
        }
    }

    async fn drain(&mut self) {
        #[cfg(feature = "mcp")]
        match std::mem::replace(&mut self.mcp, McpLifecycle::None) {
            McpLifecycle::None => {},
            McpLifecycle::Eager(pool) => pool.shutdown().await,
            McpLifecycle::Deferred(mut owner) => owner.drain().await,
        }
        #[cfg(not(feature = "mcp"))]
        std::future::ready(()).await;
    }
}
