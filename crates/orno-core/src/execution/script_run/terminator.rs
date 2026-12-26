//! Shared terminal commit sequence across standalone, replay, and managed runs.

use std::collections::HashSet;
use std::future::Future;

use serde_json::json;
use tracing::instrument;
use tracing::instrument::WithSubscriber;

use super::call::protect_text;
use super::{
    DeferredRun, InterruptStage, ReplayTape, ScriptRunInputs, ScriptRunOutcome, ScriptRunner,
    TapePhase,
};
use crate::agent::CancelSignal;
use crate::events::EventSink;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::worktree::with_worktree_privacy;

/// Managed-run commit boundary passed to [`RunTerminator::finish_managed`].
pub(in crate::execution) struct ManagedCommit<'a> {
    pub(in crate::execution) cancel: &'a CancelSignal,
    pub(in crate::execution) downstream: &'a dyn EventSink,
}

/// Terminal values committed by [`RunTerminator::finish_managed`].
pub(in crate::execution) struct ManagedTerminal<E> {
    pub(in crate::execution) started: bool,
    pub(in crate::execution) outcome: ScriptRunOutcome,
    pub(in crate::execution) interrupt_stage: Option<InterruptStage>,
    pub(in crate::execution) recording_error: Option<E>,
}

/// Owns the per-path ordering of drain, interruption, worktree cleanup,
/// recording finalization, and `RunFinished` publication.
pub(in crate::execution) struct RunTerminator<'a> {
    runner: &'a ScriptRunner,
    inputs: &'a ScriptRunInputs,
}

impl<'a> RunTerminator<'a> {
    pub(in crate::execution) fn new(runner: &'a ScriptRunner, inputs: &'a ScriptRunInputs) -> Self {
        Self { runner, inputs }
    }

    /// Standalone path: clean worktrees, then publish `RunFinished`.
    pub(super) async fn finish_standalone(&self, mut run: DeferredRun) -> ScriptRunOutcome {
        self.clean_worktrees(&mut run).await;
        self.publish_terminal(&*self.runner.sink, &run).await;
        run.outcome
    }

    /// Offline replay path: publish `Drain`, apply interruption, publish
    /// `RunFinished`, then publish `After`.
    pub(super) async fn finish_replay(
        &self,
        tape: Option<&ReplayTape>,
        mut run: DeferredRun,
        cancel: Option<&CancelSignal>,
    ) -> (ScriptRunOutcome, bool) {
        if !run.started {
            return (run.outcome, cancel.is_some_and(CancelSignal::is_cancelled));
        }
        if let Some(tape) = tape
            && run.reached_recorded_end
            && !cancel.is_some_and(CancelSignal::is_cancelled)
        {
            self.publish_phase(tape, TapePhase::Drain).await;
        }
        let cancelled = cancel.is_some_and(CancelSignal::is_cancelled);
        if cancelled
            || (tape.and_then(ReplayTape::interrupt_stage) == Some(InterruptStage::AfterScript)
                && run.boundary == InterruptStage::AfterScript)
        {
            run.interrupt();
        }
        self.publish_terminal(&*self.runner.sink, &run).await;
        if let Some(tape) = tape {
            self.publish_phase(tape, TapePhase::After).await;
        }
        (run.outcome, cancelled)
    }

    /// Managed path: drain sessions, commit interruption, clean worktrees,
    /// synchronize the recording, and publish `RunFinished` downstream.
    pub(in crate::execution) async fn finish_managed<S, E>(
        &self,
        mut run: DeferredRun,
        commit: ManagedCommit<'_>,
        drain: impl Future<Output = ()>,
        sync_recording: impl FnOnce(&mut DeferredRun) -> S,
    ) -> ManagedTerminal<E>
    where
        S: Future<Output = Option<E>>,
        E: std::fmt::Display,
    {
        drain.await;
        if commit.cancel.is_cancelled() {
            run.interrupt();
        }
        // No cancellation can revise the outcome after this point.
        self.clean_worktrees(&mut run).await;
        let recording_error = sync_recording(&mut run).await;
        if let Some(error) = &recording_error
            && run.stage.is_none()
        {
            run.outcome.fail_internal(error.to_string());
        }
        if run.started {
            self.publish_terminal(commit.downstream, &run).await;
        }
        ManagedTerminal {
            started: run.started,
            outcome: run.outcome,
            interrupt_stage: run.stage,
            recording_error,
        }
    }

    pub(super) async fn publish_phase(&self, tape: &ReplayTape, phase: TapePhase) {
        for event in tape.run_events(phase) {
            self.runner.sink.record(event.clone()).await;
        }
    }

    pub(super) async fn publish_terminal(&self, sink: &dyn EventSink, run: &DeferredRun) {
        sink.record(run.terminal_event(&self.inputs.run_id)).await;
    }

    async fn clean_worktrees(&self, run: &mut DeferredRun) {
        if !self
            .inputs
            .tape
            .replay
            .as_ref()
            .is_some_and(ReplayTape::is_offline)
        {
            run.outcome.kept_worktrees = self
                .finish_worktrees(
                    &self.inputs.run_id,
                    run.outcome.ok,
                    &self.inputs.spec.default_middleware(),
                    std::mem::take(&mut run.refused_worktrees),
                )
                .await;
        }
        tracing::info!(
            target: "orno_core::execution::script_run",
            ok = run.outcome.ok,
            failed_nodes = run.outcome.failed_nodes.len(),
            kept_worktrees = run.outcome.kept_worktrees.len(),
            "run finished"
        );
    }

    #[instrument(
        target = "orno_core::execution::script_run",
        level = "debug",
        skip_all,
        fields(pipeline.run_id = %run_id, run.ok = run_ok)
    )]
    async fn finish_worktrees(
        &self,
        run_id: &str,
        run_ok: bool,
        policy: &ResolvedMiddleware,
        refused: HashSet<String>,
    ) -> Vec<String> {
        let Some(provider) = self.runner.registry.workspace_provider() else {
            return Vec::new();
        };
        let cleanup = with_worktree_privacy(
            &self.runner.redactor,
            policy,
            refused,
            provider.finish_run(run_id, run_ok),
        );
        let paths = if policy.pii.is_some() || !self.runner.redactor.is_noop() {
            cleanup.with_subscriber(tracing::Dispatch::none()).await
        } else {
            cleanup.await
        };
        if policy.pii.is_none() {
            if self.runner.redactor.is_noop() {
                return paths;
            }
            return self.runner.redactor.with_snapshot(|snapshot| {
                if !snapshot.protect_json(&mut json!("kept_worktrees"), Boundary::Identity) {
                    return Vec::new();
                }
                paths
                    .into_iter()
                    .map(|path| protect_text(snapshot, path))
                    .collect()
            });
        }
        let mut details = json!({ "kept_worktrees": paths });
        if !self
            .runner
            .redactor
            .protect_json(&mut details, policy, Boundary::Content)
        {
            return Vec::new();
        }
        serde_json::from_value(details["kept_worktrees"].take()).unwrap_or_default()
    }
}
