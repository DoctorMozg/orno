//! Top-level run entrypoints and worktree finalization for [`ScriptRunner`].

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use serde_json::json;
use tokio::time::Instant;
use tracing::instrument;
use tracing::instrument::WithSubscriber;

use super::call::protect_text;
use super::driver::Driver;
use super::observer::Unobserved;
use super::{
    DeferredRun, End, InterruptStage, QueuedCall, ReplayHooks, ReplayOptions, ReplaySource,
    ReplayTape, RunnerConfig, ScriptEntry, ScriptRunInputs, ScriptRunOutcome, ScriptRunner,
    run_usage,
};
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::{BudgetKind, Event, EventSink, ORNO_VERSION, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::node::NodeRegistry;
use crate::node::worktree::with_worktree_privacy;
use crate::script::{RunParams, ScriptRun, ScriptVm};

impl ScriptRunner {
    /// `registry` needs an `agent` and a `shell` executor; commands run
    /// through the latter. A spec with a `git` block also needs a `worktree`
    /// executor for creation and a workspace provider for binding and finalization.
    #[must_use]
    pub fn new(
        sink: Arc<dyn EventSink>,
        registry: Arc<NodeRegistry>,
        redactor: Arc<Redactor>,
        config: RunnerConfig,
    ) -> Self {
        Self {
            sink,
            registry,
            redactor,
            config,
            observer: Arc::new(Unobserved),
        }
    }

    /// Run `run()` to its end, emitting `RunStarted` … `RunFinished`.
    ///
    /// Always returns an outcome: a failure of the script, a budget breach
    /// or a VM fault is a failed run, not an `Err`. Dropping the future
    /// aborts the script and every call in flight.
    #[instrument(target = "orno_core::execution::script_run", skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run(&self, vm: &ScriptVm, inputs: ScriptRunInputs) -> ScriptRunOutcome {
        vm.admit_console_async(&inputs.spec, &self.redactor).await;
        self.run_with(inputs, |params| vm.run(params)).await
    }

    /// Run a VM with cooperative cancellation and immediate terminal publication.
    #[instrument(target = "orno_core::execution::script_run", skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_cancelable(
        &self,
        vm: &ScriptVm,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
    ) -> ScriptRunOutcome {
        vm.admit_console_async(&inputs.spec, &self.redactor).await;
        self.run_standalone(inputs, |params| vm.run(params), Some(cancel))
            .await
    }

    /// Drive an external callback with the same execution and privacy policies as the VM.
    #[instrument(target = "orno_core::execution::script_run", skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_with(
        &self,
        inputs: ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
    ) -> ScriptRunOutcome {
        self.run_standalone(inputs, start, None).await
    }

    /// Replay an admitted VM, holding publication through the tape's drain events.
    /// The second return value reports live cancellation before terminal commitment.
    #[instrument(target = "orno_core::execution::script_run", skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_replay(
        &self,
        vm: &ScriptVm,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
    ) -> (ScriptRunOutcome, bool) {
        self.replay_with(
            inputs,
            ReplayHooks {
                before_run_started: || Ok(()),
                start: |params| vm.run(params),
                before_terminal: || std::future::ready(()),
            },
            ReplayOptions {
                cancel: Some(cancel),
                source: ReplaySource::ManagedVm,
            },
        )
        .await
    }

    /// Replay an external callback or VM with hooks around `RunStarted` and terminal drain.
    #[instrument(target = "orno_core::execution::script_run", skip_all, fields(pipeline.run_id = %inputs.run_id))]
    pub async fn run_replay_with<B, S, T, F>(
        &self,
        inputs: ScriptRunInputs,
        cancel: &CancelSignal,
        hooks: ReplayHooks<B, S, T>,
    ) -> (ScriptRunOutcome, bool)
    where
        B: FnOnce() -> Result<(), ScriptError>,
        S: FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        T: FnOnce() -> F,
        F: Future<Output = ()>,
    {
        self.replay_with(
            inputs,
            hooks,
            ReplayOptions {
                cancel: Some(cancel),
                source: ReplaySource::Callback,
            },
        )
        .await
    }

    pub(super) async fn run_standalone(
        &self,
        inputs: ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: Option<&CancelSignal>,
    ) -> ScriptRunOutcome {
        if inputs.tape.replay.as_ref().is_some_and(|tape| {
            tape.is_offline()
                && (tape.interrupt_stage().is_some()
                    || tape.startup_failure().is_some()
                    || tape.budget_breach().is_some())
        }) {
            return Box::pin(self.replay_with(
                inputs,
                ReplayHooks {
                    before_run_started: || Ok(()),
                    start,
                    before_terminal: || std::future::ready(()),
                },
                ReplayOptions {
                    cancel,
                    source: ReplaySource::Callback,
                },
            ))
            .await
            .0;
        }
        let mut run = self
            .run_deferred(&inputs, start, cancel, None::<fn()>)
            .await;
        self.clean_worktrees(&inputs, &mut run).await;
        self.sink.record(run.terminal_event(&inputs.run_id)).await;
        run.outcome
    }

    pub(super) async fn record_run_started(&self, run_id: &str) {
        self.sink
            .record(Event::RunStarted {
                run_id: run_id.to_string(),
                orno_version: ORNO_VERSION.to_string(),
            })
            .await;
    }

    pub(in crate::execution) async fn run_deferred(
        &self,
        inputs: &ScriptRunInputs,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        cancel: Option<&CancelSignal>,
        stop: Option<impl FnOnce()>,
    ) -> DeferredRun {
        Box::pin(self.run_deferred_with_source(
            inputs,
            ScriptEntry {
                start,
                source: ReplaySource::Callback,
                phased: false,
            },
            cancel,
            stop,
        ))
        .await
    }

    pub(super) async fn run_deferred_with_source(
        &self,
        inputs: &ScriptRunInputs,
        entry: ScriptEntry<impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>>,
        cancel: Option<&CancelSignal>,
        stop: Option<impl FnOnce()>,
    ) -> DeferredRun {
        let capture_queue = stop.is_some() && inputs.tape.recorder.is_some();
        self.record_run_started(&inputs.run_id).await;
        let mut driver = Driver::new(self, inputs);
        driver.managed_vm_replay = entry.source == ReplaySource::ManagedVm
            && driver.replay.as_ref().is_some_and(ReplayTape::is_offline);
        driver.publishes_run_events = entry.phased;
        let end = if !driver.replay.as_ref().is_some_and(ReplayTape::is_offline)
            && !cancel.is_some_and(CancelSignal::is_cancelled)
            && Instant::now() >= driver.deadline_at
        {
            End::StartupDeadline
        } else {
            Box::pin(driver.drive(entry.start, inputs, cancel)).await
        };
        if cancel.is_some_and(CancelSignal::is_cancelled)
            && let Some(stop) = stop
        {
            stop();
        }
        driver.cancel_in_flight(&end).await;
        let reached_recorded_end = driver.reached_recorded_end(&end);
        let queued = if capture_queue && matches!(&end, End::Script(..)) {
            driver.queued_evidence()
        } else {
            Vec::new()
        };
        if let Some(unused) = driver.replay.as_ref().map(ReplayTape::unused)
            && unused > 0
        {
            tracing::info!(
                target: "orno_core::execution::script_run",
                unused,
                "the recording holds calls this run did not make"
            );
        }
        self.build_deferred_run(inputs, driver, end, (queued, reached_recorded_end))
    }

    fn build_deferred_run(
        &self,
        inputs: &ScriptRunInputs,
        driver: Driver<'_>,
        end: End,
        (queued, reached_recorded_end): (Vec<QueuedCall>, bool),
    ) -> DeferredRun {
        let defaults = inputs.spec.default_middleware();
        let has_pii = inputs.spec.has_any_pii();
        let usage = run_usage(&driver.budget, has_pii);
        let (stage, boundary) = match end {
            End::Interrupted(stage) => (Some(stage), stage),
            End::DispatchFailed(_) | End::StartupDeadline => (None, InterruptStage::BeforeScript),
            End::Script(..) => (None, InterruptStage::AfterScript),
            _ => (None, InterruptStage::DuringScript),
        };
        let budget_breach = matches!(
            end,
            End::Breach(BudgetKind::WallClock) | End::StartupDeadline
        )
        .then_some(BudgetKind::WallClock);
        let outcome = self.outcome_of(
            end,
            driver.failed,
            &defaults,
            has_pii && defaults.pii.is_none(),
        );
        DeferredRun {
            outcome,
            usage,
            stage,
            boundary,
            started: true,
            queued,
            budget_breach,
            refused_worktrees: driver.refused_worktrees,
            reached_recorded_end,
        }
    }

    pub(in crate::execution) async fn clean_worktrees(
        &self,
        inputs: &ScriptRunInputs,
        run: &mut DeferredRun,
    ) {
        if !inputs
            .tape
            .replay
            .as_ref()
            .is_some_and(ReplayTape::is_offline)
        {
            run.outcome.kept_worktrees = self
                .finish_worktrees(
                    &inputs.run_id,
                    run.outcome.ok,
                    &inputs.spec.default_middleware(),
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
        let Some(provider) = self.registry.workspace_provider() else {
            return Vec::new();
        };
        let cleanup = with_worktree_privacy(
            &self.redactor,
            policy,
            refused,
            provider.finish_run(run_id, run_ok),
        );
        let paths = if policy.pii.is_some() || !self.redactor.is_noop() {
            cleanup.with_subscriber(tracing::Dispatch::none()).await
        } else {
            cleanup.await
        };
        if policy.pii.is_none() {
            if self.redactor.is_noop() {
                return paths;
            }
            return self.redactor.with_snapshot(|snapshot| {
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
            .redactor
            .protect_json(&mut details, policy, Boundary::Content)
        {
            return Vec::new();
        }
        serde_json::from_value(details["kept_worktrees"].take()).unwrap_or_default()
    }
}
