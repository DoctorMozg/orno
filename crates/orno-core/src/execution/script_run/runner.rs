//! Top-level run entrypoints for [`ScriptRunner`].

use std::future::Future;
use std::sync::Arc;

use tokio::time::Instant;
use tracing::instrument;

use super::driver::{Driver, ReplayCursor};
use super::observer::Unobserved;
use super::{
    DeferredRun, End, InterruptStage, QueuedCall, ReplayHooks, ReplayOptions, ReplaySource,
    RunTerminator, RunnerConfig, ScriptEntry, ScriptRunInputs, ScriptRunOutcome, ScriptRunner,
    run_usage,
};
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::{BudgetKind, Event, EventSink, ORNO_VERSION, Redactor};
use crate::node::NodeRegistry;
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
        let run = self
            .run_deferred(&inputs, start, cancel, None::<fn()>)
            .await;
        RunTerminator::new(self, &inputs)
            .finish_standalone(run)
            .await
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
        if let Some(replay) = &mut driver.replay {
            replay.configure(entry.source == ReplaySource::ManagedVm, entry.phased);
        }
        let end = if !driver.is_offline_replay()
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
        if let Some(unused) = driver.replay.as_ref().map(ReplayCursor::unused)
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
        let (failed, refused_worktrees) = driver.settlements.into_outcomes();
        let outcome = self.outcome_of(end, failed, &defaults, has_pii && defaults.pii.is_none());
        DeferredRun {
            outcome,
            usage,
            stage,
            boundary,
            started: true,
            queued,
            budget_breach,
            refused_worktrees,
            reached_recorded_end,
        }
    }
}
