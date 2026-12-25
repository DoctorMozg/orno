//! Offline replay entrypoints and phase event publication for [`ScriptRunner`].

use std::future::Future;

use super::{
    DeferredRun, InterruptStage, ReplayHooks, ReplayOptions, ReplayTape, ScriptEntry,
    ScriptRunInputs, ScriptRunOutcome, ScriptRunner, TapePhase,
};
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::{Event, RunFailure, RunUsage};
use crate::script::{RunParams, ScriptRun};

impl ScriptRunner {
    pub(super) async fn replay_with<B, S, T, F>(
        &self,
        inputs: ScriptRunInputs,
        hooks: ReplayHooks<B, S, T>,
        options: ReplayOptions<'_>,
    ) -> (ScriptRunOutcome, bool)
    where
        B: FnOnce() -> Result<(), ScriptError>,
        S: FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        T: FnOnce() -> F,
        F: Future<Output = ()>,
    {
        let ReplayOptions { cancel, source } = options;
        let tape = inputs.tape.replay.as_ref().filter(|tape| tape.is_offline());
        if let Some(tape) = tape {
            self.publish_phase(tape, TapePhase::Before).await;
        }
        if let Some(tape) =
            tape.filter(|tape| tape.interrupt_stage() == Some(InterruptStage::BeforeScript))
        {
            let started = tape.interrupted_run_started() == Some(true);
            if started {
                self.record_run_started(&inputs.run_id).await;
            }
            let mut run = DeferredRun::before_script(started);
            // Recorded calls the script never ran leave its shutdown events unproven.
            run.reached_recorded_end =
                started && tape.unused() == 0 && !cancel.is_some_and(CancelSignal::is_cancelled);
            return self
                .finish_replay_run(&inputs, Some(tape), run, cancel)
                .await;
        }
        if let Some(failure) = tape.and_then(ReplayTape::startup_failure) {
            return self.replay_startup_failure(&inputs, failure, cancel).await;
        }
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            return (DeferredRun::before_script(false).outcome, true);
        }
        if let Err(err) = (hooks.before_run_started)() {
            let defaults = inputs.spec.default_middleware();
            let metadata_only = inputs.spec.has_any_pii() && defaults.pii.is_none();
            let outcome = ScriptRunOutcome {
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(self.script_failure(err, None, &defaults, metadata_only)),
                kept_worktrees: Vec::new(),
            };
            return (outcome, false);
        }
        let run = self
            .run_deferred_with_source(
                &inputs,
                ScriptEntry {
                    start: hooks.start,
                    source,
                    phased: true,
                },
                cancel,
                None::<fn()>,
            )
            .await;
        (hooks.before_terminal)().await;
        self.finish_replay_run(&inputs, tape, run, cancel).await
    }

    async fn replay_startup_failure(
        &self,
        inputs: &ScriptRunInputs,
        failure: &RunFailure,
        cancel: Option<&CancelSignal>,
    ) -> (ScriptRunOutcome, bool) {
        self.record_run_started(&inputs.run_id).await;
        let outcome = ScriptRunOutcome {
            ok: false,
            failed_nodes: Vec::new(),
            output: None,
            error: Some(failure.clone()),
            kept_worktrees: Vec::new(),
        };
        self.sink
            .record(Event::RunFinished {
                run_id: inputs.run_id.clone(),
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(failure.clone()),
                kept_worktrees: Vec::new(),
                usage: RunUsage::default(),
            })
            .await;
        (outcome, cancel.is_some_and(CancelSignal::is_cancelled))
    }

    async fn finish_replay_run(
        &self,
        inputs: &ScriptRunInputs,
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
        self.sink.record(run.terminal_event(&inputs.run_id)).await;
        if let Some(tape) = tape {
            self.publish_phase(tape, TapePhase::After).await;
        }
        (run.outcome, cancelled)
    }

    async fn publish_phase(&self, tape: &ReplayTape, phase: TapePhase) {
        for event in tape.run_events(phase) {
            self.sink.record(event.clone()).await;
        }
    }
}
