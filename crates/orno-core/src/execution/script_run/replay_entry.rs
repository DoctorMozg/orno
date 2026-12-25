//! Offline replay entrypoints and phase event publication for [`ScriptRunner`].

use std::future::Future;

use super::{
    DeferredRun, InterruptStage, ReplayHooks, ReplayOptions, ReplayTape, RunTerminator,
    ScriptEntry, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, TapePhase,
};
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::RunFailure;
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
        let terminator = RunTerminator::new(self, &inputs);
        let tape = inputs.tape.replay.as_ref().filter(|tape| tape.is_offline());
        if let Some(tape) = tape {
            terminator.publish_phase(tape, TapePhase::Before).await;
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
            return terminator.finish_replay(Some(tape), run, cancel).await;
        }
        if let Some(failure) = tape.and_then(ReplayTape::startup_failure) {
            return self
                .replay_startup_failure(&terminator, &inputs, failure, cancel)
                .await;
        }
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            return (DeferredRun::before_script(false).outcome, true);
        }
        if let Err(err) = (hooks.before_run_started)() {
            let defaults = inputs.spec.default_middleware();
            let metadata_only = inputs.spec.has_any_pii() && defaults.pii.is_none();
            let failure = self
                .failure_shaper()
                .script_failure(err, None, &defaults, metadata_only);
            return (ScriptRunOutcome::failed(Some(failure)), false);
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
        terminator.finish_replay(tape, run, cancel).await
    }

    async fn replay_startup_failure(
        &self,
        terminator: &RunTerminator<'_>,
        inputs: &ScriptRunInputs,
        failure: &RunFailure,
        cancel: Option<&CancelSignal>,
    ) -> (ScriptRunOutcome, bool) {
        self.record_run_started(&inputs.run_id).await;
        let run = DeferredRun::startup_failure(failure.clone());
        terminator.publish_terminal(&*self.sink, &run).await;
        (run.outcome, cancel.is_some_and(CancelSignal::is_cancelled))
    }
}
