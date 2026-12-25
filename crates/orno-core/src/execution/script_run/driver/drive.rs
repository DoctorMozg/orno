//! Main ordered select loop for [`Driver`].

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;

use super::super::observer::{DeadlineSource, DriverObserver};
use super::super::{
    Divergence, End, InterruptStage, ReplayMiss, ReplayTape, ScriptRunInputs, run_params,
};
use super::{Driver, ReplayCursor};
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::BudgetKind;
use crate::script::{RunEvent, RunParams, ScriptEvent, ScriptRun};

#[derive(Clone, Copy)]
struct SelectContext<'a> {
    cancel: Option<&'a CancelSignal>,
    observer: &'a dyn DriverObserver,
    poll_deadline: bool,
}

impl Driver<'_> {
    pub(in crate::execution::script_run) async fn drive(
        &mut self,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        inputs: &ScriptRunInputs,
        cancel: Option<&CancelSignal>,
    ) -> End {
        if let Some(end) = self.check_before_start(cancel) {
            return end;
        }
        let mut cancellation = pin!(wait_for_cancel(cancel));
        self.cancel = cancel.cloned();
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return End::Interrupted(InterruptStage::BeforeScript);
        }
        let mut script = match start(run_params(inputs, self.deadline_at)) {
            Ok(script) => script,
            Err(e) => return End::DispatchFailed(e.to_string()),
        };
        let mut deadline = pin!(tokio::time::sleep_until(self.deadline_at));
        let observer = Arc::clone(&self.env.observer);
        let ctx = SelectContext {
            cancel,
            observer: &*observer,
            poll_deadline: observer.polls_deadline(),
        };

        loop {
            if let Some(end) = self.prepare_tick(cancel).await {
                script.abort();
                return end;
            }
            if let Some(end) = self
                .select_step(&mut script, cancellation.as_mut(), deadline.as_mut(), ctx)
                .await
            {
                return end;
            }
        }
    }

    async fn select_step(
        &mut self,
        script: &mut ScriptRun,
        mut cancellation: Pin<&mut impl Future<Output = ()>>,
        mut deadline: Pin<&mut tokio::time::Sleep>,
        ctx: SelectContext<'_>,
    ) -> Option<End> {
        let publishing = self.settlements.is_publishing();
        let end = tokio::select! {
            biased;
            () = &mut cancellation => {
                self.diverge(Divergence::StoppedLocally);
                Some(End::Interrupted(InterruptStage::DuringScript))
            },
            () = &mut deadline, if ctx.poll_deadline => {
                Some(self.observe_deadline(DeadlineSource::Driver, ctx.cancel, ctx.observer))
            },
            Some(notice) = self.settlements.notices.recv() => {
                self.settlements.account(&notice);
                self.budget.over_limit().map(End::Breach)
            },
            // Commits can publish while the runner's sink has no capacity.
            published = async { self.settlements.publishing.as_mut().expect("active publication").await }, if publishing => {
                self.settlements.publishing = None;
                self.finish_abandoned_publication(&published, None);
                None
            },
            Some(joined) = self.running.tasks.join_next_with_id(), if !publishing => {
                self.complete(joined).await
            },
            Some(joined) = self.running.pending_publications.join_next_with_id(), if !publishing => {
                self.complete(joined).await
            },
            Some(cancelled) = self.admissions.queued_cancels.join_next(), if !publishing => {
                self.settle_queued_cancel(cancelled).await
            },
            event = next_observed_event(script, ctx.observer), if !publishing => {
                match event {
                    Some(RunEvent {
                        event: ScriptEvent::Call(call),
                        ..
                    }) => self.admit(call),
                    other => {
                        return Some(self.handle_script_end(
                            other,
                            script.is_vm(),
                            ctx.cancel,
                            ctx.observer,
                        ));
                    },
                }
            },
        };
        if end.is_some() {
            script.abort();
        }
        end
    }

    fn check_before_start(&mut self, cancel: Option<&CancelSignal>) -> Option<End> {
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return Some(End::Interrupted(InterruptStage::BeforeScript));
        }
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayCursor::has_insufficient_after_script_timeline)
        {
            return Some(End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::INSUFFICIENT_TIMELINE.to_owned(),
            }));
        }
        None
    }

    async fn prepare_tick(&mut self, cancel: Option<&CancelSignal>) -> Option<End> {
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return Some(End::Interrupted(InterruptStage::DuringScript));
        }
        self.start_abandoned_publication();
        if !self.settlements.is_publishing()
            && let Some(end) = self.start_ready().await
        {
            return Some(end);
        }
        if self.interrupted_replay_exhausted() {
            return Some(End::Interrupted(InterruptStage::DuringScript));
        }
        if self.wall_clock_replay_exhausted() {
            return Some(End::Breach(BudgetKind::WallClock));
        }
        None
    }

    fn observe_deadline(
        &mut self,
        source: DeadlineSource,
        cancel: Option<&CancelSignal>,
        observer: &dyn DriverObserver,
    ) -> End {
        observer.deadline_ready(source);
        let end = self.deadline_end(cancel);
        observer.deadline_resolved(source, &end);
        end
    }

    fn handle_script_end(
        &mut self,
        event: Option<RunEvent>,
        is_vm: bool,
        cancel: Option<&CancelSignal>,
        observer: &dyn DriverObserver,
    ) -> End {
        let Some(event) = event else {
            return if self.waiting_on_unresolved_replay_evidence() {
                End::ReplayMiss(ReplayMiss {
                    node_id: "<run>".to_owned(),
                    reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
                })
            } else {
                End::Internal("the script runtime stopped unexpectedly".to_string())
            };
        };
        let ScriptEvent::Finished(result) = event.event else {
            unreachable!("calls are handled before script termination");
        };
        if !is_vm && matches!(result, Err(ScriptError::Cancelled)) {
            self.diverge(Divergence::StoppedLocally);
            return End::Interrupted(InterruptStage::DuringScript);
        }
        if self.is_managed_vm_replay()
            && matches!(result, Err(ScriptError::Timeout { phase: "run()", .. }))
        {
            return self.observe_deadline(DeadlineSource::Watchdog, cancel, observer);
        }
        if self
            .replay
            .as_ref()
            .is_some_and(|replay| replay.has_unconsumed_on_finish(result.is_ok()))
        {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: "run() finished before consuming the recorded calls".to_owned(),
            });
        }
        End::Script(result, event.thrown)
    }
}

async fn wait_for_cancel(cancel: Option<&CancelSignal>) {
    if let Some(cancel) = cancel {
        cancel.cancelled().await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn next_observed_event(
    script: &mut ScriptRun,
    observer: &dyn DriverObserver,
) -> Option<RunEvent> {
    let event = script.next_with_throw().await;
    if event
        .as_ref()
        .is_some_and(|event| observer.holds_event(&event.event))
    {
        std::future::pending::<()>().await;
    }
    event
}
