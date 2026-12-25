//! Main ordered select loop for [`Driver`].

use std::pin::pin;
use std::sync::Arc;

use super::super::observer::DeadlineSource;
use super::super::{
    Divergence, End, InterruptStage, ReplayMiss, ReplayTape, ScriptRunInputs, run_params,
};
use super::Driver;
use crate::agent::CancelSignal;
use crate::error::ScriptError;
use crate::events::BudgetKind;
use crate::script::{RunParams, ScriptEvent, ScriptRun};

impl Driver<'_> {
    #[expect(
        clippy::too_many_lines,
        reason = "single ordered select for all driver events"
    )]
    pub(in crate::execution::script_run) async fn drive(
        &mut self,
        start: impl FnOnce(RunParams) -> Result<ScriptRun, ScriptError>,
        inputs: &ScriptRunInputs,
        cancel: Option<&CancelSignal>,
    ) -> End {
        if cancel.is_some_and(CancelSignal::is_cancelled) {
            self.diverge(Divergence::StoppedLocally);
            return End::Interrupted(InterruptStage::BeforeScript);
        }
        if self
            .replay
            .as_ref()
            .is_some_and(ReplayTape::has_insufficient_after_script_timeline)
        {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::INSUFFICIENT_TIMELINE.to_owned(),
            });
        }
        let cancellation = async {
            if let Some(cancel) = cancel {
                cancel.cancelled().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let mut cancellation = pin!(cancellation);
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
        let poll_deadline = observer.polls_deadline();

        loop {
            if cancel.is_some_and(CancelSignal::is_cancelled) {
                self.diverge(Divergence::StoppedLocally);
                script.abort();
                return End::Interrupted(InterruptStage::DuringScript);
            }
            self.start_abandoned_publication();
            let publishing = self.settlements.publishing.is_some();
            if !publishing && let Some(end) = self.start_ready().await {
                script.abort();
                return end;
            }
            if self.interrupted_replay_exhausted() {
                script.abort();
                return End::Interrupted(InterruptStage::DuringScript);
            }
            if self.wall_clock_replay_exhausted() {
                script.abort();
                return End::Breach(BudgetKind::WallClock);
            }
            tokio::select! {
                biased;
                () = &mut cancellation => {
                    self.diverge(Divergence::StoppedLocally);
                    script.abort();
                    return End::Interrupted(InterruptStage::DuringScript);
                },
                () = &mut deadline, if poll_deadline => {
                    observer.deadline_ready(DeadlineSource::Driver);
                    let end = self.deadline_end(cancel);
                    observer.deadline_resolved(DeadlineSource::Driver, &end);
                    script.abort();
                    return end;
                },
                Some(notice) = self.settlements.notices.recv() => {
                    self.account_settlement(&notice);
                    if let Some(kind) = self.budget.over_limit() {
                        script.abort();
                        return End::Breach(kind);
                    }
                },
                // Commits can publish while the runner's sink has no capacity.
                published = async { self.settlements.publishing.as_mut().expect("active publication").await }, if publishing => {
                    self.settlements.publishing = None;
                    self.finish_abandoned_publication(&published, None);
                },
                Some(joined) = self.tasks.join_next_with_id(), if !publishing => {
                    if let Some(end) = self.complete(joined).await {
                        script.abort();
                        return end;
                    }
                },
                Some(joined) = self.pending_publications.join_next_with_id(), if !publishing => {
                    if let Some(end) = self.complete(joined).await {
                        script.abort();
                        return end;
                    }
                },
                Some(cancelled) = self.queued_cancels.join_next(), if !publishing => {
                    if let Some(end) = self.settle_queued_cancel(cancelled).await {
                        script.abort();
                        return end;
                    }
                },
                event = async {
                    let event = script.next_with_throw().await;
                    if event.as_ref().is_some_and(|event| observer.holds_event(&event.event)) {
                        std::future::pending::<()>().await;
                    }
                    event
                }, if !publishing => {
                    let Some(event) = event else {
                        if self.waiting_on_unresolved_replay_evidence() {
                            return End::ReplayMiss(ReplayMiss {
                                node_id: "<run>".to_owned(),
                                reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
                            });
                        }
                        return End::Internal("the script runtime stopped unexpectedly".to_string());
                    };
                    match event.event {
                        ScriptEvent::Call(call) => {
                            if let Some(end) = self.admit(call) {
                                script.abort();
                                return end;
                            }
                        }
                        ScriptEvent::Finished(result) => {
                            if !script.is_vm() && matches!(result, Err(ScriptError::Cancelled)) {
                                self.diverge(Divergence::StoppedLocally);
                                return End::Interrupted(InterruptStage::DuringScript);
                            }
                            if self.managed_vm_replay
                                && matches!(result, Err(ScriptError::Timeout { phase: "run()", .. }))
                            {
                                observer.deadline_ready(DeadlineSource::Watchdog);
                                let end = self.deadline_end(cancel);
                                observer.deadline_resolved(DeadlineSource::Watchdog, &end);
                                return end;
                            }
                            if let Some(tape) = self.replay.as_ref()
                                && tape.is_offline()
                                && if tape.interrupt_stage().is_some()
                                    || tape.is_wall_clock_breach()
                                {
                                    tape.unused() > 0
                                        || tape.next_queued_call().is_some()
                                        || (!self.publications.is_empty() && !self.ordered_cutoff_pending())
                                } else {
                                    result.is_ok() && tape.unused() > 0
                                }
                            {
                                return End::ReplayMiss(ReplayMiss {
                                    node_id: "<run>".to_owned(),
                                    reason: "run() finished before consuming the recorded calls".to_owned(),
                                });
                            }
                            return End::Script(result, event.thrown);
                        },
                    }
                },
            }
        }
    }
}
