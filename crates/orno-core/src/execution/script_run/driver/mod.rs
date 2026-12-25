//! Mutable run driver coordinating admission, dispatch, settlement, and cutoff.

mod admissions;
mod admit;
mod cutoff;
mod dispatch;
mod drive;
mod limits;
mod prepare;
mod replay;
mod running;
mod settle;
mod settlements;

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::call::CallEnv;
use super::{
    Divergence, End, InterruptStage, QueuedCall, ReplayMiss, ReplayTape, ScriptRunInputs,
    ScriptRunner,
};
use crate::agent::{BudgetScope, CancelSignal};
use crate::events::BudgetKind;
use admissions::AdmissionQueue;
use limits::RunLimits;
pub(in crate::execution::script_run) use replay::ReplayCursor;
use running::RunningCalls;
use settlements::SettlementLedger;

/// The mutable state of one run, split across disjoint collaborators so
/// `Driver::drive`'s `select!` can borrow each subsystem independently.
pub(in crate::execution::script_run) struct Driver<'a> {
    pub(in crate::execution::script_run) runner: &'a ScriptRunner,
    pub(in crate::execution::script_run) env: Arc<CallEnv>,
    pub(in crate::execution::script_run) budget: Arc<BudgetScope>,
    pub(in crate::execution::script_run) deadline_at: Instant,
    wall_clock_at: Option<Instant>,
    cancel: Option<CancelSignal>,
    run_id: String,
    pub(in crate::execution::script_run) limits: RunLimits,
    pub(in crate::execution::script_run) admissions: AdmissionQueue,
    pub(in crate::execution::script_run) running: RunningCalls,
    pub(in crate::execution::script_run) settlements: SettlementLedger,
    /// Present only when replaying or resuming a recording.
    pub(in crate::execution::script_run) replay: Option<ReplayCursor>,
}

impl<'a> Driver<'a> {
    fn call_env(
        runner: &ScriptRunner,
        inputs: &ScriptRunInputs,
        budget: &Arc<BudgetScope>,
    ) -> Arc<CallEnv> {
        Arc::new(CallEnv {
            run_id: inputs.run_id.clone(),
            spec: Arc::clone(&inputs.spec),
            registry: Arc::clone(&runner.registry),
            sink: Arc::clone(&runner.sink),
            redactor: Arc::clone(&runner.redactor),
            budget: Arc::clone(budget),
            max_output_bytes: runner.config.max_output_bytes,
            max_node_output_bytes: runner.config.max_node_output_bytes,
            plan_value: inputs.plan_value.clone(),
            recorder: inputs.tape.recorder.clone(),
            observer: Arc::clone(&runner.observer),
        })
    }

    pub(in crate::execution::script_run) fn new(
        runner: &'a ScriptRunner,
        inputs: &ScriptRunInputs,
    ) -> Self {
        let budget_spec = &inputs.spec.budget;
        let budget = BudgetScope::new(
            budget_spec.max_total_tokens.unwrap_or(0),
            budget_spec.max_cost_usd,
            0,
            None,
        );
        let env = Self::call_env(runner, inputs, &budget);
        let replay = inputs.tape.replay.clone().map(ReplayCursor::new);
        let deadline_at = inputs.started_at + Duration::from_secs(budget_spec.timeout_secs);
        let settlements = SettlementLedger::new(Arc::clone(&budget), deadline_at);
        Self {
            runner,
            env,
            budget,
            deadline_at,
            wall_clock_at: None,
            cancel: None,
            run_id: inputs.run_id.clone(),
            limits: RunLimits::new(&inputs.spec, runner.config.max_parallel_calls),
            admissions: AdmissionQueue::default(),
            running: RunningCalls::new(),
            settlements,
            replay,
        }
    }

    /// Record that the published run left the recording; the first reason is kept.
    fn diverge(&mut self, why: Divergence) {
        if let Some(replay) = &mut self.replay {
            replay.diverge(why);
        }
    }

    fn deadline_end(&mut self, cancel: Option<&CancelSignal>) -> End {
        let managed_vm_replay = self.is_managed_vm_replay();
        self.diverge(Divergence::StoppedLocally);
        if managed_vm_replay && cancel.is_some_and(CancelSignal::is_cancelled) {
            return End::Interrupted(InterruptStage::DuringScript);
        }
        self.wall_clock_at = Some(Instant::now());
        // An outstanding reply cannot establish that the VM is waiting for that reply.
        if !managed_vm_replay && self.waiting_on_unresolved_replay_evidence() {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
            });
        }
        End::Breach(BudgetKind::WallClock)
    }

    pub(in crate::execution::script_run) fn is_offline_replay(&self) -> bool {
        self.replay.as_ref().is_some_and(ReplayCursor::is_offline)
    }

    fn is_managed_vm_replay(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayCursor::is_managed_vm)
    }

    fn replays_during_script_interruption(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayCursor::is_during_script_interruption)
    }

    fn live_queues_empty(&self) -> bool {
        !self.running.has_in_flight_tasks()
            && self.settlements.has_no_pending()
            && self.admissions.is_empty()
    }

    fn waiting_on_unresolved_replay_evidence(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayCursor::has_unresolved_evidence)
            && self.live_queues_empty()
    }

    fn replay_idle(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayCursor::is_exhausted_idle)
            && self.running.is_idle()
            && self.settlements.has_no_pending()
            && self.admissions.is_empty()
    }

    fn interrupted_replay_exhausted(&self) -> bool {
        self.replays_during_script_interruption() && self.replay_idle()
    }

    fn wall_clock_replay_exhausted(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayCursor::is_wall_clock_breach)
            && self.replay_idle()
    }

    /// The replay stopped where the recording ended, so nothing remains
    /// that the recorded trailing shutdown events could have preceded.
    pub(in crate::execution::script_run) fn reached_recorded_end(&self, end: &End) -> bool {
        self.replay
            .as_ref()
            .is_some_and(|replay| replay.reached_recorded_end(end))
    }

    pub(in crate::execution::script_run) fn queued_evidence(&self) -> Vec<QueuedCall> {
        self.admissions.queued_evidence(&self.env)
    }
}
