//! Mutable run driver coordinating admission, dispatch, settlement, and cutoff.

mod admissions;
mod admit;
mod cutoff;
mod dispatch;
mod drive;
mod prepare;
mod replay_queue;
mod settle;
mod settlements;
mod strict_match;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::{Id, JoinSet};
use tokio::time::Instant;

use super::call::CallEnv;
use super::custom_timing::CompletedCall;
use super::tape::{CallLine, OrderedCall, Publication};
use super::{
    Divergence, End, InterruptStage, ReplayMiss, ReplayTape, Running, ScriptRunInputs, ScriptRunner,
};
use crate::agent::{BudgetScope, CancelSignal};
use crate::events::{BudgetKind, NodeFailure};
use crate::script::HostKind;
use admissions::{CallAdmissions, PendingCalls};
use settlements::Settlements;

/// The mutable state of one run: queue, running tasks, counters.
pub(in crate::execution::script_run) struct Driver<'a> {
    pub(in crate::execution::script_run) runner: &'a ScriptRunner,
    pub(in crate::execution::script_run) env: Arc<CallEnv>,
    pub(in crate::execution::script_run) budget: Arc<BudgetScope>,
    pub(in crate::execution::script_run) deadline_at: Instant,
    wall_clock_at: Option<Instant>,
    cancel: Option<CancelSignal>,
    run_id: String,
    pub(in crate::execution::script_run) max_agent_calls: u32,
    max_cmd_calls: Option<u32>,
    /// Zero without a `git` block, where no worktree call can be made.
    max_worktrees: u32,
    max_parallel: usize,
    pub(in crate::execution::script_run) agent_calls: u32,
    pub(in crate::execution::script_run) cmd_calls: u32,
    worktree_calls: u32,
    /// Admission order also lets a cancel notification remove its own call.
    pub(in crate::execution::script_run) pending: PendingCalls,
    pub(in crate::execution::script_run) admissions: CallAdmissions,
    next_call_id: u64,
    queued_cancels: JoinSet<u64>,
    pub(in crate::execution::script_run) tasks: JoinSet<CompletedCall>,
    agent_cutoff: watch::Sender<Option<String>>,
    pending_publications: JoinSet<CompletedCall>,
    pub(in crate::execution::script_run) running: HashMap<Id, Running>,
    undispatched: Option<Box<(Running, NodeFailure)>>,
    pub(in crate::execution::script_run) settlements: Settlements,
    recorded_budget_cause: bool,
    pub(in crate::execution::script_run) failed: Vec<String>,
    pub(in crate::execution::script_run) refused_worktrees: HashSet<String>,
    pub(in crate::execution::script_run) replay: Option<ReplayTape>,
    pub(in crate::execution::script_run) managed_vm_replay: bool,
    pub(in crate::execution::script_run) publications: VecDeque<Publication>,
    pub(in crate::execution::script_run) ordered_calls: HashMap<String, OrderedCall>,
    /// Recorded run events publish with the ordered schedule.
    pub(in crate::execution::script_run) publishes_run_events: bool,
    /// Set only through `diverge`; trailing shutdown events need it unset.
    diverged: Option<Divergence>,
    legacy_cutoffs: Vec<(usize, Running, Box<CallLine>)>,
    ordinary_call_names: HashMap<String, HostKind>,
    refused_call_names: HashSet<String>,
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
        let limits = &inputs.spec.budget;
        let budget = BudgetScope::new(
            limits.max_total_tokens.unwrap_or(0),
            limits.max_cost_usd,
            0,
            None,
        );
        let env = Self::call_env(runner, inputs, &budget);
        let mut replay = inputs.tape.replay.clone();
        let publications = replay
            .as_mut()
            .map_or_else(VecDeque::new, ReplayTape::take_publications);
        let deadline_at = inputs.started_at + Duration::from_secs(limits.timeout_secs);
        let settlements = Settlements::new(Arc::clone(&budget), deadline_at);
        Self {
            runner,
            env,
            budget,
            deadline_at,
            wall_clock_at: None,
            cancel: None,
            run_id: inputs.run_id.clone(),
            max_agent_calls: limits.max_agent_calls,
            max_cmd_calls: limits.max_cmd_calls,
            max_worktrees: inputs.spec.git.as_ref().map_or(0, |git| git.max_worktrees),
            max_parallel: runner.config.max_parallel_calls.max(1),
            agent_calls: 0,
            cmd_calls: 0,
            worktree_calls: 0,
            pending: PendingCalls::default(),
            admissions: CallAdmissions::default(),
            next_call_id: 0,
            queued_cancels: JoinSet::new(),
            tasks: JoinSet::new(),
            agent_cutoff: watch::channel(None).0,
            pending_publications: JoinSet::new(),
            running: HashMap::new(),
            undispatched: None,
            settlements,
            recorded_budget_cause: false,
            failed: Vec::new(),
            refused_worktrees: HashSet::new(),
            replay,
            managed_vm_replay: false,
            publications,
            ordered_calls: HashMap::new(),
            publishes_run_events: false,
            diverged: None,
            legacy_cutoffs: Vec::new(),
            ordinary_call_names: HashMap::new(),
            refused_call_names: HashSet::new(),
        }
    }

    /// Record that the published run left the recording; the first reason is kept.
    pub(in crate::execution::script_run) fn diverge(&mut self, why: Divergence) {
        if self.diverged.is_none() {
            tracing::debug!(
                target: "orno_core::execution::script_run",
                divergence = ?why,
                "replay left the recorded timeline"
            );
            self.diverged = Some(why);
        }
    }

    fn deadline_end(&mut self, cancel: Option<&CancelSignal>) -> End {
        self.diverge(Divergence::StoppedLocally);
        if self.managed_vm_replay && cancel.is_some_and(CancelSignal::is_cancelled) {
            return End::Interrupted(InterruptStage::DuringScript);
        }
        self.wall_clock_at = Some(Instant::now());
        // An outstanding reply cannot establish that the VM is waiting for that reply.
        if !self.managed_vm_replay && self.waiting_on_unresolved_replay_evidence() {
            return End::ReplayMiss(ReplayMiss {
                node_id: "<run>".to_owned(),
                reason: ReplayTape::UNRESOLVED_FRONTIER.to_owned(),
            });
        }
        End::Breach(BudgetKind::WallClock)
    }

    fn is_offline_replay(&self) -> bool {
        self.replay.as_ref().is_some_and(ReplayTape::is_offline)
    }

    pub(in crate::execution::script_run) fn replays_during_script_interruption(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayTape::is_during_script_interruption)
    }

    fn waiting_on_unresolved_replay_evidence(&self) -> bool {
        self.replay.as_ref().is_some_and(|tape| {
            tape.has_after_script_queue()
                && (tape.unused() > 0
                    || tape.next_queued_call().is_some()
                    || (!self.publications.is_empty() && !self.ordered_cutoff_pending()))
        }) && self.tasks.is_empty()
            && self.pending_publications.is_empty()
            && self.settlements.pending.is_empty()
            && self.pending.is_empty()
    }

    fn replay_idle(&self) -> bool {
        self.replay.as_ref().is_some_and(|tape| tape.unused() == 0)
            && self.publications.is_empty()
            && self.ordered_calls.is_empty()
            && self.pending.is_empty()
            && self.running.is_empty()
            && self.tasks.is_empty()
            && self.pending_publications.is_empty()
            && self.settlements.pending.is_empty()
    }

    fn interrupted_replay_exhausted(&self) -> bool {
        self.replays_during_script_interruption() && self.replay_idle()
    }

    fn wall_clock_replay_exhausted(&self) -> bool {
        self.replay
            .as_ref()
            .is_some_and(ReplayTape::is_wall_clock_breach)
            && self.replay_idle()
    }

    /// The replay stopped where the recording ended, so nothing remains
    /// that the recorded trailing shutdown events could have preceded.
    pub(in crate::execution::script_run) fn reached_recorded_end(&self, end: &End) -> bool {
        self.replay.as_ref().is_some_and(|tape| {
            tape.is_offline() && tape.unused() == 0 && tape.next_queued_call().is_none()
        }) && self.diverged.is_none()
            && self.publications.is_empty()
            && self.ordered_calls.is_empty()
            && !matches!(
                end,
                End::ReplayMiss(_)
                    | End::Internal(_)
                    | End::DispatchFailed(_)
                    | End::StartupDeadline
            )
    }
}
