//! Per-run call-count quotas and concurrency limit for [`Driver`](super::Driver).

use crate::events::BudgetKind;
use crate::pipeline::PipelineSpec;
use crate::script::HostKind;

/// Tracks per-kind call counts against the spec's budget and parallelism cap.
pub(in crate::execution::script_run) struct RunLimits {
    pub(in crate::execution::script_run) max_agent_calls: u32,
    max_cmd_calls: Option<u32>,
    /// Zero without a `git` block, where no worktree call can be made.
    max_worktrees: u32,
    max_parallel: usize,
    pub(in crate::execution::script_run) agent_calls: u32,
    pub(in crate::execution::script_run) cmd_calls: u32,
    worktree_calls: u32,
}

impl RunLimits {
    pub(super) fn new(spec: &PipelineSpec, max_parallel_calls: usize) -> Self {
        let limits = &spec.budget;
        Self {
            max_agent_calls: limits.max_agent_calls,
            max_cmd_calls: limits.max_cmd_calls,
            max_worktrees: spec.git.as_ref().map_or(0, |git| git.max_worktrees),
            max_parallel: max_parallel_calls.max(1),
            agent_calls: 0,
            cmd_calls: 0,
            worktree_calls: 0,
        }
    }

    pub(super) fn has_parallel_slot(&self, in_flight: usize) -> bool {
        in_flight < self.max_parallel
    }

    pub(super) fn charge(&mut self, kind: HostKind) -> Option<BudgetKind> {
        let (count, limit, budget_kind) = match kind {
            HostKind::Agent => (
                &mut self.agent_calls,
                Some(self.max_agent_calls),
                BudgetKind::AgentCalls,
            ),
            HostKind::Cmd | HostKind::Custom => (
                &mut self.cmd_calls,
                self.max_cmd_calls,
                BudgetKind::CmdCalls,
            ),
            HostKind::Worktree => (
                &mut self.worktree_calls,
                Some(self.max_worktrees),
                BudgetKind::Worktrees,
            ),
            // Bounded by the spec's `merge_into` and the run's wall clock.
            HostKind::Merge => return None,
        };
        *count += 1;
        limit.is_some_and(|max| *count > max).then_some(budget_kind)
    }

    pub(super) fn refund(&mut self, kind: HostKind) {
        match kind {
            HostKind::Agent => self.agent_calls -= 1,
            HostKind::Cmd | HostKind::Custom => self.cmd_calls -= 1,
            HostKind::Worktree => self.worktree_calls -= 1,
            HostKind::Merge => {},
        }
    }
}
