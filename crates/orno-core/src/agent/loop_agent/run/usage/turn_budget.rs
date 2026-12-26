//! Turn, tool-call, and completion-token limit calculations for one agent run.

use crate::agent::BudgetScope;
use crate::error::AgentError;
use crate::events::BudgetKind;
use crate::llm::output_schema::final_turn_notice;
use crate::pipeline::{AgentPolicy, OnIterationLimit};

/// Largest remaining token budget sent as `max_tokens`; providers reject caps
/// above a model's output limit, which multi-million run budgets exceed.
const MAX_BUDGET_DERIVED_CAP: u32 = 16_384;

/// Appended to the last tool result before the final turn under `wrap_up`.
pub(super) const WRAP_UP_NOTICE: &str = "This is your last turn: calling a tool on it fails the task. \
     Answer now in plain text with what you have and say what is left unfinished.";

/// Read-only view of a run's turn, tool-call, and completion-token limits.
#[derive(Clone, Copy)]
pub(in crate::agent::loop_agent) struct TurnBudget<'a> {
    budget: &'a BudgetScope,
    policy: &'a AgentPolicy,
    has_output_contract: bool,
}

impl<'a> TurnBudget<'a> {
    pub(in crate::agent::loop_agent::run) fn new(
        budget: &'a BudgetScope,
        policy: &'a AgentPolicy,
        has_output_contract: bool,
    ) -> Self {
        Self {
            budget,
            policy,
            has_output_contract,
        }
    }

    /// Completion cap for the next call: what is left on the tightest limit
    /// up the chain, lowered to `ceiling` when one is given. A spent budget
    /// fails here, before an uncapped, billable call.
    pub(in crate::agent::loop_agent) fn completion_cap(
        self,
        ceiling: Option<u32>,
    ) -> Result<Option<u32>, AgentError> {
        let remaining = match self.budget.tokens_remaining() {
            None => None,
            Some(0) => {
                return Err(AgentError::BudgetExceeded {
                    kind: BudgetKind::Tokens,
                });
            },
            Some(remaining) => Some(u32::try_from(remaining).unwrap_or(u32::MAX)),
        };
        if self.budget.cost_exhausted() {
            return Err(AgentError::BudgetExceeded {
                kind: BudgetKind::Cost,
            });
        }
        Ok(match (remaining, ceiling) {
            (Some(r), Some(c)) => Some(r.min(c)),
            (r, c) => r.or(c),
        })
    }

    /// `max_tokens` for the next conversation turn: explicit caps apply as-is,
    /// while budget-derived caps above [`MAX_BUDGET_DERIVED_CAP`] defer to the
    /// provider default and are still enforced after the response.
    pub(in crate::agent::loop_agent::run) fn turn_max_tokens(
        self,
    ) -> Result<Option<u32>, AgentError> {
        let max_output_tokens = self.policy.max_output_tokens;
        let cap = self.completion_cap(max_output_tokens)?;
        Ok(if max_output_tokens.is_some() {
            cap
        } else {
            cap.filter(|cap| *cap <= MAX_BUDGET_DERIVED_CAP)
        })
    }

    /// Under `output_schema` the last iteration and the last tool call are
    /// kept for `Respond`, so a run that explored too long still answers.
    fn respond_only_at(self, iteration: u32) -> bool {
        self.has_output_contract
            && (iteration.saturating_add(1) >= self.policy.max_iterations
                || self.budget.tool_calls_free(false) == Some(0))
    }

    /// Whether `iteration` is the last one and `on_iteration_limit` asks the
    /// model to answer on it instead of calling more tools.
    fn wraps_up_at(self, iteration: u32) -> bool {
        self.policy.on_iteration_limit == OnIterationLimit::WrapUp
            && iteration.saturating_add(1) == self.policy.max_iterations
    }

    /// The notice for the turn before `next` when `next` is the last one.
    pub(in crate::agent::loop_agent::run) fn last_turn_notice(self, next: u32) -> Option<String> {
        if self.respond_only_at(next) {
            Some(final_turn_notice())
        } else if self.wraps_up_at(next) {
            Some(WRAP_UP_NOTICE.to_owned())
        } else {
            None
        }
    }

    /// Whether a call that would itself hold back `held` calls must not run,
    /// so every loop on the chain keeps a call for its answer. A call the
    /// plain budget cannot fit still fails with `BudgetExceeded`.
    pub(in crate::agent::loop_agent::run) fn kept_for_answers(
        self,
        iteration: u32,
        held: u32,
    ) -> bool {
        if self.respond_only_at(iteration) {
            return true;
        }
        let fits = self
            .budget
            .tool_calls_remaining()
            .is_none_or(|left| left > 0);
        fits && self
            .budget
            .tool_calls_free(false)
            .is_some_and(|free| free <= held)
    }
}
