//! Streamed usage metering and token/cost budget charging.

use std::sync::{Arc, Mutex, PoisonError};

use crate::agent::AgentRequest;
use crate::error::AgentError;
use crate::llm::{LlmResponse, StreamDelta, StreamObserver, Usage};
use crate::middleware::cache::CacheTtl;

use super::super::LoopAgent;
use super::state::RunState;

macro_rules! run_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::agent::loop_agent::run", tracing::Level::WARN, $($tt)*)
    };
}

/// Forwards a streamed turn's text deltas and keeps each attempt's last usage
/// snapshot, so spend the reply never reports (failed attempts, a cut stream) is charged.
pub(super) struct UsageMeter {
    forward: Arc<dyn StreamObserver>,
    attempts: Mutex<Vec<Option<Usage>>>,
}

impl UsageMeter {
    /// A meter for a request that has an observer to stream to.
    pub(super) fn for_stream(forward: Option<&Arc<dyn StreamObserver>>) -> Option<Self> {
        forward.map(|forward| Self {
            forward: Arc::clone(forward),
            attempts: Mutex::new(Vec::new()),
        })
    }

    /// Last usage of every finished attempt, and the latest attempt's last snapshot.
    pub(super) fn spent(&self) -> (Vec<Usage>, Option<Usage>) {
        let attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((latest, finished)) = attempts.split_last() else {
            return (Vec::new(), None);
        };
        (finished.iter().flatten().cloned().collect(), latest.clone())
    }
}

impl StreamObserver for UsageMeter {
    fn on_delta(&self, delta: &StreamDelta) {
        self.forward.on_delta(delta);
    }

    fn on_attempt(&self) {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(None);
    }

    fn on_usage(&self, usage: &Usage) {
        let mut attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        if attempts.is_empty() {
            attempts.push(None);
        }
        if let Some(last) = attempts.last_mut() {
            *last = Some(usage.clone());
        }
    }
}

impl LoopAgent {
    /// `None` without a price. Writes reported without a TTL split are priced
    /// at the agent's `prompt_cache` TTL.
    fn usage_cost(st: &RunState<'_>, usage: &Usage) -> Option<f64> {
        let price = st.req.price?;
        let ttl = st
            .req
            .middleware
            .prompt_cache
            .and_then(|cache| cache.ttl)
            .unwrap_or(CacheTtl::FiveMinutes);
        Some(price.cost_usd_with_write_ttl(usage, ttl))
    }

    /// The reply's usage as events carry it: without cache counts under `pii`.
    pub(super) fn event_usage(req: &AgentRequest, response: &LlmResponse) -> Option<Usage> {
        let mut usage = response.usage.clone();
        if req.middleware.pii.is_some()
            && let Some(usage) = &mut usage
        {
            // Cache counts reveal whether a prompt shares a prefix with earlier ones.
            usage.cache_read_tokens = None;
            usage.cache_write_tokens = None;
            usage.cache_write_1h_tokens = None;
        }
        usage
    }

    pub(super) fn response_cost(st: &RunState<'_>, response: &LlmResponse) -> Option<f64> {
        Self::usage_cost(st, response.usage.as_ref()?)
    }

    /// Charges the attempts a retry replaced, then the reply's usage, which stands for the
    /// winning attempt's snapshots; a reply without usage is charged that attempt's last one.
    pub(super) fn charge_reply(
        st: &RunState<'_>,
        meter: Option<&UsageMeter>,
        response: &LlmResponse,
    ) -> Result<(), AgentError> {
        let (mut spent, winner) = meter.map(UsageMeter::spent).unwrap_or_default();
        if response.usage.is_none()
            && let Some(winner) = winner
        {
            spent.push(winner);
            return Self::charge_spent(st, &spent);
        }
        Self::charge_spent(st, &spent).and(Self::charge_usage(st, response))
    }

    /// Charges each usage in turn, every one of them even after a breach.
    pub(super) fn charge_spent(st: &RunState<'_>, spent: &[Usage]) -> Result<(), AgentError> {
        let mut charged = Ok(());
        for usage in spent {
            charged = charged.and(Self::charge_spend(st, usage));
        }
        charged
    }

    fn charge_spend(st: &RunState<'_>, usage: &Usage) -> Result<(), AgentError> {
        st.budget.record_split(
            u64::from(usage.input_tokens),
            u64::from(usage.output_tokens),
        );
        // Cache counts reveal shared prompt prefixes; skipping them here keeps a
        // pii call's counts out of every scope up the chain, not just its own.
        if st.req.middleware.pii.is_none() {
            st.budget.record_cache(
                u64::from(usage.cache_read_tokens.unwrap_or(0)),
                u64::from(usage.cache_write_tokens.unwrap_or(0)),
            );
        }
        st.budget.record_raw_tokens(usage.raw_total_tokens());
        let charged = st
            .req
            .price
            .map_or(usage.raw_total_tokens(), |price| price.budget_tokens(usage));
        let token_charge = st.budget.charge_tokens(charged);
        let cost_charge = Self::usage_cost(st, usage).map(|cost| st.budget.charge_cost(cost));
        if cost_charge.is_none()
            && let Some(remaining) = st.budget.cost_remaining_usd()
        {
            run_warn!(
                budget.cost_remaining_usd = remaining,
                llm.provider = %st.req.provider,
                llm.model = %st.req.model,
                "agent has no price; cost budget enforcement is degraded for this response",
            );
        }
        token_charge
            .and(cost_charge.unwrap_or(Ok(())))
            .map_err(|kind| AgentError::BudgetExceeded { kind })
    }

    fn charge_usage(st: &RunState<'_>, response: &LlmResponse) -> Result<(), AgentError> {
        if let Some(usage) = &response.usage {
            Self::charge_spend(st, usage)?;
        } else if st.budget.tokens_remaining().is_some() || st.budget.cost_remaining_usd().is_some()
        {
            // Checks the whole chain: an uncapped child still spends its
            // parent's budget, which this response cannot be charged against.
            run_warn!(
                budget.tokens_remaining = st.budget.tokens_remaining(),
                budget.cost_remaining_usd = st.budget.cost_remaining_usd(),
                llm.provider = %st.req.provider,
                llm.model = %st.req.model,
                "provider returned no usage; token and cost budget enforcement is degraded for this response",
            );
        }
        Ok(())
    }
}
