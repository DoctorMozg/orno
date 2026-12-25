//! Token, cost and tool-call accounting shared down a subagent tree.
//!
//! Each loop owns one [`BudgetScope`] linked to its parent's. Spend is
//! charged to the scope and every ancestor, and every limit up the chain
//! is checked, so a grandchild cannot outspend the root. Iterations are
//! deliberately not shared: each loop keeps its own `max_iterations`.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use crate::events::BudgetKind;

/// Cost is counted in whole nano-dollars so the shared counter can be an
/// integer atomic; a float sum would depend on the order children finish.
const NANOS_PER_USD: f64 = 1e9;

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "clamped to >= 0 first, and float-to-int casts saturate"
)]
fn usd_to_nanos(usd: f64) -> u64 {
    (usd.max(0.0) * NANOS_PER_USD).round() as u64
}

/// Adds `delta` without wrapping and returns this charge's own old value plus
/// `delta`: a re-load could see a concurrent charger's later add.
fn saturating_fetch_add(counter: &AtomicU64, delta: u64) -> u64 {
    let old = counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            Some(old.saturating_add(delta))
        })
        .unwrap_or_else(|old| old);
    old.saturating_add(delta)
}

#[expect(
    clippy::cast_precision_loss,
    reason = "only a reporting figure; limits are compared as integers"
)]
fn nanos_to_usd(nanos: u64) -> f64 {
    nanos as f64 / NANOS_PER_USD
}

/// Counters and limits for one loop plus the chain of its ancestors.
/// A limit of `0` (`None` for cost) means unbounded, matching `AgentPolicy`.
#[derive(Debug)]
pub struct BudgetScope {
    max_tokens: u64,
    max_cost_nanos: Option<u64>,
    max_tool_calls: u32,
    tokens: AtomicU64,
    raw_tokens: AtomicU64,
    input_tokens: AtomicU64,
    output_tokens: AtomicU64,
    cache_read_tokens: AtomicU64,
    cache_write_tokens: AtomicU64,
    cost_nanos: AtomicU64,
    spend: Mutex<()>,
    tool_calls: AtomicU32,
    /// Calls held back for this loop's own final answer.
    reserved_tool_calls: AtomicU32,
    node_id: Option<String>,
    first_breach: OnceLock<(BudgetKind, Option<String>)>,
    parent: Option<Arc<BudgetScope>>,
}

impl BudgetScope {
    /// Open a scope under `parent` (or a root scope when `None`).
    #[must_use]
    pub fn new(
        max_tokens: u64,
        max_cost_usd: Option<f64>,
        max_tool_calls: u32,
        parent: Option<Arc<BudgetScope>>,
    ) -> Arc<Self> {
        Self::new_inner(max_tokens, max_cost_usd, max_tool_calls, None, parent)
    }

    /// Open an unbounded child scope tagged with `node_id` so root token/cost
    /// breaches record the first offending call.
    #[cfg_attr(
        not(feature = "script"),
        expect(dead_code, reason = "per-node attribution only serves script_run")
    )]
    #[must_use]
    pub(crate) fn for_node(node_id: impl Into<String>, parent: Arc<BudgetScope>) -> Arc<Self> {
        Self::new_inner(0, None, 0, Some(node_id.into()), Some(parent))
    }

    fn new_inner(
        max_tokens: u64,
        max_cost_usd: Option<f64>,
        max_tool_calls: u32,
        node_id: Option<String>,
        parent: Option<Arc<BudgetScope>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            max_tokens,
            max_cost_nanos: max_cost_usd.map(usd_to_nanos),
            max_tool_calls,
            tokens: AtomicU64::new(0),
            raw_tokens: AtomicU64::new(0),
            input_tokens: AtomicU64::new(0),
            output_tokens: AtomicU64::new(0),
            cache_read_tokens: AtomicU64::new(0),
            cache_write_tokens: AtomicU64::new(0),
            cost_nanos: AtomicU64::new(0),
            spend: Mutex::new(()),
            tool_calls: AtomicU32::new(0),
            reserved_tool_calls: AtomicU32::new(0),
            node_id,
            first_breach: OnceLock::new(),
            parent,
        })
    }

    /// First tagged node whose charge pushed the root scope over its token or cost limit.
    #[cfg_attr(
        not(feature = "script"),
        expect(dead_code, reason = "breach attribution only serves script_run")
    )]
    #[must_use]
    pub(crate) fn first_breach_node(&self) -> Option<String> {
        let root = self.chain().last().expect("the chain includes self");
        root.first_breach
            .get()
            .and_then(|(_, node_id)| node_id.clone())
    }

    /// USD spent by this loop and its descendants.
    #[must_use]
    pub fn cost_used_usd(&self) -> f64 {
        nanos_to_usd(self.cost_nanos.load(Ordering::Relaxed))
    }

    /// Smallest cost allowance left anywhere on the chain, in USD; `None`
    /// when no scope on it is bounded.
    #[must_use]
    pub fn cost_remaining_usd(&self) -> Option<f64> {
        self.chain()
            .filter_map(|s| {
                let max = s.max_cost_nanos?;
                Some(max.saturating_sub(s.cost_nanos.load(Ordering::Relaxed)))
            })
            .min()
            .map(nanos_to_usd)
    }

    /// True when any scope on the chain has spent its whole cost limit.
    #[must_use]
    pub fn cost_exhausted(&self) -> bool {
        self.chain().any(|s| {
            s.max_cost_nanos
                .is_some_and(|max| s.cost_nanos.load(Ordering::Relaxed) >= max)
        })
    }

    /// The limit this scope has spent past, if any. Checks this scope only:
    /// the owner of a root scope asks after the fact, while a loop learns of
    /// a breach from the `Err` its own charge returns.
    #[must_use]
    pub fn over_limit(&self) -> Option<BudgetKind> {
        if self.parent.is_none() {
            return self.first_breach.get().map(|(kind, _)| *kind);
        }
        if self.max_tokens > 0 && self.tokens_used() > self.max_tokens {
            return Some(BudgetKind::Tokens);
        }
        let over_cost = self
            .max_cost_nanos
            .is_some_and(|max| self.cost_nanos.load(Ordering::Relaxed) > max);
        over_cost.then_some(BudgetKind::Cost)
    }

    /// Charge `usd` to this scope and all ancestors.
    ///
    /// Errors: [`BudgetKind::Cost`] when any scope on the chain is over its limit.
    pub fn charge_cost(&self, usd: f64) -> Result<(), BudgetKind> {
        let delta = usd_to_nanos(usd);
        let _spend = self.lock_spend();
        let node_id = self.charging_node_id();
        let mut over = false;
        for scope in self.chain() {
            let spent = saturating_fetch_add(&scope.cost_nanos, delta);
            let crossed = scope.max_cost_nanos.is_some_and(|max| spent > max);
            if crossed && scope.parent.is_none() {
                drop(
                    scope
                        .first_breach
                        .set((BudgetKind::Cost, node_id.map(str::to_owned))),
                );
            }
            over |= crossed;
        }
        if over { Err(BudgetKind::Cost) } else { Ok(()) }
    }

    /// Budget tokens (price-weighted when the agent has a cache price)
    /// spent by this loop and its descendants.
    #[must_use]
    pub fn tokens_used(&self) -> u64 {
        self.tokens.load(Ordering::Relaxed)
    }

    /// Raw provider token totals reported for this loop and its descendants.
    #[must_use]
    pub fn raw_tokens_used(&self) -> u64 {
        self.raw_tokens.load(Ordering::Relaxed)
    }

    /// Record a response's raw provider total on this scope and all
    /// ancestors. Reporting only: limits apply to [`BudgetScope::charge_tokens`].
    pub fn record_raw_tokens(&self, raw: u64) {
        for scope in self.chain() {
            saturating_fetch_add(&scope.raw_tokens, raw);
        }
    }

    /// Prompt tokens spent by this loop and its descendants.
    #[must_use]
    pub fn input_tokens_used(&self) -> u64 {
        self.input_tokens.load(Ordering::Relaxed)
    }

    /// Completion tokens spent by this loop and its descendants.
    #[must_use]
    pub fn output_tokens_used(&self) -> u64 {
        self.output_tokens.load(Ordering::Relaxed)
    }

    /// Record the prompt/completion split of a response on this scope and
    /// all ancestors. Reporting only: limits are enforced on the total by
    /// [`BudgetScope::charge_tokens`].
    pub fn record_split(&self, input: u64, output: u64) {
        for scope in self.chain() {
            scope.input_tokens.fetch_add(input, Ordering::Relaxed);
            scope.output_tokens.fetch_add(output, Ordering::Relaxed);
        }
    }

    /// Prompt tokens served from a provider cache for this loop and its descendants.
    #[must_use]
    pub fn cache_read_tokens_used(&self) -> u64 {
        self.cache_read_tokens.load(Ordering::Relaxed)
    }

    /// Prompt tokens written to a provider cache for this loop and its descendants.
    #[must_use]
    pub fn cache_write_tokens_used(&self) -> u64 {
        self.cache_write_tokens.load(Ordering::Relaxed)
    }

    /// Record a response's cache reads and writes on this scope and all
    /// ancestors. Reporting only, like [`BudgetScope::record_split`].
    pub fn record_cache(&self, read: u64, write: u64) {
        for scope in self.chain() {
            scope.cache_read_tokens.fetch_add(read, Ordering::Relaxed);
            scope.cache_write_tokens.fetch_add(write, Ordering::Relaxed);
        }
    }

    /// Smallest token allowance left anywhere on the chain, `None` when
    /// no scope on it is bounded.
    #[must_use]
    pub fn tokens_remaining(&self) -> Option<u64> {
        let own = (self.max_tokens > 0).then(|| self.max_tokens.saturating_sub(self.tokens_used()));
        let inherited = self.parent.as_deref().and_then(Self::tokens_remaining);
        match (own, inherited) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Charge `delta` tokens to this scope and all ancestors.
    ///
    /// Errors: [`BudgetKind::Tokens`] when any scope on the chain is over its limit.
    pub fn charge_tokens(&self, delta: u64) -> Result<(), BudgetKind> {
        let _spend = self.lock_spend();
        let node_id = self.charging_node_id();
        let mut over = false;
        for scope in self.chain() {
            let used = saturating_fetch_add(&scope.tokens, delta);
            let crossed = scope.max_tokens > 0 && used > scope.max_tokens;
            if crossed && scope.parent.is_none() {
                drop(
                    scope
                        .first_breach
                        .set((BudgetKind::Tokens, node_id.map(str::to_owned))),
                );
            }
            over |= crossed;
        }
        if over {
            Err(BudgetKind::Tokens)
        } else {
            Ok(())
        }
    }

    /// Smallest tool-call allowance left anywhere on the chain, `None` when
    /// no scope on it is bounded.
    #[must_use]
    pub fn tool_calls_remaining(&self) -> Option<u32> {
        let own = (self.max_tool_calls > 0).then(|| {
            self.max_tool_calls
                .saturating_sub(self.tool_calls.load(Ordering::Relaxed))
        });
        let inherited = self.parent.as_deref().and_then(Self::tool_calls_remaining);
        match (own, inherited) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Hold one tool call back for this loop's final answer.
    pub fn reserve_tool_call(&self) {
        self.reserved_tool_calls.store(1, Ordering::Relaxed);
    }

    /// Calls this loop can still make while every scope on the chain keeps
    /// what it and its descendants hold back; `None` when none is bounded.
    /// `spend_own_reserve` lets the loop's final answer use its own hold.
    #[must_use]
    pub fn tool_calls_free(&self, spend_own_reserve: bool) -> Option<u32> {
        let mut held = 0u32;
        let mut free: Option<u32> = None;
        for (i, scope) in self.chain().enumerate() {
            if i > 0 || !spend_own_reserve {
                held = held.saturating_add(scope.reserved_tool_calls.load(Ordering::Relaxed));
            }
            if scope.max_tool_calls > 0 {
                let left = scope
                    .max_tool_calls
                    .saturating_sub(scope.tool_calls.load(Ordering::Relaxed))
                    .saturating_sub(held);
                free = Some(free.map_or(left, |f| f.min(left)));
            }
        }
        free
    }

    /// Count one tool call against this scope and all ancestors.
    ///
    /// Errors: [`BudgetKind::ToolCalls`] when any scope on the chain is over its limit.
    pub fn charge_tool_call(&self) -> Result<(), BudgetKind> {
        let mut over = false;
        for scope in self.chain() {
            let used = scope
                .tool_calls
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            over |= scope.max_tool_calls > 0 && used > scope.max_tool_calls;
        }
        if over {
            Err(BudgetKind::ToolCalls)
        } else {
            Ok(())
        }
    }

    fn chain(&self) -> impl Iterator<Item = &BudgetScope> {
        std::iter::successors(Some(self), |s| s.parent.as_deref())
    }

    fn charging_node_id(&self) -> Option<&str> {
        self.chain().find_map(|scope| scope.node_id.as_deref())
    }

    pub(crate) fn lock_spend(&self) -> Option<MutexGuard<'_, ()>> {
        let root = self.chain().last().expect("the chain includes self");
        (root.max_tokens > 0 || root.max_cost_nanos.is_some())
            .then(|| root.spend.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

#[cfg(test)]
mod tests;
