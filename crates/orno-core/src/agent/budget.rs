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
mod tests {
    use super::*;

    #[test]
    fn descendant_spend_reaches_every_ancestor() {
        let root = BudgetScope::new(100, None, 0, None);
        let child = BudgetScope::new(1_000, None, 0, Some(Arc::clone(&root)));
        let grandchild = BudgetScope::new(1_000, None, 0, Some(Arc::clone(&child)));

        assert!(grandchild.charge_tokens(60).is_ok());
        assert_eq!(root.tokens_used(), 60);
        assert_eq!(child.tokens_used(), 60);
        assert_eq!(grandchild.tokens_remaining(), Some(40));
        assert!(matches!(
            grandchild.charge_tokens(50),
            Err(BudgetKind::Tokens)
        ));
    }

    #[test]
    fn tool_calls_remaining_is_the_tightest_on_the_chain() {
        let root = BudgetScope::new(0, None, 3, None);
        let child = BudgetScope::new(0, None, 10, Some(Arc::clone(&root)));
        assert_eq!(
            BudgetScope::new(0, None, 0, None).tool_calls_remaining(),
            None
        );

        assert!(child.charge_tool_call().is_ok());
        assert_eq!(child.tool_calls_remaining(), Some(2));
        assert!(child.charge_tool_call().is_ok());
        assert!(child.charge_tool_call().is_ok());
        assert_eq!(child.tool_calls_remaining(), Some(0));
    }

    #[test]
    fn every_scope_on_the_chain_keeps_its_hold() {
        let parent = BudgetScope::new(0, None, 4, None);
        parent.reserve_tool_call();
        let child = BudgetScope::new(0, None, 10, Some(Arc::clone(&parent)));
        child.reserve_tool_call();

        assert_eq!(child.tool_calls_free(false), Some(2), "4 minus both holds");
        assert!(child.charge_tool_call().is_ok());
        assert!(child.charge_tool_call().is_ok());
        assert_eq!(child.tool_calls_free(false), Some(0));
        assert_eq!(child.tool_calls_free(true), Some(1), "the child may answer");
        assert!(child.charge_tool_call().is_ok());
        assert_eq!(
            child.tool_calls_free(true),
            Some(0),
            "the parent's hold is untouched"
        );
        assert_eq!(parent.tool_calls_free(true), Some(1));
        assert_eq!(
            BudgetScope::new(0, None, 0, None).tool_calls_free(false),
            None
        );
    }

    #[test]
    fn over_limit_names_the_dimension_that_was_crossed() {
        let scope = BudgetScope::new(10, Some(1.0), 0, None);
        assert_eq!(scope.over_limit(), None);

        assert!(scope.charge_tokens(10).is_ok());
        assert_eq!(
            scope.over_limit(),
            None,
            "spending exactly the limit is fine"
        );

        assert!(scope.charge_tokens(1).is_err());
        assert!(matches!(scope.over_limit(), Some(BudgetKind::Tokens)));
    }

    #[test]
    fn prompt_and_completion_tokens_are_tracked_up_the_chain() {
        let root = BudgetScope::new(0, None, 0, None);
        let child = BudgetScope::new(0, None, 0, Some(Arc::clone(&root)));

        child.record_split(7, 3);

        assert_eq!(
            (root.input_tokens_used(), root.output_tokens_used()),
            (7, 3)
        );
        assert_eq!(
            (child.input_tokens_used(), child.output_tokens_used()),
            (7, 3)
        );
    }

    #[test]
    fn tool_calls_are_counted_transitively() {
        let root = BudgetScope::new(0, None, 2, None);
        let child = BudgetScope::new(0, None, 0, Some(Arc::clone(&root)));

        assert!(root.charge_tool_call().is_ok());
        assert!(child.charge_tool_call().is_ok());
        assert!(matches!(
            child.charge_tool_call(),
            Err(BudgetKind::ToolCalls)
        ));
    }

    #[test]
    fn unbounded_chain_has_no_remaining_limit() {
        let root = BudgetScope::new(0, None, 0, None);
        assert_eq!(root.tokens_remaining(), None);
        assert!(root.charge_tokens(u64::MAX).is_ok());
        assert!(root.charge_tokens(1).is_ok());
        assert_eq!(root.tokens_used(), u64::MAX);
    }

    #[rstest::rstest]
    #[case::unlimited(0, &[(u64::MAX - 1, true), (10, true)])]
    #[case::bounded(
        u64::MAX - 5,
        &[(u64::MAX - 10, true), (10, false), (u64::MAX, false)]
    )]
    fn token_charge_saturates_near_u64_max(#[case] limit: u64, #[case] charges: &[(u64, bool)]) {
        let scope = BudgetScope::new(limit, None, 0, None);
        for &(delta, within) in charges {
            let result = scope.charge_tokens(delta);
            if within {
                assert!(result.is_ok(), "charging {delta}: {result:?}");
            } else {
                assert!(
                    matches!(result, Err(BudgetKind::Tokens)),
                    "charging {delta}: {result:?}"
                );
            }
        }
        assert_eq!(
            scope.tokens_used(),
            u64::MAX,
            "the counter must pin, not wrap"
        );
    }

    #[test]
    fn descendant_cost_reaches_every_ancestor() {
        let root = BudgetScope::new(0, Some(1.0), 0, None);
        let child = BudgetScope::new(0, None, 0, Some(Arc::clone(&root)));

        assert!(child.charge_cost(0.4).is_ok());

        assert!((root.cost_used_usd() - 0.4).abs() < 1e-12);
        assert!((child.cost_used_usd() - 0.4).abs() < 1e-12);
        assert!((child.cost_remaining_usd().unwrap() - 0.6).abs() < 1e-12);
        assert!(matches!(child.charge_cost(0.7), Err(BudgetKind::Cost)));
    }

    #[test]
    fn cost_exactly_at_the_limit_is_not_a_breach_but_exhausts_the_budget() {
        // 0.1 + 0.2 is 0.30000000000000004 as floats; whole nano-dollars
        // keep it equal to the 0.3 limit.
        let scope = BudgetScope::new(0, Some(0.3), 0, None);

        assert!(scope.charge_cost(0.1).is_ok());
        assert!(!scope.cost_exhausted());
        assert!(scope.charge_cost(0.2).is_ok());

        assert!(scope.cost_exhausted());
        assert!(matches!(
            scope.charge_cost(0.000_000_001),
            Err(BudgetKind::Cost)
        ));
    }

    #[test]
    fn unlimited_cost_never_breaches_and_has_no_remaining() {
        let scope = BudgetScope::new(0, None, 0, None);
        assert_eq!(scope.cost_remaining_usd(), None);
        assert!(scope.charge_cost(1e6).is_ok());
        assert!(!scope.cost_exhausted());
    }

    const RACE_LIMIT: u64 = 8;
    const RACERS: usize = 24;
    const ROUNDS: usize = 300;

    /// Releases `RACERS` threads at once on a scope bounded at `RACE_LIMIT`
    /// under an unbounded root, so no spend lock serializes them.
    fn race_unit_charges(
        bounded_child: impl Fn() -> Arc<BudgetScope>,
        charge: impl Fn(&BudgetScope) -> Result<(), BudgetKind> + Sync,
        kind: BudgetKind,
    ) {
        for round in 0..ROUNDS {
            let child = bounded_child();
            let barrier = std::sync::Barrier::new(RACERS);
            let results: Vec<Result<(), BudgetKind>> = std::thread::scope(|s| {
                let handles: Vec<_> = (0..RACERS)
                    .map(|_| {
                        s.spawn(|| {
                            barrier.wait();
                            charge(&child)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let admitted = results.iter().filter(|r| r.is_ok()).count();
            assert_eq!(
                admitted as u64, RACE_LIMIT,
                "round {round}: exactly the limit's worth of unit charges fits: {results:?}"
            );
            assert!(
                results.iter().all(|r| r.is_ok() || *r == Err(kind)),
                "round {round}: every refusal names {kind:?}: {results:?}"
            );
        }
    }

    #[test]
    fn concurrent_token_charges_admit_exactly_the_limit() {
        race_unit_charges(
            || {
                let root = BudgetScope::new(0, None, 0, None);
                BudgetScope::new(RACE_LIMIT, None, 0, Some(root))
            },
            |scope| scope.charge_tokens(1),
            BudgetKind::Tokens,
        );
    }

    #[test]
    fn concurrent_cost_charges_admit_exactly_the_limit() {
        #[expect(clippy::cast_precision_loss, reason = "a small exact integer")]
        let limit_usd = RACE_LIMIT as f64 / NANOS_PER_USD;
        race_unit_charges(
            || {
                let root = BudgetScope::new(0, None, 0, None);
                BudgetScope::new(0, Some(limit_usd), 0, Some(root))
            },
            |scope| scope.charge_cost(1.0 / NANOS_PER_USD),
            BudgetKind::Cost,
        );
    }

    #[test]
    fn a_charge_is_judged_by_the_old_value_plus_its_delta() {
        let root = BudgetScope::new(0, None, 0, None);
        let child = BudgetScope::new(RACE_LIMIT, None, 0, Some(root));

        assert_eq!(child.charge_tokens(7), Ok(()));
        assert_eq!(child.charge_tokens(1), Ok(()), "7 + 1 is exactly the limit");
        assert_eq!(child.charge_tokens(1), Err(BudgetKind::Tokens));
        assert_eq!(child.tokens_used(), 9, "a refused charge is still recorded");
    }

    #[test]
    fn a_cost_charge_is_judged_by_the_old_value_plus_its_delta() {
        let nano = 1.0 / NANOS_PER_USD;
        let root = BudgetScope::new(0, None, 0, None);
        #[expect(clippy::cast_precision_loss, reason = "a small exact integer")]
        let child = BudgetScope::new(0, Some(RACE_LIMIT as f64 * nano), 0, Some(root));

        assert_eq!(child.charge_cost(7.0 * nano), Ok(()));
        assert_eq!(
            child.charge_cost(nano),
            Ok(()),
            "7 + 1 nanos is exactly the limit"
        );
        assert_eq!(child.charge_cost(nano), Err(BudgetKind::Cost));
        assert_eq!(
            usd_to_nanos(child.cost_used_usd()),
            9,
            "a refused charge is still recorded"
        );
    }

    #[test]
    fn raw_tokens_reach_every_ancestor_apart_from_the_weighted_charge() {
        let root = BudgetScope::new(10_000, None, 0, None);
        let child = BudgetScope::new(0, None, 0, Some(Arc::clone(&root)));
        let grandchild = BudgetScope::new(0, None, 0, Some(Arc::clone(&child)));

        grandchild.record_raw_tokens(15_000);
        assert!(grandchild.charge_tokens(6_900).is_ok());

        for (name, scope) in [
            ("root", &root),
            ("child", &child),
            ("grandchild", &grandchild),
        ] {
            assert_eq!(scope.raw_tokens_used(), 15_000, "{name} raw");
            assert_eq!(scope.tokens_used(), 6_900, "{name} weighted");
        }
        assert_eq!(root.over_limit(), None, "raw spend is reporting only");
    }

    #[test]
    fn raw_tokens_saturate_instead_of_wrapping() {
        let root = BudgetScope::new(0, None, 0, None);
        let child = BudgetScope::new(0, None, 0, Some(Arc::clone(&root)));

        child.record_raw_tokens(u64::MAX - 1);
        child.record_raw_tokens(10);

        assert_eq!(child.raw_tokens_used(), u64::MAX);
        assert_eq!(root.raw_tokens_used(), u64::MAX);
        assert_eq!(root.tokens_used(), 0);
    }
}
