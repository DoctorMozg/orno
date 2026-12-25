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
