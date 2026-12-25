//! Standalone unit tests for [`UsageCharger`], [`UsageMeter`], and [`TurnBudget`]
//! needing no [`LoopAgent`], request, transport, or event sink.

use std::sync::Arc;

use crate::agent::BudgetScope;
use crate::error::AgentError;
use crate::events::BudgetKind;
use crate::llm::output_schema::final_turn_notice;
use crate::llm::{LlmResponse, StreamDelta, StreamObserver, Usage};
use crate::middleware::cache::CacheTtl;
use crate::pipeline::{AgentPolicy, OnIterationLimit, Price};

use super::turn_budget::WRAP_UP_NOTICE;
use super::{ChargeConfig, TurnBudget, UsageCharger, UsageMeter};

struct NoopObserver;

impl StreamObserver for NoopObserver {
    fn on_delta(&self, _delta: &StreamDelta) {}
}

fn sample_usage(
    input: u32,
    output: u32,
    cache_read: Option<u32>,
    cache_write: Option<u32>,
) -> Usage {
    Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: input + output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cache_write_1h_tokens: None,
    }
}

fn charger(
    budget: Arc<BudgetScope>,
    price: Option<Price>,
    write_ttl: CacheTtl,
    pii: bool,
) -> UsageCharger {
    UsageCharger::new(
        budget,
        ChargeConfig {
            price,
            write_ttl,
            pii,
            provider: Arc::from("openai"),
            model: Arc::from("gpt-5-mini"),
        },
    )
}

#[test]
fn charge_reply_charges_all_retried_stream_attempts_even_after_breach() {
    let budget = BudgetScope::new(100, None, 4, None);
    let charger = charger(Arc::clone(&budget), None, CacheTtl::FiveMinutes, false);
    let observer: Arc<dyn StreamObserver> = Arc::new(NoopObserver);
    let meter = UsageMeter::for_stream(Some(&observer)).expect("stream observer creates meter");

    meter.on_attempt();
    meter.on_usage(&sample_usage(40, 20, None, None));
    meter.on_usage(&sample_usage(50, 60, None, None)); // replaces earlier snapshot of attempt 1
    meter.on_attempt();
    meter.on_usage(&sample_usage(30, 10, None, None)); // winning attempt snapshot

    let reply = LlmResponse {
        content: "done".into(),
        usage: None,
        ..LlmResponse::default()
    };
    let err = charger
        .charge_reply(Some(&meter), &reply)
        .expect_err("attempt 1 exceeded 100 tokens");
    assert!(matches!(
        err,
        AgentError::BudgetExceeded {
            kind: BudgetKind::Tokens
        }
    ));
    // Attempt 1 (110) and attempt 2 (40) are both charged even after attempt 1 breached.
    assert_eq!(budget.tokens_used(), 150);
    assert_eq!(budget.raw_tokens_used(), 150);
    assert_eq!(budget.input_tokens_used(), 80);
    assert_eq!(budget.output_tokens_used(), 70);
}

#[test]
fn pii_omits_cache_counts_from_scopes_and_event_usage() {
    let parent = BudgetScope::new(0, None, 10, None);
    let child = BudgetScope::new(0, None, 10, Some(Arc::clone(&parent)));
    let pii_charger = charger(Arc::clone(&child), None, CacheTtl::FiveMinutes, true);

    let reply = LlmResponse {
        usage: Some(Usage {
            input_tokens: 100,
            output_tokens: 20,
            total_tokens: 120,
            cache_read_tokens: Some(40),
            cache_write_tokens: Some(30),
            cache_write_1h_tokens: Some(10),
        }),
        ..LlmResponse::default()
    };

    pii_charger
        .charge_reply(None, &reply)
        .expect("uncapped budget succeeds");
    assert_eq!(child.cache_read_tokens_used(), 0);
    assert_eq!(child.cache_write_tokens_used(), 0);
    assert_eq!(parent.cache_read_tokens_used(), 0);
    assert_eq!(parent.cache_write_tokens_used(), 0);

    let event = pii_charger.event_usage(&reply).expect("usage present");
    assert_eq!(event.cache_read_tokens, None);
    assert_eq!(event.cache_write_tokens, None);
    assert_eq!(event.cache_write_1h_tokens, None);
}

#[test]
fn response_cost_and_charge_apply_prompt_cache_write_ttl() {
    let budget = BudgetScope::new(0, Some(1.0), 4, None);
    let price = Price {
        input_usd_per_mtok: 1.0,
        output_usd_per_mtok: 2.0,
        cache_read_usd_per_mtok: Some(0.1),
        cache_write_usd_per_mtok: Some(1.25),
        cache_write_1h_usd_per_mtok: Some(2.0),
    };
    let charger = charger(Arc::clone(&budget), Some(price), CacheTtl::OneHour, false);
    let reply = LlmResponse {
        usage: Some(sample_usage(1_000_000, 0, None, Some(1_000_000))),
        ..LlmResponse::default()
    };

    let cost = charger.response_cost(&reply).expect("price configured");
    assert!(
        (cost - 2.0).abs() < 1e-9,
        "expected $2.00 for 1h cache write, got {cost}"
    );
    let err = charger
        .charge_reply(None, &reply)
        .expect_err("cost exceeds $1.00 budget");
    assert!(matches!(
        err,
        AgentError::BudgetExceeded {
            kind: BudgetKind::Cost
        }
    ));
    assert!(
        (budget.cost_used_usd() - 2.0).abs() < 1e-9,
        "expected $2.00 debited for 1h cache write, got {}",
        budget.cost_used_usd()
    );
}

#[test]
fn turn_budget_enforces_caps_and_defers_large_budget_derived_limits() {
    let policy = AgentPolicy::new(5, 0, 4, 0);
    let at_cutoff = BudgetScope::new(16_384, None, 4, None);
    let tb_cutoff = TurnBudget::new(&at_cutoff, &policy, false);
    assert_eq!(tb_cutoff.turn_max_tokens().unwrap(), Some(16_384));

    let above_cutoff = BudgetScope::new(16_385, None, 4, None);
    let tb_above = TurnBudget::new(&above_cutoff, &policy, false);
    assert_eq!(tb_above.completion_cap(None).unwrap(), Some(16_385));
    assert_eq!(tb_above.turn_max_tokens().unwrap(), None);

    let tight = BudgetScope::new(500, None, 4, None);
    let tb_tight = TurnBudget::new(&tight, &policy, false);
    assert_eq!(tb_tight.turn_max_tokens().unwrap(), Some(500));
    assert_eq!(tb_tight.completion_cap(Some(200)).unwrap(), Some(200));

    let spent = BudgetScope::new(10, None, 4, None);
    let _ = spent.charge_tokens(10);
    let err = TurnBudget::new(&spent, &policy, false)
        .completion_cap(None)
        .expect_err("zero remaining tokens must fail upfront");
    assert!(matches!(
        err,
        AgentError::BudgetExceeded {
            kind: BudgetKind::Tokens
        }
    ));

    let cost_spent = BudgetScope::new(0, Some(0.5), 4, None);
    let _ = cost_spent.charge_cost(0.5);
    let err = TurnBudget::new(&cost_spent, &policy, false)
        .completion_cap(None)
        .expect_err("exhausted cost budget must fail upfront");
    assert!(matches!(
        err,
        AgentError::BudgetExceeded {
            kind: BudgetKind::Cost
        }
    ));
}

#[test]
fn turn_budget_reserves_last_turn_for_answers_and_wrap_up() {
    let mut policy = AgentPolicy::new(3, 0, 2, 0);
    policy.on_iteration_limit = OnIterationLimit::WrapUp;
    let budget = BudgetScope::new(0, None, 2, None);
    budget.reserve_tool_call();

    let with_contract = TurnBudget::new(&budget, &policy, true);
    assert!(with_contract.last_turn_notice(1).is_none());
    assert_eq!(with_contract.last_turn_notice(2), Some(final_turn_notice()));
    assert!(!with_contract.kept_for_answers(0, 0));
    assert!(with_contract.kept_for_answers(0, 1));
    assert!(with_contract.kept_for_answers(2, 0));

    // When the plain tool-call budget is exhausted, `kept_for_answers` returns false so
    // `charge_tool_call` reports `BudgetExceeded` instead of feeding back a reservation note.
    let exhausted = BudgetScope::new(0, None, 1, None);
    exhausted.charge_tool_call().expect("first tool call fits");
    assert!(!TurnBudget::new(&exhausted, &policy, false).kept_for_answers(0, 0));
    assert_eq!(
        TurnBudget::new(&exhausted, &policy, false).last_turn_notice(2),
        Some(WRAP_UP_NOTICE.to_owned())
    );
    assert!(
        TurnBudget::new(&exhausted, &policy, false)
            .last_turn_notice(1)
            .is_none()
    );
}
