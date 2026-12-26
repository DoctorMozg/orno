//! The output token limit and the budget it must fit.

use super::*;

fn budget(window: u32) -> Value {
    json!({ "context_budget": { "window_tokens": window, "completion_reserve": 100 } })
}

fn capped(cap: Option<u32>, plan_window: Option<u32>, agent_window: Option<u32>) -> Value {
    let patch = cap.map_or_else(|| json!({}), |cap| json!({ "max_output_tokens": cap }));
    let mut cfg = agent_with(&[], patch);
    if let Some(window) = agent_window {
        cfg["middleware"] = budget(window);
    }
    let mut value = spec(json!({ "a": cfg }), json!({}));
    if let Some(window) = plan_window {
        value["middleware"] = budget(window);
    }
    value
}

#[rstest]
#[case::omitted(None, None, None)]
#[case::one(Some(1), None, None)]
#[case::large_without_context_budget(Some(100_000), None, None)]
#[case::below_agent_window(Some(999), None, Some(1000))]
#[case::below_plan_window(Some(999), Some(1000), None)]
#[case::agent_window_overrides_plan_window(Some(5000), Some(1000), Some(8000))]
fn max_output_tokens_is_accepted(
    #[case] cap: Option<u32>,
    #[case] plan_window: Option<u32>,
    #[case] agent_window: Option<u32>,
) {
    let parsed = check(capped(cap, plan_window, agent_window)).expect("valid cap");
    assert_eq!(parsed.agents["a"].policy.max_output_tokens, cap);
}

#[test]
fn max_output_tokens_ignores_a_plan_budget_the_agent_disables() {
    let mut value = capped(Some(100_000), Some(1000), None);
    value["agents"]["a"]["middleware"] = json!({ "context_budget": false });
    let parsed = check(value).expect("the agent has no context budget");
    assert_eq!(parsed.agents["a"].policy.max_output_tokens, Some(100_000));
}

#[test]
fn max_output_tokens_zero_is_rejected() {
    let err = rejection(capped(Some(0), None, None));
    assert!(err.contains("max_output_tokens"), "{err}");
}

#[rstest]
#[case::equal_to_agent_window(1000, None, Some(1000))]
#[case::above_agent_window(5000, None, Some(1000))]
#[case::equal_to_plan_window(1000, Some(1000), None)]
#[case::above_plan_window(5000, Some(1000), None)]
#[case::above_agent_window_below_plan_window(5000, Some(8000), Some(1000))]
fn max_output_tokens_not_below_window_is_rejected(
    #[case] cap: u32,
    #[case] plan_window: Option<u32>,
    #[case] agent_window: Option<u32>,
) {
    let err = rejection(capped(Some(cap), plan_window, agent_window));
    assert!(
        err.contains("max_output_tokens") && err.contains("window_tokens"),
        "{err}"
    );
}
