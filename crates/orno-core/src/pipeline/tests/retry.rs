//! Retry policies.

use super::*;
use crate::pipeline::RetryPolicy;

const fn retry_policy(max_attempts: u32, base_delay_ms: u64, max_delay_ms: u64) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        base_delay_ms,
        max_delay_ms,
    }
}

const DEFAULT_RETRY: RetryPolicy = retry_policy(3, 500, 8000);
const PLAN_RETRY: RetryPolicy = retry_policy(2, 100, 1000);
const AGENT_RETRY: RetryPolicy = retry_policy(5, 200, 4000);

fn retry_json(attempts: u32, base: u64, max: u64) -> Value {
    json!({ "max_attempts": attempts, "base_delay_ms": base, "max_delay_ms": max })
}

fn retry_policy_json(retry: RetryPolicy) -> Value {
    retry_json(retry.max_attempts, retry.base_delay_ms, retry.max_delay_ms)
}

fn with_retry(scope: &str, retry: Value) -> Value {
    match scope {
        "plan" => {
            let mut value = spec(json!({ "a": agent(&[]) }), json!({}));
            value["retry"] = retry;
            value
        },
        "agent" => {
            let mut cfg = agent(&[]);
            cfg["retry"] = retry;
            spec(json!({ "a": cfg }), json!({}))
        },
        other => unreachable!("unknown retry scope `{other}`"),
    }
}

#[rstest]
#[case::defaults(retry_json(3, 500, 8000))]
#[case::one_attempt(retry_json(1, 500, 8000))]
#[case::ten_attempts(retry_json(10, 500, 8000))]
#[case::smallest_base(retry_json(3, 1, 1))]
#[case::equal_delays(retry_json(3, 500, 500))]
fn retry_in_range_is_accepted(#[values("plan", "agent")] scope: &str, #[case] retry: Value) {
    check(with_retry(scope, retry)).expect("retry is valid");
}

#[rstest]
#[case::zero_attempts(retry_json(0, 500, 8000), "max_attempts")]
#[case::eleven_attempts(retry_json(11, 500, 8000), "max_attempts")]
#[case::zero_base(retry_json(3, 0, 8000), "base_delay_ms")]
#[case::max_below_base(retry_json(3, 500, 499), "max_delay_ms")]
fn retry_out_of_range_is_rejected(
    #[values("plan", "agent")] scope: &str,
    #[case] retry: Value,
    #[case] field: &str,
) {
    let err = rejection(with_retry(scope, retry));
    assert!(err.contains(field), "{err}");
}

#[rstest]
#[case::agent_over_plan(Some(PLAN_RETRY), Some(AGENT_RETRY), AGENT_RETRY, PLAN_RETRY)]
#[case::plan_over_default(Some(PLAN_RETRY), None, PLAN_RETRY, PLAN_RETRY)]
#[case::agent_without_plan(None, Some(AGENT_RETRY), AGENT_RETRY, DEFAULT_RETRY)]
#[case::built_in_default(None, None, DEFAULT_RETRY, DEFAULT_RETRY)]
fn resolved_retry_prefers_agent_then_plan_then_default(
    #[case] plan: Option<RetryPolicy>,
    #[case] own: Option<RetryPolicy>,
    #[case] expected_custom: RetryPolicy,
    #[case] expected_plain: RetryPolicy,
) {
    let mut custom = agent(&[]);
    if let Some(own) = own {
        custom["retry"] = retry_policy_json(own);
    }
    let mut value = spec(json!({ "custom": custom, "plain": agent(&[]) }), json!({}));
    if let Some(plan) = plan {
        value["retry"] = retry_policy_json(plan);
    }
    let parsed = check(value).expect("valid spec");

    assert_eq!(
        parsed.resolved_retry("custom"),
        expected_custom,
        "retry resolved for agent `custom`"
    );
    assert_eq!(
        parsed.resolved_retry("plain"),
        expected_plain,
        "retry resolved for agent `plain`, which never sets its own"
    );
}
