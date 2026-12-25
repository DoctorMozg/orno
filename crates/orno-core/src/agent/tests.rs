use serde_json::json;

use super::AgentOutput;

fn output(cache_read_tokens: u64, cache_write_tokens: u64) -> AgentOutput {
    AgentOutput {
        content: "done".into(),
        finish_reason: None,
        usage: None,
        iterations: 0,
        total_tokens: 15,
        budget_tokens: 15,
        input_tokens: 10,
        output_tokens: 5,
        cache_read_tokens,
        cache_write_tokens,
        total_cost_usd: None,
        effort: None,
        state: None,
        json: None,
    }
}

#[test]
fn agent_request_retry_policy_leaves_the_wire_unchanged() {
    let mut req = crate::agent::loop_agent::tests::helpers::request();
    let before = serde_json::to_value(&req).expect("serializes");

    req.retry = crate::pipeline::RetryPolicy {
        max_attempts: 7,
        base_delay_ms: 11,
        max_delay_ms: 1_300,
    };
    let after = serde_json::to_value(&req).expect("serializes");

    assert_eq!(after, before);
    assert!(after.get("retry").is_none(), "{after}");
}

#[test]
fn agent_output_omits_zero_cache_counts() {
    let wire = serde_json::to_value(output(0, 0)).expect("serializes");

    assert!(wire.get("cache_read_tokens").is_none(), "{wire}");
    assert!(wire.get("cache_write_tokens").is_none(), "{wire}");
}

#[test]
fn agent_output_keeps_nonzero_cache_counts() {
    let wire = serde_json::to_value(output(4, 2)).expect("serializes");

    assert_eq!(
        (&wire["cache_read_tokens"], &wire["cache_write_tokens"]),
        (&json!(4), &json!(2)),
        "{wire}"
    );
    let back: AgentOutput = serde_json::from_value(wire).expect("round-trips");
    assert_eq!((back.cache_read_tokens, back.cache_write_tokens), (4, 2));
}

#[test]
fn legacy_agent_output_without_budget_tokens_reads_as_zero() {
    let legacy = json!({
        "content": "done", "finish_reason": null, "usage": null,
        "iterations": 0, "total_tokens": 15, "input_tokens": 10, "output_tokens": 5,
    });

    let back: AgentOutput = serde_json::from_value(legacy).expect("a legacy output reads");

    assert_eq!((back.total_tokens, back.budget_tokens), (15, 0));
}
