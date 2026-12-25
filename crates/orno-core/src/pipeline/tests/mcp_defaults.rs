//! Defaults shared by the MCP servers of a plan.

use super::*;

#[test]
fn mcp_defaults_omitted_are_unset() {
    let parsed = check(spec(json!({}), json!({}))).expect("valid spec");
    assert!(parsed.mcp_defaults.is_none());
}

#[rstest]
#[case::empty(json!({}), None)]
#[case::smallest_timeout(json!({ "call_timeout_secs": 1 }), Some(1))]
#[case::positive_timeout(json!({ "call_timeout_secs": 5 }), Some(5))]
fn mcp_defaults_are_accepted(#[case] defaults: Value, #[case] expected_timeout: Option<u64>) {
    let mut value = spec(json!({}), json!({}));
    value["mcp_defaults"] = defaults;
    let parsed = check(value).expect("mcp_defaults are valid");
    let stored = parsed.mcp_defaults.expect("mcp_defaults are set");
    assert_eq!(stored.call_timeout_secs, expected_timeout);
}

#[rstest]
#[case::zero_timeout(
    json!({ "call_timeout_secs": 0 }),
    "`call_timeout_secs` must be greater than zero"
)]
#[case::unknown_key(json!({ "startup_timeout_secs": 5 }), "startup_timeout_secs")]
fn mcp_defaults_invalid_are_rejected(#[case] defaults: Value, #[case] needle: &str) {
    let mut value = spec(json!({}), json!({}));
    value["mcp_defaults"] = defaults;
    let err = rejection(value);
    assert!(
        err.contains("mcp_defaults") && err.contains(needle),
        "{err}"
    );
}
