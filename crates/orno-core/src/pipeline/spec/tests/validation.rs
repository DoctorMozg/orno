//! Plan shapes and values that are refused.

use super::*;

#[test]
fn minimal_spec_is_valid() {
    let spec = parse(minimal()).expect("valid");
    assert_eq!(spec.budget.max_agent_calls, 2);
    assert!(spec.agents.is_empty() && spec.commands.is_empty());
}

#[rstest::rstest]
#[case::missing_budget(json!({}), "budget")]
#[case::missing_required(json!({"budget": {"max_agent_calls": 1}}), "timeout_secs")]
#[case::unknown_top_level(
    { let mut v = minimal(); v["nodes"] = json!([]); v },
    "nodes"
)]
#[case::wrong_type(
    json!({"budget": {"max_agent_calls": "two", "timeout_secs": 1}}),
    "budget.max_agent_calls"
)]
fn shape_errors_name_the_field(#[case] value: Value, #[case] needle: &str) {
    let err = parse(value).expect_err("shape error");
    assert!(err.contains(needle), "{err}");
}

#[test]
fn nested_shape_error_carries_the_full_path() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["policy"]["max_iterations"] = json!("many");
    value["agents"] = json!({ "triage": cfg });
    let err = parse(value).expect_err("wrong type");
    assert!(err.contains("agents.triage.policy.max_iterations"), "{err}");
}

#[rstest::rstest]
#[case::zero_agent_calls(json!({"max_agent_calls": 0, "timeout_secs": 1}), "max_agent_calls")]
#[case::zero_timeout(json!({"max_agent_calls": 1, "timeout_secs": 0}), "timeout_secs")]
#[case::zero_cmd_calls(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cmd_calls": 0}),
    "max_cmd_calls"
)]
#[case::zero_tokens(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_total_tokens": 0}),
    "max_total_tokens"
)]
#[case::negative_cost(
    json!({"max_agent_calls": 1, "timeout_secs": 1, "max_cost_usd": -1.0}),
    "max_cost_usd"
)]
fn bad_budget_is_rejected(#[case] budget: Value, #[case] field: &str) {
    let err = parse(json!({ "budget": budget })).expect_err("bad budget");
    assert!(err.contains(&format!("budget.{field}")), "{err}");
}

#[test]
fn run_cost_cap_requires_a_price_on_every_agent() {
    let mut value = minimal();
    value["budget"]["max_cost_usd"] = json!(5.0);
    value["agents"] = json!({ "a": agent() });
    let err = parse(value.clone()).expect_err("unpriced agent");
    assert!(err.contains("agents.a") && err.contains("price"), "{err}");

    value["agents"]["a"]["price"] =
        json!({ "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 });
    parse(value).expect("priced agent satisfies the cap");
}

#[rstest::rstest]
#[case::empty_argv(json!({"argv": []}), "argv must not be empty")]
#[case::empty_program(json!({"argv": [""]}), "argv[0]")]
#[case::zero_timeout(json!({"argv": ["t"], "timeout_secs": 0}), "timeout_secs")]
#[case::bad_env_name(json!({"argv": ["t"], "env": {"A=B": "x"}}), "not a valid variable name")]
fn bad_command_is_rejected(#[case] cmd: Value, #[case] needle: &str) {
    let mut value = minimal();
    value["commands"] = json!({ "run": cmd });
    let err = parse(value).expect_err("bad command");
    assert!(
        err.contains("commands.run") && err.contains(needle),
        "{err}"
    );
}

#[test]
fn semantic_checks_apply_to_agents_and_mcp_servers() {
    let mut value = minimal();
    let mut cfg = agent();
    cfg["policy"]["max_iterations"] = json!(0);
    cfg["allowed_tools"] = json!(["mcp.ghost.tool", "subagent.nobody"]);
    value["agents"] = json!({ "a": cfg });
    value["mcp_servers"] = json!({
        "foo": { "transport": "stdio", "command": ["x"] },
        "foo_bar": { "transport": "stdio", "command": ["y"] }
    });
    let err = parse(value).expect_err("semantic errors");
    for needle in [
        "max_iterations must be > 0",
        "undeclared MCP server `ghost`",
        "undeclared agent `nobody`",
        "underscore-prefix",
    ] {
        assert!(err.contains(needle), "missing `{needle}` in {err}");
    }
}

#[test]
fn all_problems_are_reported_together() {
    let mut value = minimal();
    value["budget"] = json!({ "max_agent_calls": 0, "timeout_secs": 0 });
    value["commands"] = json!({ "run": { "argv": [] } });
    let err = parse(value).expect_err("several errors");
    assert!(
        err.starts_with("pipeline validation failed: 3 errors"),
        "{err}"
    );
}
