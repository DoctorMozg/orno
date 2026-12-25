//! Settings that survive a trip through the plan JSON.

use super::*;

/// `Read` needs no sandbox, so the policy fields under test are the only ones that matter.
fn read_agent_with_roots(roots: Value) -> Value {
    let mut cfg = agent();
    cfg["allowed_tools"] = json!(["Read"]);
    cfg["policy"]["max_tool_calls"] = json!(5);
    cfg["policy"]["roots"] = roots;
    json!({ "a": cfg })
}

fn assert_reparses_identically(plan: &Value) {
    let again = parse(plan.clone()).expect("the canonical plan parses again");
    assert_eq!(&again.to_plan_value().expect("serializes"), plan);
}

#[rstest::rstest]
#[case::string_root(json!(["/work"]), json!(["/work"]))]
#[case::ro_root(
    json!(["/work", { "path": "/data", "mode": "ro" }]),
    json!(["/work", { "path": "/data", "mode": "ro" }])
)]
#[case::rw_object_root(
    json!([{ "path": "/work", "mode": "rw" }, "/srv"]),
    json!(["/work", "/srv"])
)]
fn root_entries_round_trip_through_the_plan(#[case] roots: Value, #[case] expected: Value) {
    let spec = parse(with_agents(read_agent_with_roots(roots))).expect("valid roots");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(plan["agents"]["a"]["policy"]["roots"], expected);
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(None, None)]
#[case::all_defaults(Some(json!({})), None)]
#[case::explicit_defaults(Some(json!({ "hidden": false, "respect_ignore": true })), None)]
#[case::hidden(
    Some(json!({ "hidden": true })),
    Some(json!({ "hidden": true, "respect_ignore": true }))
)]
#[case::ignore_off(
    Some(json!({ "respect_ignore": false })),
    Some(json!({ "hidden": false, "respect_ignore": false }))
)]
fn search_policy_round_trips_through_the_plan(
    #[case] search: Option<Value>,
    #[case] expected: Option<Value>,
) {
    let mut agents = read_agent_with_roots(json!(["/work"]));
    if let Some(search) = search {
        agents["a"]["policy"]["search"] = search;
    }
    let spec = parse(with_agents(agents)).expect("valid search policy");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"].get("search"),
        expected.as_ref()
    );
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(None, None)]
#[case::empty(Some(json!({})), None)]
#[case::empty_parts(Some(json!({ "set": {}, "pass": [] })), None)]
#[case::pass_only(Some(json!({ "pass": ["HOME"] })), Some(json!({ "pass": ["HOME"] })))]
#[case::set_and_pass(
    Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] })),
    Some(json!({ "set": { "MODE": "fast" }, "pass": ["HOME", "PATH"] }))
)]
fn bash_env_round_trips_through_the_plan(
    #[case] bash_env: Option<Value>,
    #[case] expected: Option<Value>,
) {
    let mut agents = bash_agent(&[], &[], None);
    if let Some(bash_env) = bash_env {
        agents["a"]["policy"]["bash_env"] = bash_env;
    }
    let spec = parse(with_agents(agents)).expect("valid bash_env");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(
        plan["agents"]["a"]["policy"].get("bash_env"),
        expected.as_ref()
    );
    assert_reparses_identically(&plan);
}

#[rstest::rstest]
#[case::omitted(json!({ "argv": ["lint"] }), None)]
#[case::default_effect(
    json!({ "argv": ["lint"], "tool": { "description": "Run the linter" } }),
    Some(json!({
        "description": "Run the linter", "effect": "mutations_and_network", "allow_args": false
    }))
)]
#[case::explicit_effect(
    json!({
        "argv": ["lint"], "sandbox": { "network": false },
        "tool": { "description": "Check", "effect": "read_only", "allow_args": true },
    }),
    Some(json!({ "description": "Check", "effect": "read_only", "allow_args": true }))
)]
fn command_tool_round_trips_through_the_plan(
    #[case] command: Value,
    #[case] expected: Option<Value>,
) {
    let mut value = minimal();
    value["commands"] = json!({ "run": command });
    let spec = parse(value).expect("valid command tool");

    let plan = spec.to_plan_value().expect("serializes");

    assert_eq!(plan["commands"]["run"].get("tool"), expected.as_ref());
    assert_reparses_identically(&plan);
}
