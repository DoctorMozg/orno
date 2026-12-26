//! Commands offered to agents as tools.

use super::*;

fn closed_sandbox() -> Option<Value> {
    Some(json!({ "network": false }))
}

fn read_only() -> Value {
    json!({ "description": "Run the linter", "effect": "read_only" })
}

fn permissive(tools: &[&str]) -> Value {
    agent_with(
        tools,
        json!({ "allow_mutations": true, "allow_network": true }),
    )
}

fn with_commands(agents: Value, commands: Value) -> Value {
    let mut value = spec(agents, json!({}));
    value["commands"] = commands;
    value
}

fn lint(tool: Value, sandbox: Option<Value>) -> Value {
    let mut cmd = json!({ "argv": ["lint"], "tool": tool });
    if let Some(sandbox) = sandbox {
        cmd["sandbox"] = sandbox;
    }
    cmd
}

#[rstest]
#[case::read_only_closed(read_only(), closed_sandbox(), &[])]
#[case::read_only_empty_rw(read_only(), Some(json!({ "rw": [], "network": false })), &[])]
#[case::read_only_ro_paths(
    read_only(), Some(json!({ "ro": ["/opt/lint"], "network": false })), &[]
)]
#[case::read_only_no_sandbox(read_only(), None, &["read_only", "sandbox"])]
#[case::read_only_networked(
    read_only(), Some(json!({ "network": true })), &["read_only", "sandbox"]
)]
#[case::read_only_rw(
    read_only(), Some(json!({ "rw": ["/work/out"], "network": false })),
    &["read_only", "sandbox"]
)]
#[case::read_only_ro_and_rw(
    read_only(), Some(json!({ "ro": ["/opt/lint"], "rw": ["/work/out"], "network": false })),
    &["read_only", "sandbox"]
)]
#[case::default_effect(json!({ "description": "Run the linter" }), None, &[])]
#[case::mutations_with_args(
    json!({ "description": "Fix lints", "effect": "mutations", "allow_args": true }), None, &[]
)]
#[case::empty_description(json!({ "description": "" }), None, &["description"])]
#[case::blank_description(json!({ "description": " \t " }), None, &["description"])]
#[case::missing_description(
    json!({ "effect": "read_only" }), closed_sandbox(), &["description"]
)]
#[case::unknown_effect(
    json!({ "description": "x", "effect": "write_only" }), None, &["write_only"]
)]
#[case::unknown_key(json!({ "description": "x", "args_schema": {} }), None, &["args_schema"])]
fn command_tool_is_validated(
    #[case] tool: Value,
    #[case] sandbox: Option<Value>,
    #[case] rejected_for: &[&str],
) {
    let value = with_commands(json!({}), json!({ "run": lint(tool, sandbox) }));
    assert_outcome(check(value), rejected_for);
}

#[rstest]
#[case::read_only_no_gates(Some("read_only"), (false, false), &[])]
#[case::mutations_granted(Some("mutations"), (true, false), &[])]
#[case::default_both_gates(None, (true, true), &[])]
#[case::mutations_denied(Some("mutations"), (false, true), &[NEEDS_MUTATIONS])]
#[case::network_denied(Some("network"), (true, false), &[NEEDS_NETWORK])]
#[case::default_no_gates(None, (false, false), &[NEEDS_MUTATIONS, NEEDS_NETWORK])]
fn command_tool_effect_is_gated_by_the_agent(
    #[case] effect: Option<&str>,
    #[case] (mutations, network): (bool, bool),
    #[case] expected: &[&str],
) {
    let mut tool = json!({ "description": "Run the linter" });
    if let Some(effect) = effect {
        tool["effect"] = json!(effect);
    }
    let cfg = agent_with(
        &["cmd.lint"],
        json!({ "allow_mutations": mutations, "allow_network": network }),
    );
    let value = with_commands(
        json!({ "a": cfg }),
        json!({ "lint": lint(tool, closed_sandbox()) }),
    );
    assert_effect_gates(check(value), "cmd.lint", expected);
}

#[test]
fn command_tool_reference_needs_the_tool_block() {
    let value = with_commands(
        json!({ "a": permissive(&["cmd.x"]) }),
        json!({ "x": { "argv": ["x"] } }),
    );
    let err = rejection(value);
    assert!(err.contains("cmd.x") && err.contains("`tool`"), "{err}");
    assert!(
        !err.contains("is not a known builtin"),
        "a declared command gets its own diagnosis: {err}"
    );
}

#[test]
fn command_tool_reference_to_an_undeclared_command_is_rejected() {
    let value = with_commands(
        json!({ "a": permissive(&["cmd.ghost"]) }),
        json!({ "lint": { "argv": ["lint"] } }),
    );
    let err = rejection(value);
    assert!(
        err.contains("cmd.ghost") && err.contains("`ghost`"),
        "{err}"
    );
}

#[test]
fn command_tool_is_named_in_the_unknown_tool_message() {
    let err = rejection(spec(json!({ "a": permissive(&["Teleport"]) }), json!({})));
    assert!(
        err.contains("not a known builtin") && err.contains("cmd."),
        "{err}"
    );
}
