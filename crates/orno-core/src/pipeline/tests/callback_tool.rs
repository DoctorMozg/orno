//! Tools served by the SDK host.

use super::*;

fn lookup() -> Value {
    json!({
        "description": "Look a user up by name.",
        "input_schema": { "type": "object", "properties": { "q": { "type": "string" } } },
        "effect": "read_only",
    })
}

fn with_callbacks(agents: Value, callback_tools: Value) -> Value {
    let mut value = spec(agents, json!({}));
    value["callback_tools"] = callback_tools;
    value
}

#[test]
fn callback_tools_plan_validates_and_keeps_the_declaration() {
    let value = with_callbacks(
        json!({ "a": agent(&["callback.lookup"]) }),
        json!({ "lookup": lookup() }),
    );

    let parsed = check(value).expect("a declared, read-only callback tool is accepted");

    // Read back through serde so the parsed shape, not just acceptance, is checked.
    let round_trip = serde_json::to_value(&parsed).expect("spec serializes");
    assert_eq!(round_trip["callback_tools"], json!({ "lookup": lookup() }));
}

#[rstest]
#[case::with_timeout(json!({ "timeout_secs": 5 }), &[])]
#[case::empty_description(json!({ "description": "" }), &["callback_tools", "description"])]
#[case::blank_description(json!({ "description": " \t " }), &["description"])]
#[case::string_schema(json!({ "input_schema": "object" }), &["input_schema"])]
#[case::array_schema(json!({ "input_schema": [] }), &["input_schema"])]
#[case::zero_timeout(json!({ "timeout_secs": 0 }), &["timeout_secs"])]
#[case::unknown_effect(json!({ "effect": "write_only" }), &["write_only"])]
#[case::unknown_key(json!({ "args_schema": {} }), &["args_schema"])]
fn callback_tool_is_validated(#[case] patch: Value, #[case] rejected_for: &[&str]) {
    let mut tool = lookup();
    for (key, value) in patch.as_object().expect("patch is an object") {
        tool[key] = value.clone();
    }
    let value = with_callbacks(json!({}), json!({ "lookup": tool }));
    assert_outcome(check(value), rejected_for);
}

#[rstest]
#[case::underscore_and_digit("lookup_2", true)]
#[case::hyphen("look-up", true)]
#[case::space("a b", false)]
#[case::dot("a.b", false)]
#[case::empty("", false)]
#[case::non_ascii("é", false)]
fn callback_tool_name_is_validated(#[case] name: &str, #[case] accepted: bool) {
    let value = with_callbacks(json!({}), json!({ name: lookup() }));
    let result = check(value);
    if accepted {
        result.unwrap_or_else(|err| panic!("`{name}` is a valid callback tool name: {err}"));
        return;
    }
    let err = result.expect_err("an invalid callback tool name is rejected");
    assert!(
        !err.contains("was unexpected"),
        "the key itself is diagnosed: {err}"
    );
    let names_key = !name.is_empty() && err.contains(&format!("`{name}`"));
    let says_invalid = ["invalid", "not a valid", "empty"]
        .iter()
        .any(|word| err.contains(word));
    assert!(
        err.contains("callback_tools") && (names_key || says_invalid),
        "{err}"
    );
}

#[rstest]
#[case::read_only_no_gates("read_only", (false, false), &[])]
#[case::mutations_granted("mutations", (true, false), &[])]
#[case::mutations_denied("mutations", (false, true), &[NEEDS_MUTATIONS])]
#[case::network_denied("network", (true, false), &[NEEDS_NETWORK])]
#[case::both_denied("mutations_and_network", (false, false), &[NEEDS_MUTATIONS, NEEDS_NETWORK])]
fn callback_tool_effect_is_gated_by_the_agent(
    #[case] effect: &str,
    #[case] (mutations, network): (bool, bool),
    #[case] expected: &[&str],
) {
    let mut tool = lookup();
    tool["effect"] = json!(effect);
    let cfg = agent_with(
        &["callback.lookup"],
        json!({ "allow_mutations": mutations, "allow_network": network }),
    );
    let value = with_callbacks(json!({ "a": cfg }), json!({ "lookup": tool }));
    assert_effect_gates(check(value), "callback.lookup", expected);
}

#[test]
fn callback_tool_reference_to_an_undeclared_tool_is_rejected() {
    let value = with_callbacks(
        json!({ "a": agent(&["callback.ghost"]) }),
        json!({ "lookup": lookup() }),
    );
    let err = rejection(value);
    assert!(
        err.contains("callback.ghost") && err.contains("`ghost`"),
        "{err}"
    );
    assert!(
        !err.contains("is not a known builtin"),
        "a callback reference gets its own diagnosis: {err}"
    );
}

#[test]
fn callback_tool_reference_without_any_callback_tools_is_rejected() {
    let err = rejection(spec(json!({ "a": agent(&["callback.lookup"]) }), json!({})));
    assert!(
        err.contains("callback.lookup") && err.contains("`lookup`"),
        "{err}"
    );
}

#[test]
fn callback_tool_is_named_in_the_unknown_tool_message() {
    let err = rejection(spec(json!({ "a": agent(&["Teleport"]) }), json!({})));
    assert!(
        err.contains("not a known builtin") && err.contains("callback.<name>"),
        "{err}"
    );
}
