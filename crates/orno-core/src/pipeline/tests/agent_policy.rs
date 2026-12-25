//! Checks on an agent's policy: budgets, roots and shell confinement.

use super::*;

#[rstest]
#[case::iterations("max_iterations", 0, "max_iterations must be > 0")]
#[case::tokens("max_total_tokens", 0, "max_total_tokens must be > 0")]
fn zero_budgets_are_rejected(#[case] field: &str, #[case] value: u64, #[case] expected: &str) {
    let cfg = agent_with(&[], json!({ field: value }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("agent `a`") && err.contains(expected), "{err}");
}

#[test]
fn tools_with_a_zero_tool_call_budget_are_rejected() {
    let cfg = agent_with(&["Read"], json!({ "max_tool_calls": 0 }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("max_tool_calls is 0"), "{err}");
}

#[rstest]
#[case::domains(json!({ "allowed_domains": ["api.test"] }), Some("`allowed_domains`"))]
#[case::roots(json!({ "roots": ["."] }), Some("`roots`"))]
#[case::both(json!({ "allowed_domains": ["api.test"], "roots": ["."] }), Some("`allowed_domains` and `roots`"))]
#[case::acknowledged(json!({ "allowed_domains": ["api.test"], "roots": ["."], "unconfined_shell": true }), None)]
#[case::no_confinement(json!({}), None)]
fn bash_next_to_confinement_needs_unconfined_shell(
    #[case] patch: Value,
    #[case] rejected_for: Option<&str>,
) {
    let mut patch = patch;
    patch["allow_mutations"] = json!(true);
    patch["allow_network"] = json!(true);
    let result = check(spec(
        json!({ "a": agent_with(&["Bash"], patch) }),
        json!({}),
    ));
    match (result, rejected_for) {
        (Ok(_), None) => {},
        (Err(err), Some(what)) => assert!(
            err.contains("`a`") && err.contains(what) && err.contains("unconfined_shell"),
            "{err}"
        ),
        (other, _) => panic!("unexpected result: {other:?}"),
    }
}

#[rstest]
#[case::read("Read")]
#[case::write("Write")]
#[case::edit("Edit")]
#[case::bash("Bash")]
fn several_roots_are_accepted_for_the_jailed_tools(#[case] tool: &str) {
    let cfg = agent_with(
        &[tool],
        json!({ "roots": ["/a", "/b"], "allow_mutations": true, "allow_network": true, "unconfined_shell": true }),
    );
    check(spec(json!({ "a": cfg }), json!({}))).expect("every root is enforced");
}

#[rstest]
#[case::escape("/work/../etc")]
#[case::relative("../outside")]
fn parent_dir_in_roots_is_rejected(#[case] root: &str) {
    let cfg = agent_with(&[], json!({ "roots": [root] }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("contains `..`"), "{err}");
}

#[test]
fn u11_repeated_allowed_tool_is_rejected() {
    let plan = spec(json!({"a":agent(&["SetState", "SetState"])}), json!({}));
    let mut plan = plan;
    plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
    let err = rejection(plan);
    assert!(
        err.contains("SetState") && err.contains("allowed_tools"),
        "{err}"
    );
}
