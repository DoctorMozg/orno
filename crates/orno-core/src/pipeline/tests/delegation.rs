//! Which subagents an agent may call.

use super::*;

fn parent_and_child(parent_patch: Value, child_patch: Value, child_roots: Value) -> Value {
    let mut parent_patch = parent_patch;
    parent_patch["max_subagent_depth"] = parent_patch
        .get("max_subagent_depth")
        .cloned()
        .unwrap_or(json!(2));
    let mut child_patch = child_patch;
    if !child_roots.is_null() {
        child_patch["roots"] = child_roots;
    }
    spec(
        json!({
            "parent": agent_with(&["subagent.child"], parent_patch),
            "child": agent_with(&[], child_patch),
        }),
        json!({}),
    )
}

#[test]
fn unknown_child_is_rejected() {
    let cfg = agent_with(&["subagent.ghost"], json!({ "max_subagent_depth": 1 }));
    let err = rejection(spec(json!({ "a": cfg }), json!({})));
    assert!(err.contains("undeclared agent `ghost`"), "{err}");
}

#[rstest]
#[case::mutations(json!({ "allow_mutations": true }), "allow_mutations")]
#[case::network(json!({ "allow_network": true }), "allow_network")]
#[case::context_writes(json!({ "allow_context_writes": true }), "allow_context_writes")]
fn a_more_permissive_child_is_rejected(#[case] child: Value, #[case] flag: &str) {
    let err = rejection(parent_and_child(json!({}), child, Value::Null));
    assert!(
        err.contains(&format!("({flag}=false) cannot delegate to `child`")),
        "{err}"
    );
}

#[test]
fn an_equal_or_stricter_child_is_accepted() {
    check(parent_and_child(
        json!({ "allow_mutations": true }),
        json!({ "max_subagent_depth": 1 }),
        Value::Null,
    ))
    .expect("child is stricter");
}

#[test]
fn child_roots_must_sit_inside_the_parent_roots() {
    let err = rejection(parent_and_child(
        json!({ "roots": ["/work"] }),
        json!({ "max_subagent_depth": 1 }),
        json!(["/elsewhere"]),
    ));
    assert!(
        err.contains("`child`") && err.contains("is not a subdirectory"),
        "{err}"
    );
}

#[test]
fn child_depth_must_drop_below_the_parent() {
    let err = rejection(parent_and_child(
        json!({ "max_subagent_depth": 1 }),
        json!({ "max_subagent_depth": 1 }),
        Value::Null,
    ));
    assert!(err.contains("max_subagent_depth"), "{err}");
}

#[rstest]
#[case::rw_in_rw(json!(["/work"]), json!(["/work/sub"]), &[])]
#[case::rw_object_in_rw(json!(["/work"]), json!([rw_root("/work/sub")]), &[])]
#[case::ro_in_rw(json!(["/work"]), json!(["/work/a", ro_root("/work/b")]), &[])]
#[case::ro_in_ro(
    json!(["/work", ro_root("/data")]), json!(["/work/a", ro_root("/data/sub")]), &[]
)]
#[case::unjailed_parent(json!([]), json!(["/work", ro_root("/data")]), &[])]
#[case::rw_in_ro(
    json!(["/work", ro_root("/data")]), json!(["/data/sub"]),
    &["`child`", "/data/sub", "`rw` root"]
)]
#[case::ro_outside(
    json!(["/work"]), json!(["/work/a", ro_root("/elsewhere")]),
    &["`child`", "/elsewhere", "is not a subdirectory of any parent root"]
)]
#[case::rw_beside_nested_ro(
    json!(["/work", ro_root("/work/vendor")]), json!(["/work/src"]), &[]
)]
#[case::ro_in_nested_ro(
    json!(["/work", ro_root("/work/vendor")]),
    json!(["/work/src", ro_root("/work/vendor/x")]),
    &[]
)]
#[case::rw_under_nested_ro(
    json!(["/work", ro_root("/work/vendor")]), json!(["/work/vendor/x"]),
    &["`child`", "`/work/vendor/x`", "`/work/vendor`"]
)]
#[case::rw_equal_to_nested_ro(
    json!(["/work", ro_root("/work/vendor")]), json!(["/work/vendor"]),
    &["`child`", "`/work/vendor`"]
)]
#[case::rw_containing_nested_ro(
    json!(["/work", ro_root("/work/vendor")]), json!(["/work"]),
    &["`child`", "`/work`", "`/work/vendor`"]
)]
fn child_root_modes_compose_down(
    #[case] parent_roots: Value,
    #[case] child_roots: Value,
    #[case] rejected_for: &[&str],
) {
    let value = parent_and_child(
        json!({ "roots": parent_roots }),
        json!({ "max_subagent_depth": 1 }),
        child_roots,
    );
    assert_outcome(check(value), rejected_for);
}
