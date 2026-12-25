//! Read-only and writable roots.

use super::*;

fn bash_with_roots(roots: Value, sandbox: Option<Value>, unconfined_shell: bool) -> Value {
    let mut patch = json!({
        "roots": roots, "allow_mutations": true, "allow_network": true,
        "unconfined_shell": unconfined_shell,
    });
    if let Some(sandbox) = sandbox {
        patch["sandbox"] = sandbox;
    }
    agent_with(&["Bash"], patch)
}

#[rstest]
#[case::strings(json!(["/work", "/data"]), &[])]
#[case::rw_object(json!([rw_root("/work")]), &[])]
#[case::ro_after_rw(json!(["/work", ro_root("/data")]), &[])]
#[case::ro_first(json!([ro_root("/data"), "/work"]), &["roots[0]", "rw"])]
#[case::ro_only(json!([ro_root("/data")]), &["roots[0]", "rw"])]
#[case::ro_nested_in_rw(json!(["/work", ro_root("/work/vendor")]), &[])]
#[case::object_without_mode(
    json!(["/work", { "path": "/data" }]), &["agents.a.policy.roots.1"]
)]
#[case::unknown_key(
    json!(["/work", { "path": "/data", "mode": "ro", "writable": false }]),
    &["writable"]
)]
#[case::unknown_mode(
    json!(["/work", { "path": "/data", "mode": "write_only" }]), &["write_only"]
)]
#[case::parent_dir_in_ro(
    json!(["/work", ro_root("/data/../etc")]), &["contains `..`"]
)]
fn root_modes_are_validated(#[case] roots: Value, #[case] rejected_for: &[&str]) {
    let cfg = agent_with(&["Read"], json!({ "roots": roots }));
    assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
}

#[rstest]
#[case::no_sandbox(None, false, &["`a`", "`sandbox`"])]
#[case::no_sandbox_unconfined(None, true, &["`a`", "`sandbox`"])]
#[case::rw_in_rw_root(Some(json!({ "rw": ["/work/out"], "network": false })), false, &[])]
#[case::no_rw(Some(json!({ "ro": ["/opt"], "network": false })), false, &[])]
#[case::rw_in_ro_root(
    Some(json!({ "rw": ["/data/out"], "network": false })), false, &["/data/out", "`rw` root"]
)]
#[case::unconfined_rw_in_ro_root(
    Some(json!({ "rw": ["/data/out"], "network": false })), true, &["/data/out", "`rw` root"]
)]
#[case::relative_rw(
    Some(json!({ "rw": ["out"], "network": false })), false, &["`rw` root"]
)]
fn ro_root_bash_needs_a_sandbox_writing_only_to_rw_roots(
    #[case] sandbox: Option<Value>,
    #[case] unconfined_shell: bool,
    #[case] rejected_for: &[&str],
) {
    let cfg = bash_with_roots(
        json!(["/work", ro_root("/data")]),
        sandbox,
        unconfined_shell,
    );
    assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
}

// An `rw` root may hold an `ro` root; the sandbox must not reopen it for writing.
#[rstest]
#[case::beside_ro(Some(json!({ "rw": ["/work/src"], "network": false })), &[])]
#[case::no_rw(Some(json!({ "ro": ["/opt"], "network": false })), &[])]
#[case::containing_ro(
    Some(json!({ "rw": ["/work"], "network": false })), &["`/work`", "`/work/vendor`"]
)]
#[case::equal_to_ro(
    Some(json!({ "rw": ["/work/vendor"], "network": false })), &["`/work/vendor`"]
)]
#[case::under_ro(
    Some(json!({ "rw": ["/work/vendor/x"], "network": false })),
    &["`/work/vendor/x`", "`/work/vendor`"]
)]
fn nested_ro_root_is_closed_to_bash_sandbox_writes(
    #[case] sandbox: Option<Value>,
    #[case] rejected_for: &[&str],
) {
    let cfg = bash_with_roots(json!(["/work", ro_root("/work/vendor")]), sandbox, false);
    assert_outcome(check(spec(json!({ "a": cfg }), json!({}))), rejected_for);
}

#[test]
fn rw_only_roots_all_cover_the_bash_sandbox() {
    let sandbox = json!({ "rw": ["/data/out"], "network": false });
    let cfg = bash_with_roots(json!(["/work", "/data"]), Some(sandbox), false);
    check(spec(json!({ "a": cfg }), json!({}))).expect("every root is rw, so /data covers it");
}
