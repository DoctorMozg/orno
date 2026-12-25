//! The environment the `Bash` tool may see.

use super::*;

/// Fixed failure messages and a scrubbed error below, so no failure ever prints it.
const VALUE_CANARY: &str = "bash-env-value-canary-5t1z";

fn bash_env_agent(bash_env: Value, sandbox: bool) -> Value {
    let mut patch = json!({ "allow_mutations": true, "allow_network": true, "bash_env": bash_env });
    if sandbox {
        patch["sandbox"] = json!({ "network": false });
    }
    agent_with(&["Bash"], patch)
}

fn check_bash_env(bash_env: Value, sandbox: bool) -> Result<PipelineSpec, String> {
    check(spec(
        json!({ "a": bash_env_agent(bash_env, sandbox) }),
        json!({}),
    ))
}

#[rstest]
#[case::empty(json!({}), false, &[])]
#[case::set_plain(json!({ "set": { "MODE": "fast" } }), false, &[])]
#[case::pass_plain(json!({ "pass": ["HOME", "PATH"] }), false, &[])]
#[case::path_with_sandbox(json!({ "set": { "PATH": "/opt/bin" } }), true, &[])]
#[case::path_without_sandbox(
    json!({ "set": { "PATH": "/opt/bin" } }), false, &["PATH", "sandbox"]
)]
#[case::dyld_in_set(
    json!({ "set": { "DYLD_INSERT_LIBRARIES": "/tmp/x.dylib" } }), false,
    &["DYLD_INSERT_LIBRARIES", "loader"]
)]
#[case::ld_in_pass(json!({ "pass": ["LD_PRELOAD"] }), false, &["LD_PRELOAD", "loader"])]
#[case::dyld_in_pass(
    json!({ "pass": ["DYLD_LIBRARY_PATH"] }), false, &["DYLD_LIBRARY_PATH", "loader"]
)]
#[case::empty_in_set(json!({ "set": { "": "x" } }), false, &["bash_env.set", "name"])]
#[case::empty_in_pass(json!({ "pass": [""] }), false, &["bash_env.pass", "name"])]
#[case::equals_in_set(
    json!({ "set": { "A=B": "x" } }), false, &["bash_env.set", "A=B", "name"]
)]
#[case::equals_in_pass(
    json!({ "pass": ["HOME", "A=B"] }), false, &["bash_env.pass", "A=B", "name"]
)]
#[case::nul_in_set(json!({ "set": { "A\u{0}B": "x" } }), false, &["bash_env.set", "name"])]
#[case::nul_in_pass(json!({ "pass": ["A\u{0}B"] }), false, &["bash_env.pass", "name"])]
#[case::unknown_key(json!({ "inherit": true }), false, &["inherit"])]
fn bash_env_names_are_checked(
    #[case] bash_env: Value,
    #[case] sandbox: bool,
    #[case] rejected_for: &[&str],
) {
    assert_outcome(check_bash_env(bash_env, sandbox), rejected_for);
}

// `LD_`/`DYLD_` are case-sensitive prefixes and `PATH` an exact name, not substrings.
#[rstest]
fn bash_env_boundary_names_need_no_sandbox(
    #[values("BUILD_DIR", "LDFLAGS", "OLD_VAR", "PYTHONPATH", "PATHEXT")] name: &str,
    #[values(true, false)] in_set: bool,
) {
    let bash_env = if in_set {
        json!({ "set": { name: "x" } })
    } else {
        json!({ "pass": [name] })
    };
    assert_outcome(check_bash_env(bash_env, false), &[]);
}

#[rstest]
#[case::ld_preload("LD_PRELOAD", VALUE_CANARY.to_string(), &["LD_PRELOAD", "loader"])]
#[case::nul_value("MODE", format!("{VALUE_CANARY}\u{0}"), &["bash_env", "MODE"])]
fn bash_env_set_rejection_does_not_echo_the_value(
    #[case] name: &str,
    #[case] value: String,
    #[case] rejected_for: &[&str],
) {
    let Err(err) = check_bash_env(json!({ "set": { name: value } }), false) else {
        panic!("accepted, expected a rejection naming {rejected_for:?}");
    };
    let scrubbed = err.replace(VALUE_CANARY, "<value>");
    assert!(
        !err.contains(VALUE_CANARY),
        "the error echoes the value: {scrubbed}"
    );
    for needle in rejected_for {
        assert!(
            scrubbed.contains(needle),
            "missing `{needle}` in {scrubbed}"
        );
    }
}
