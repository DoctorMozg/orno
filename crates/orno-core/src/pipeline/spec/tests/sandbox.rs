//! Sandbox settings of agents and commands.

use super::*;

#[rstest::rstest]
#[case::sandbox_covers_roots(
    &["/work"], &[], Some(json!({ "rw": ["/work/out"], "network": false })), None
)]
#[case::sandbox_covers_domains(
    &[], &["api.test"], Some(json!({ "network": false })), None
)]
#[case::sandbox_covers_both(
    &["/work"], &["api.test"],
    Some(json!({ "ro": ["/etc/ssl"], "rw": ["/work"], "network": false })), None
)]
#[case::no_rw_is_inside_every_root(
    &["/work"], &[], Some(json!({ "ro": ["/opt"], "network": true })), None
)]
#[case::rw_outside_roots(
    &["/work"], &[], Some(json!({ "rw": ["/data"], "network": false })), Some("`roots`")
)]
#[case::rw_beside_roots_sharing_a_prefix(
    &["/work"], &[], Some(json!({ "rw": ["/workshop"], "network": false })), Some("`roots`")
)]
#[case::relative_rw_has_no_location_yet(
    &["/work"], &[], Some(json!({ "rw": ["out"], "network": false })), Some("`roots`")
)]
#[case::network_next_to_domains(
    &[], &["api.test"], Some(json!({ "network": true })), Some("`allowed_domains`")
)]
#[case::network_with_no_domains_is_fine(
    &[], &[], Some(json!({ "network": true })), None
)]
#[case::both_uncovered(
    &["/work"], &["api.test"], Some(json!({ "rw": ["/data"], "network": true })),
    Some("`allowed_domains` and `roots`")
)]
fn sandbox_replaces_unconfined_shell_only_where_it_confines(
    #[case] roots: &[&str],
    #[case] domains: &[&str],
    #[case] sandbox: Option<Value>,
    #[case] uncovered: Option<&str>,
) {
    let result = parse(with_agents(bash_agent(roots, domains, sandbox)));

    match (result, uncovered) {
        (Ok(_), None) => {},
        (Err(err), Some(what)) => {
            assert!(
                err.contains("`a`") && err.contains(what) && err.contains("unconfined_shell"),
                "{err}"
            );
            assert!(
                err.contains("`sandbox`"),
                "the hint should name the sandbox: {err}"
            );
        },
        (other, expected) => panic!("expected {expected:?}, got {other:?}"),
    }
}

#[test]
fn unconfined_shell_still_accepts_an_uncovered_sandbox() {
    let mut agents = bash_agent(&["/work"], &["api.test"], Some(json!({ "network": true })));
    agents["a"]["policy"]["unconfined_shell"] = json!(true);

    parse(with_agents(agents)).expect("the escape hatch is explicit");
}

#[test]
fn sandbox_needs_bash_to_apply_to() {
    let mut agents = bash_agent(&[], &[], Some(json!({ "network": false })));
    agents["a"]["allowed_tools"] = json!([]);

    let err = parse(with_agents(agents)).expect_err("dead config");

    assert!(
        err.contains("sets `sandbox` but does not list `Bash`"),
        "{err}"
    );
}

#[rstest::rstest]
#[case::parent_dir(json!({ "ro": ["/a/../b"], "network": false }), "`..`")]
#[case::root(json!({ "rw": ["/"], "network": false }), "file system root")]
#[case::empty(json!({ "rw": [""], "network": false }), "is empty")]
fn sandbox_paths_are_checked_for_commands_and_agents(
    #[case] sandbox: Value,
    #[case] expected: &str,
) {
    let mut value = with_agents(bash_agent(&[], &[], Some(sandbox.clone())));
    value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": sandbox } });

    let err = parse(value).expect_err("unusable path");

    assert!(err.contains("commands.run.sandbox"), "{err}");
    assert!(err.contains("agent `a` sandbox"), "{err}");
    assert!(err.contains(expected), "{err}");
}

#[test]
fn relative_sandbox_paths_are_valid_for_a_command() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["t"], "sandbox": { "ro": ["src"], "rw": ["./out"], "network": false } }
    });

    parse(value).expect("they resolve against the pipeline directory at run start");
}

#[test]
fn sandbox_must_state_its_network_choice() {
    let mut value = minimal();
    value["commands"] = json!({ "run": { "argv": ["t"], "sandbox": { "rw": ["/w"] } } });

    let err = parse(value).expect_err("network is required");

    assert!(err.contains("commands.run.sandbox"), "{err}");
}

#[test]
fn sandbox_survives_the_plan_round_trip() {
    let mut value = minimal();
    value["commands"] = json!({
        "run": { "argv": ["t"], "sandbox": { "ro": ["/a"], "rw": ["/b"], "network": true } }
    });
    let spec = parse(value).expect("valid");

    let out = spec.to_plan_value().expect("serializes");

    assert_eq!(
        out["commands"]["run"]["sandbox"],
        json!({ "ro": ["/a"], "rw": ["/b"], "network": true })
    );
}
