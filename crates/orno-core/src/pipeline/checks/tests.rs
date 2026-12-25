use serde_json::{Value, json};

use crate::pipeline::PipelineSpec;
use crate::test_support::rerun::{current_test, is_rerun, with_env};
use crate::util::git::test_repo;

#[test]
fn an_outer_git_dir_does_not_hide_the_managed_worktree_root() {
    if !is_rerun() {
        let repo = test_repo::init();
        with_env(
            &current_test!(),
            &[
                ("GIT_DIR", "/nonexistent".as_ref()),
                ("ORNO_TEST_REPO", repo.path().as_os_str()),
            ],
        );
        return;
    }
    let repo = std::path::PathBuf::from(std::env::var_os("ORNO_TEST_REPO").expect("repo"))
        .canonicalize()
        .expect("resolve the repository");

    assert_eq!(
        super::managed_worktree_root(&repo),
        Some(repo.join(".git/orno-worktrees"))
    );
}

fn agent(tools: &[&str], policy_patch: &Value) -> Value {
    let mut policy = json!({
        "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
        "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
        "max_parse_retries": 0
    });
    for (key, value) in policy_patch.as_object().expect("patch is an object") {
        policy[key] = value.clone();
    }
    json!({ "model": "m", "provider": "openai", "allowed_tools": tools, "policy": policy })
}

fn pipeline(child_tools: &[&str], child_patch: &Value) -> Value {
    let parent = agent(
        &["subagent.child"],
        &json!({
            "max_subagent_depth": 1,
            "roots": ro_vendor_roots(),
        }),
    );
    json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "agents": { "parent": parent, "child": agent(child_tools, child_patch) },
    })
}

fn sandbox() -> Value {
    json!({ "rw": ["/w/src"], "network": false })
}

#[rstest::rstest]
#[case::bash_with_no_roots(&["Bash"], json!({ "unconfined_shell": true }), Some("declares no `roots`"))]
#[case::bash_with_no_sandbox(
    &["Bash"],
    json!({ "roots": ["/w/src"], "unconfined_shell": true }),
    Some("has no `sandbox`")
)]
#[case::bash_with_unconfined_shell(
    &["Bash"],
    json!({ "roots": ["/w/src"], "sandbox": sandbox(), "unconfined_shell": true }),
    Some("sets `unconfined_shell`")
)]
#[case::bash_sandboxed_in_its_roots(
    &["Bash"],
    json!({ "roots": ["/w/src"], "sandbox": sandbox() }),
    None
)]
#[case::read_only_with_no_roots(&[], json!({}), None)]
fn checks_bash_child_of_a_parent_with_an_ro_root(
    #[case] child_tools: &[&str],
    #[case] child_patch: Value,
    #[case] rejected_for: Option<&str>,
) {
    let got = PipelineSpec::from_plan_value(pipeline(child_tools, &child_patch), &[]);

    match (got, rejected_for) {
        (Ok(_), None) => {},
        (Err(err), Some(gap)) => {
            let err = err.to_string();
            assert!(
                err.contains("agent `parent` cannot delegate to `child`")
                    && err.contains(gap)
                    && err.contains("`/w/vendor`"),
                "{err}"
            );
        },
        (got, want) => panic!("expected rejection for {want:?}, got {got:?}"),
    }
}

fn ro_vendor_roots() -> Value {
    json!(["/w", { "path": "/w/vendor", "mode": "ro" }])
}

// `parent` -> `mid` (with `mid_roots`) -> `leaf`.
fn chain(
    parent_roots: &Value,
    mid_roots: &Value,
    leaf_tools: &[&str],
    leaf_patch: &Value,
) -> Value {
    json!({
        "budget": { "max_agent_calls": 3, "timeout_secs": 60 },
        "agents": {
            "parent": agent(
                &["subagent.mid"],
                &json!({ "max_subagent_depth": 2, "roots": parent_roots }),
            ),
            "mid": agent(
                &["subagent.leaf"],
                &json!({ "max_subagent_depth": 1, "roots": mid_roots }),
            ),
            "leaf": agent(leaf_tools, leaf_patch),
        },
    })
}

fn assert_rejected_naming(
    got: Result<PipelineSpec, crate::error::PipelineError>,
    needles: Option<&[&str]>,
) {
    match (got, needles) {
        (Ok(_), None) => {},
        (Err(err), Some(needles)) => {
            let err = err.to_string();
            assert!(
                needles.iter().all(|needle| err.contains(needle)),
                "{needles:?} in {err}"
            );
        },
        (got, needles) => panic!("expected rejection naming {needles:?}, got {got:?}"),
    }
}

const PARENT_LEAF_VENDOR: Option<&[&str]> = Some(&["`parent`", "`leaf`", "/w/vendor"]);

// `mid` declares no roots, so `leaf` answers to `parent`, its nearest jailing ancestor.
#[rstest::rstest]
#[case::rw_leaf_root_on_the_ro_root(
    ro_vendor_roots(),
    &["Write"],
    json!({ "roots": ["/w/vendor"] }),
    PARENT_LEAF_VENDOR
)]
#[case::unconfined_bash_leaf_without_roots(
    ro_vendor_roots(),
    &["Bash"],
    json!({ "unconfined_shell": true }),
    PARENT_LEAF_VENDOR
)]
#[case::web_only_leaf_without_roots(ro_vendor_roots(), &["WebFetch"], json!({}), None)]
#[case::rw_leaf_root_in_an_all_rw_chain(
    json!(["/w"]),
    &["Write"],
    json!({ "roots": ["/w/src"] }),
    None
)]
#[case::unconfined_bash_leaf_in_an_all_rw_chain(
    json!(["/w"]),
    &["Bash"],
    json!({ "unconfined_shell": true }),
    None
)]
fn checks_a_grandchild_against_its_nearest_jailing_ancestor(
    #[case] parent_roots: Value,
    #[case] leaf_tools: &[&str],
    #[case] leaf_patch: Value,
    #[case] rejected_naming: Option<&[&str]>,
) {
    let plan = chain(&parent_roots, &json!([]), leaf_tools, &leaf_patch);

    assert_rejected_naming(PipelineSpec::from_plan_value(plan, &[]), rejected_naming);
}

// `mid` has its own rw-only root `/w/src`; `leaf` must satisfy both `mid` and `parent`.
#[rstest::rstest]
#[case::rw_leaf_root_inside_the_mid_root(&["Write"], json!({ "roots": ["/w/src/x"] }), None)]
#[case::rw_leaf_root_outside_the_mid_root(
    &["Write"],
    json!({ "roots": ["/w/other"] }),
    Some(&["`mid`", "`leaf`", "/w/other"][..])
)]
#[case::unconfined_bash_leaf_without_roots(
    &["Bash"],
    json!({ "unconfined_shell": true }),
    PARENT_LEAF_VENDOR
)]
fn checks_a_grandchild_against_every_jailing_ancestor(
    #[case] leaf_tools: &[&str],
    #[case] leaf_patch: Value,
    #[case] rejected_naming: Option<&[&str]>,
) {
    let plan = chain(
        &ro_vendor_roots(),
        &json!(["/w/src"]),
        leaf_tools,
        &leaf_patch,
    );

    assert_rejected_naming(PipelineSpec::from_plan_value(plan, &[]), rejected_naming);
}

// Depth strictly decreases along every edge, so the depth rule rejects any
// cycle; validation must still return rather than walk the cycle forever.
#[test]
fn checks_cyclic_delegation_below_an_ro_root_is_rejected_by_the_depth_rule() {
    let plan = json!({
        "budget": { "max_agent_calls": 3, "timeout_secs": 60 },
        "agents": {
            "parent": agent(
                &["subagent.a"],
                &json!({ "max_subagent_depth": 2, "roots": ro_vendor_roots() }),
            ),
            "a": agent(&["subagent.b"], &json!({ "max_subagent_depth": 1 })),
            "b": agent(&["subagent.a"], &json!({})),
        },
    });

    let err = PipelineSpec::from_plan_value(plan, &[])
        .expect_err("a cycle cannot pass the depth rule")
        .to_string();

    assert!(
        err.contains(
            "agent `b` (max_subagent_depth=0) cannot delegate to `a` (max_subagent_depth=1); \
                 child must be at most parent - 1"
        ),
        "{err}"
    );
}
