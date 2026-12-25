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
        super::delegation::managed_worktree_root(&repo),
        Some(repo.join(".git/orno-worktrees"))
    );
}

#[test]
fn managed_worktree_root_uses_enclosing_checkout_when_inner_git_metadata_is_invalid() {
    let repo = test_repo::init();
    let root = repo.path().canonicalize().expect("canonical repo root");
    let inner = root.join("inner");
    let inner_git = inner.join(".git");
    std::fs::create_dir_all(inner_git.join("objects")).expect("create inner objects");
    std::fs::create_dir_all(inner_git.join("refs")).expect("create inner refs");
    std::fs::write(inner_git.join("HEAD"), "invalid HEAD\n").expect("write invalid inner HEAD");

    assert_eq!(
        super::delegation::managed_worktree_root(&inner),
        Some(root.join(".git/orno-worktrees"))
    );

    // Linked worktrees still have no static containment proof.
    let linked = root.join("linked-wt");
    test_repo::git(
        &root,
        &[
            "worktree",
            "add",
            "-b",
            "linked-check",
            linked.to_str().expect("UTF-8 path"),
        ],
    );
    assert_eq!(
        super::delegation::managed_worktree_root(&linked.canonicalize().expect("canonical linked")),
        None
    );
}

#[test]
fn managed_worktree_root_accepts_dot_git_directory_and_rejects_bare_repo() {
    let repo = test_repo::init();
    let root = repo.path().canonicalize().expect("canonical repo root");
    let dot_git = root.join(".git");
    assert_eq!(
        super::delegation::managed_worktree_root(&dot_git),
        Some(dot_git.join("orno-worktrees"))
    );
    assert_eq!(
        super::delegation::managed_worktree_root(&dot_git.join("objects")),
        Some(dot_git.join("orno-worktrees"))
    );

    // A bare repository literally named `.git` is not a standard working tree.
    let bare_parent = tempfile::tempdir().expect("bare parent");
    let bare_dot_git = bare_parent.path().join(".git");
    test_repo::git(
        bare_parent.path(),
        &[
            "init",
            "--bare",
            "-q",
            bare_dot_git.to_str().expect("UTF-8"),
        ],
    );
    assert_eq!(
        super::delegation::managed_worktree_root(
            &bare_dot_git.canonicalize().expect("canonical bare")
        ),
        None
    );
}

#[cfg(unix)]
#[test]
fn managed_worktree_root_preserves_trailing_whitespace_newlines_and_non_utf8_paths() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let base = tempfile::tempdir().expect("temp dir");
    // macOS APFS rejects non-UTF-8 path components; test raw bytes on Linux.
    #[cfg(target_os = "linux")]
    let names: &[&[u8]] = &[b"repo ", b"repo\nline", b"repo-\xff"];
    #[cfg(not(target_os = "linux"))]
    let names: &[&[u8]] = &[b"repo ", b"repo\nline"];
    for name in names {
        let dir = base.path().join(OsStr::from_bytes(name));
        std::fs::create_dir_all(&dir).expect("create repo dir");
        let mut cmd = crate::util::git::command();
        cmd.arg("-C").arg(&dir).args(["init", "-q"]);
        let status = cmd.into_std().status().expect("git init");
        assert!(status.success(), "git init failed for {dir:?}");
        let root = dir.canonicalize().expect("canonical repo");
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).expect("create sub");
        let expected = Some(root.join(".git/orno-worktrees"));
        assert_eq!(super::delegation::managed_worktree_root(&root), expected);
        assert_eq!(super::delegation::managed_worktree_root(&sub), expected);
        assert_eq!(
            super::delegation::managed_worktree_root(&root.join(".git")),
            expected
        );
    }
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
