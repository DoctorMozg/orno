use std::path::PathBuf;

use serde_json::{Value, json};

use crate::pipeline::{PipelineSpec, ValidationOptions};
use crate::test_support::rerun::{current_test, is_rerun, with_env};
use crate::util::git::test_repo;

use super::spec::validate_spec;
use super::workspace::WorkspaceContext;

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
    let repo = PathBuf::from(std::env::var_os("ORNO_TEST_REPO").expect("repo"))
        .canonicalize()
        .expect("resolve the repository");

    assert_eq!(
        super::workspace::managed_worktree_root(&repo),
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
        super::workspace::managed_worktree_root(&inner),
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
        super::workspace::managed_worktree_root(&linked.canonicalize().expect("canonical linked")),
        None
    );
}

#[test]
fn managed_worktree_root_accepts_dot_git_directory_and_rejects_bare_repo() {
    let repo = test_repo::init();
    let root = repo.path().canonicalize().expect("canonical repo root");
    let dot_git = root.join(".git");
    assert_eq!(
        super::workspace::managed_worktree_root(&dot_git),
        Some(dot_git.join("orno-worktrees"))
    );
    assert_eq!(
        super::workspace::managed_worktree_root(&dot_git.join("objects")),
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
        super::workspace::managed_worktree_root(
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
        assert_eq!(super::workspace::managed_worktree_root(&root), expected);
        assert_eq!(super::workspace::managed_worktree_root(&sub), expected);
        assert_eq!(
            super::workspace::managed_worktree_root(&root.join(".git")),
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

fn command_root_spec(ro_root: &str, mount: &str) -> PipelineSpec {
    serde_json::from_value(json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "git": { "repo": ".", "max_worktrees": 1 },
        "commands": {
            "build": {
                "argv": ["true"],
                "sandbox": { "network": false, "rw": [mount] },
                "tool": { "description": "build", "effect": "mutations" }
            }
        },
        "agents": {
            "worker": agent(
                &["cmd.build"],
                &json!({
                    "roots": ["/virtual/work", { "path": ro_root, "mode": "ro" }]
                }),
            )
        }
    }))
    .expect("valid raw PipelineSpec JSON")
}

#[test]
fn pure_command_root_checks_run_without_git_repo_or_process_cwd() {
    let options = ValidationOptions::default().with_git_only_workspaces();
    let spec = command_root_spec("/virtual/repo/vendor", "/virtual/repo/vendor");

    // Mount inside cwd can relocate when managed worktrees sit outside the retained ro root.
    let relocated_ok = WorkspaceContext::pure(
        Some(PathBuf::from("/virtual/repo")),
        None,
        Some(PathBuf::from("/virtual/repo/.git/orno-worktrees")),
    );
    validate_spec(&spec, &options, &relocated_ok)
        .expect("mount under cwd relocates away from unrelated ro root");

    // When managed worktrees sit under the retained ro root, relocation cannot escape the overlap.
    let worktrees_under_ro = command_root_spec("/virtual/repo", "/virtual/repo/src");
    let blocked = validate_spec(&worktrees_under_ro, &options, &relocated_ok)
        .expect_err("retained ro root covering worktrees blocks relocation")
        .to_string();
    assert!(
        blocked.contains("`cmd.build` sandbox `rw` path `/virtual/repo/src` overlaps"),
        "{blocked}"
    );

    // A mount outside cwd never relocates even when worktrees sit elsewhere.
    let outside_cwd = WorkspaceContext::pure(
        Some(PathBuf::from("/virtual/other")),
        None,
        Some(PathBuf::from("/virtual/other/.git/orno-worktrees")),
    );
    let err = validate_spec(&spec, &options, &outside_cwd)
        .expect_err("mount outside cwd cannot relocate")
        .to_string();
    assert!(
        err.contains("`cmd.build` sandbox `rw` path `/virtual/repo/vendor` overlaps"),
        "{err}"
    );

    // Relative mount joined against mount_base resolves purely without touching process cwd.
    let relative = command_root_spec("/virtual/base/sub", "sub");
    let with_base = WorkspaceContext::pure(
        Some(PathBuf::from("/virtual/other")),
        Some(PathBuf::from("/virtual/base")),
        None,
    );
    let err = validate_spec(&relative, &options, &with_base)
        .expect_err("relative mount under mount_base overlaps ro root")
        .to_string();
    assert!(
        err.contains("`cmd.build` sandbox `rw` path `sub` overlaps"),
        "{err}"
    );
}

#[test]
fn resolve_skips_git_discovery_for_unrelated_agents_and_filesystem_root_ro() {
    let repo = test_repo::init();
    let root = repo.path().canonicalize().expect("canonical repo");
    #[cfg(feature = "script")]
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_workspace_paths(&root, Some(&root));
    #[cfg(not(feature = "script"))]
    let options = ValidationOptions::default().with_git_only_workspaces();

    // Unrelated agents (one with an ro root, another with cmd.build) need no workspace probing.
    let unrelated: PipelineSpec = serde_json::from_value(json!({
        "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
        "git": { "repo": root.to_str().expect("utf8"), "max_worktrees": 1 },
        "commands": {
            "build": {
                "argv": ["true"],
                "sandbox": { "network": false, "rw": ["/virtual/src"] },
                "tool": { "description": "build", "effect": "mutations" }
            }
        },
        "agents": {
            "reader": agent(&[], &json!({ "roots": ["/virtual/work", { "path": "/virtual/ro", "mode": "ro" }] })),
            "runner": agent(&["cmd.build"], &json!({}))
        }
    }))
    .expect("valid unrelated spec");
    let ctx = WorkspaceContext::resolve(&unrelated, &options);
    assert!(ctx.cwd().is_none());
    assert!(ctx.managed_worktree_root().is_none());

    // Mounts outside cwd cannot relocate, so Git discovery is skipped even with a non-`/` ro root.
    let outside = command_root_spec("/virtual/ro", "/virtual/src");
    let ctx = WorkspaceContext::resolve(&outside, &options);
    assert!(ctx.managed_worktree_root().is_none());

    // On Unix, a `/` retained ro root protects workspaces even when the mount is inside cwd.
    #[cfg(unix)]
    {
        let cwd = std::env::current_dir()
            .expect("cwd")
            .canonicalize()
            .expect("canonical cwd");
        let root_ro = command_root_spec("/", cwd.to_str().expect("utf8 cwd"));
        let ctx = WorkspaceContext::resolve(&root_ro, &options);
        assert!(ctx.managed_worktree_root().is_none());

        // `link` and `link/.` targeting a regular file must resolve independently in one pass:
        // `link` resolves to the file target while `link/.` fails canonicalization.
        let dir = tempfile::tempdir().expect("tempdir");
        let real_dir = dir.path().canonicalize().expect("canonical tempdir");
        let target_file = real_dir.join("target.txt");
        std::fs::write(&target_file, "ok").expect("write target");
        let file_link = real_dir.join("link");
        std::os::unix::fs::symlink(&target_file, &file_link).expect("symlink");
        let dot_link = file_link.join(".");
        let both_spec = command_root_spec(
            file_link.to_str().expect("utf8"),
            dot_link.to_str().expect("utf8"),
        );
        let ctx = WorkspaceContext::resolve(&both_spec, &options);
        assert_eq!(ctx.locate(&file_link), target_file);
        assert_eq!(ctx.locate(&dot_link), file_link);
        assert_ne!(ctx.locate(&dot_link), target_file);

        // Pure path resolution matches OS `std::path::absolute`: on Unix `..` stays uncollapsed.
        let pure = WorkspaceContext::pure(Some(PathBuf::from("/virtual/repo")), None, None);
        assert_eq!(
            pure.locate(std::path::Path::new("a/../b")),
            PathBuf::from("/virtual/repo/a/../b")
        );
    }
}

#[test]
fn validate_retry_and_output_cap_error_paths() {
    use crate::pipeline::schema::{AgentPolicy, RetryPolicy};

    let mut errors = Vec::new();
    super::budgets::validate_retry(
        "retry",
        &RetryPolicy {
            max_attempts: 0,
            base_delay_ms: 0,
            max_delay_ms: 0,
        },
        &mut errors,
    );
    super::budgets::validate_retry(
        "retry",
        &RetryPolicy {
            max_attempts: 2,
            base_delay_ms: 100,
            max_delay_ms: 50,
        },
        &mut errors,
    );
    assert!(
        errors.iter().any(|e| e.contains("max_attempts")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("base_delay_ms")),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e.contains("max_delay_ms")),
        "{errors:?}"
    );

    let mut policy = AgentPolicy::new(3, 1000, 0, 0);
    policy.max_output_tokens = Some(0);
    let mut cap_errors = Vec::new();
    super::budgets::validate_output_cap("a", &policy, Some(100), &mut cap_errors);
    policy.max_output_tokens = Some(100);
    super::budgets::validate_output_cap("a", &policy, Some(100), &mut cap_errors);
    assert_eq!(cap_errors.len(), 2, "{cap_errors:?}");
}

#[test]
fn validate_budgets_and_cost_error_paths() {
    use crate::pipeline::schema::{
        AgentConfig, AgentPolicy, OnHistoryOverflow, OnIterationLimit, Price,
    };

    let mut bad_policy = AgentPolicy::new(0, 0, 0, 0);
    bad_policy.max_parse_retries = 99;
    bad_policy.max_output_corrections = Some(99);
    bad_policy.on_iteration_limit = OnIterationLimit::WrapUp;
    bad_policy.on_history_overflow = OnHistoryOverflow::Summarize;
    bad_policy.max_message_history_bytes = None;
    bad_policy.max_cost_usd = Some(-1.0);
    let mut cfg = AgentConfig::new("m", "openai", bad_policy);
    cfg.allowed_tools = vec!["Read".into()];
    cfg.price = Some(Price {
        input_usd_per_mtok: -1.0,
        output_usd_per_mtok: f64::NAN,
        cache_read_usd_per_mtok: Some(f64::INFINITY),
        cache_write_usd_per_mtok: Some(-0.5),
        cache_write_1h_usd_per_mtok: Some(-0.1),
    });

    let mut errors = Vec::new();
    super::budgets::validate_budgets("a", &cfg, &mut errors);
    super::budgets::validate_cost("a", &cfg, &mut errors);
    for expected in [
        "max_iterations must be > 0",
        "max_total_tokens must be > 0",
        "max_tool_calls is 0 but agent has allowed_tools",
        "max_parse_retries must be at most",
        "max_output_corrections must be at most",
        "max_output_corrections needs an output_schema",
        "needs max_iterations >= 2",
        "on_history_overflow is `summarize`",
        "max_cost_usd must be a finite number greater than zero",
        "price.input_usd_per_mtok",
        "price.output_usd_per_mtok",
        "price.cache_read_usd_per_mtok",
        "price.cache_write_usd_per_mtok",
        "price.cache_write_1h_usd_per_mtok",
    ] {
        assert!(
            errors.iter().any(|e| e.contains(expected)),
            "missing `{expected}` in {errors:?}"
        );
    }
    assert_eq!(errors.len(), 14, "{errors:?}");
}

#[test]
fn validate_output_schema_and_cost_coverage_error_paths() {
    use crate::pipeline::schema::{AgentConfig, AgentPolicy, OnIterationLimit};
    use crate::pipeline::spec::SpecBudget;

    let mut policy = AgentPolicy::new(2, 1000, 0, 0);
    policy.on_iteration_limit = OnIterationLimit::WrapUp;
    let mut cfg = AgentConfig::new("m", "openai", policy);
    cfg.output_schema = Some(json!({"type": "not-a-valid-json-schema-type"}));

    let mut wrap_up_errors = Vec::new();
    super::budgets::validate_budgets("a", &cfg, &mut wrap_up_errors);
    assert!(
        wrap_up_errors
            .iter()
            .any(|e| e.contains("conflicts with output_schema")),
        "{wrap_up_errors:?}"
    );

    let mut schema_errors = Vec::new();
    super::budgets::validate_output_schema("a", &cfg, &mut schema_errors);
    assert_eq!(schema_errors.len(), 2, "{schema_errors:?}");
    assert!(
        schema_errors
            .iter()
            .any(|e| e.contains("output_schema is set but max_tool_calls is 0")),
        "{schema_errors:?}"
    );
    assert!(
        schema_errors.iter().any(|e| e.contains("Respond")),
        "{schema_errors:?}"
    );

    let mut spec = PipelineSpec::new(SpecBudget::new(2, 60));
    let mut root_policy = AgentPolicy::new(3, 1000, 1, 1);
    root_policy.max_cost_usd = Some(1.0);
    let mut root_cfg = AgentConfig::new("m", "openai", root_policy);
    root_cfg.allowed_tools = vec!["subagent.child".into()];
    spec.agents.insert("root".into(), root_cfg);
    spec.agents.insert(
        "child".into(),
        AgentConfig::new("m", "openai", AgentPolicy::new(3, 1000, 0, 0)),
    );
    let mut cost_errors = Vec::new();
    super::budgets::validate_cost_coverage(&spec, &mut cost_errors);
    assert_eq!(cost_errors.len(), 2, "{cost_errors:?}");
    assert!(cost_errors.iter().any(|e| e.contains("agent `root`")));
    assert!(cost_errors.iter().any(|e| e.contains("agent `child`")));
}
