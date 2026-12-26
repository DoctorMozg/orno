use std::process::Command;
use std::time::Duration;

use serde_json::{Value, json};

use super::*;

const LOADER_CHILD: &str = "ORNO_TEST_WORKSPACE_LOADER_CHILD";

pub(in crate::commands) fn in_loader_child() -> bool {
    std::env::var_os(LOADER_CHILD).is_some()
}

pub(in crate::commands) fn loader_child(cwd: &Path) -> assert_cmd::Command {
    let thread = std::thread::current();
    let mut command = Command::new(std::env::current_exe().expect("current test binary"));
    command
        .args(["--exact", thread.name().expect("test name"), "--nocapture"])
        .current_dir(cwd)
        .env(LOADER_CHILD, "1")
        .env("ORNO_TEST_LLM_TRANSPORT", "dummy");
    let mut command = assert_cmd::Command::from_std(command);
    command.timeout(Duration::from_secs(10));
    command
}

pub(in crate::commands) fn overlap_plan(workspace: &Path, delegated: bool) -> Value {
    let protected = workspace.join("protected");
    let mount = protected.join("mount");
    let writable = workspace.join("writable");
    std::fs::create_dir_all(&mount).expect("create the fixture mount");
    std::fs::create_dir(&writable).expect("create the separate writable root");
    let agent = |tool: &str, depth: u32| {
        json!({
            "model": "fixture",
            "provider": "openai",
            "allowed_tools": [tool],
            "policy": {
                "max_iterations": 1,
                "max_total_tokens": 100,
                "max_tool_calls": 1,
                "max_subagent_depth": depth,
                "allow_mutations": true,
                "allow_network": false
            }
        })
    };
    let mut agents = if delegated {
        json!({
            "parent": agent("subagent.middle", 2),
            "middle": agent("subagent.leaf", 1),
            "leaf": agent("cmd.local", 0),
        })
    } else {
        json!({"parent": agent("cmd.local", 0)})
    };
    agents["parent"]["policy"]["roots"] = json!([writable, {"path": protected, "mode": "ro"}]);
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 5},
        "agents": agents,
        "commands": {
            "local": {
                "argv": ["fixture-never-executed"],
                "sandbox": {"rw": [mount], "network": false},
                "tool": {"description": "Local fixture", "effect": "mutations"}
            }
        }
    })
}

#[tokio::test]
async fn workspace_loader_file_rejects_fixed_overlap() {
    check_file_loader(false, false).await;
}

#[tokio::test]
async fn workspace_loader_file_rejects_an_ancestors_overlap() {
    check_file_loader(true, false).await;
}

#[tokio::test]
async fn workspace_loader_file_accepts_declared_relocation() {
    check_file_loader(false, true).await;
}

async fn check_file_loader(delegated: bool, git: bool) {
    if !in_loader_child() {
        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        // libtest also succeeds when the name matches no test at all.
        loader_child(dir.path())
            .assert()
            .success()
            .stdout(predicates::str::contains("test result: ok. 1 passed;"));
        return;
    }

    let cwd = std::env::current_dir().expect("fixture process workspace");
    let mut plan = overlap_plan(&cwd, delegated);
    if git {
        plan["git"] = json!({"repo": ".", "max_worktrees": 1});
    }
    let path = cwd.join("pipeline.mjs");
    if !git {
        let mount = &mut plan["commands"]["local"]["sandbox"]["rw"];
        let overlapping_mount = std::mem::replace(mount, json!([cwd.join("writable")]));
        load_fixture_plan(&path, &plan)
            .await
            .expect("the same plan with a disjoint writable mount must load");
        plan["commands"]["local"]["sandbox"]["rw"] = overlapping_mount;
    }

    let loaded = load_fixture_plan(&path, &plan).await;
    if git {
        let spec = loaded.expect("a declared workspace can relocate the mount");
        assert!(spec.git.is_some());
    } else {
        let error = loaded.expect_err("an overlapping mount must fail during plan loading");
        assert!(
            error
                .to_string()
                .contains("pipeline plan validation failed"),
            "{error:#}"
        );
    }
}

async fn load_fixture_plan(path: &Path, plan: &Value) -> Result<PipelineSpec> {
    let source = format!(
        "export function plan() {{ return {plan}; }}\nexport async function run() {{ return null; }}"
    );
    std::fs::write(path, source).expect("write the fixture pipeline");
    load_spec(path, &RunFlags::default()).await
}
// Begin file loader tests for managed Git roots

fn isolate_fixture_git(command: &mut assert_cmd::Command, workspace: &Path) {
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            command.env_remove(key);
        }
    }
    command
        .env("HOME", workspace)
        .env("XDG_CONFIG_HOME", workspace)
        .env("GIT_CONFIG_NOSYSTEM", "1");
}

pub(in crate::commands) fn managed_loader_child(workspace: &Path) -> assert_cmd::Command {
    let mut child = loader_child(workspace);
    isolate_fixture_git(&mut child, workspace);
    child
}

pub(in crate::commands) fn managed_overlap_plan(workspace: &Path, delegated: bool) -> Value {
    let mut git = assert_cmd::Command::new("git");
    isolate_fixture_git(&mut git, workspace);
    git.args(["init", "--quiet", "--initial-branch=main", "--template="])
        .current_dir(workspace)
        .timeout(Duration::from_secs(5))
        .assert()
        .success();
    let common = workspace.join(".git");
    let mount = common.join("fixture-mount");
    std::fs::create_dir(&mount).expect("create the overlapping writable mount");

    let mut plan = overlap_plan(workspace, delegated);
    plan["git"] = json!({"repo": ".", "max_worktrees": 1});
    plan["agents"]["parent"]["policy"]["roots"][1]["path"] = json!(common);
    plan["commands"]["local"]["sandbox"]["rw"] = json!([mount]);
    plan
}

#[tokio::test]
async fn file_loader_rejects_direct_overlap_retained_by_managed_git() {
    check_managed_overlap(false).await;
}

#[tokio::test]
async fn file_loader_rejects_delegated_overlap_retained_by_managed_git() {
    check_managed_overlap(true).await;
}

#[tokio::test]
async fn file_loader_accepts_disjoint_mount_beside_retained_git_root() {
    const DELEGATED: &str = "ORNO_TEST_DISJOINT_MOUNT_DELEGATED";

    if !in_loader_child() {
        for delegated in [false, true] {
            let dir = tempfile::tempdir().expect("create an isolated process workspace");
            managed_loader_child(dir.path())
                .env(DELEGATED, delegated.to_string())
                .assert()
                .success();
        }
        return;
    }

    let cwd = std::env::current_dir().expect("fixture process workspace");
    let delegated = std::env::var(DELEGATED).is_ok_and(|value| value == "true");
    let mut plan = managed_overlap_plan(&cwd, delegated);
    plan["commands"]["local"]["sandbox"]["rw"] = json!([cwd.join("writable")]);
    load_fixture_plan(&cwd.join("pipeline.mjs"), &plan)
        .await
        .expect("a mount disjoint from the retained read-only Git root must load");
}

async fn check_managed_overlap(delegated: bool) {
    if !in_loader_child() {
        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        managed_loader_child(dir.path()).assert().success();
        return;
    }

    let cwd = std::env::current_dir().expect("fixture process workspace");
    let plan = managed_overlap_plan(&cwd, delegated);
    let path = cwd.join("pipeline.mjs");
    let mut relocatable = plan.clone();
    relocatable["agents"]["parent"]["policy"]["roots"][1]["path"] = json!(cwd.join("protected"));
    relocatable["commands"]["local"]["sandbox"]["rw"] = json!([cwd.join("protected/mount")]);
    load_fixture_plan(&path, &relocatable)
        .await
        .expect("a managed worktree can move the mount outside this read-only root");

    let error = load_fixture_plan(&path, &plan)
        .await
        .expect_err("every managed worktree overlaps the retained Git root");
    assert!(
        error
            .to_string()
            .contains("pipeline plan validation failed"),
        "{error:#}"
    );
}
pub(in crate::commands) fn invalid_inner_git_enclosing_plan(
    workspace: &Path,
    delegated: bool,
) -> Value {
    let mut plan = managed_overlap_plan(workspace, delegated);
    let inner = workspace.join("inner");
    let metadata = inner.join(".git");
    for directory in [metadata.join("objects"), metadata.join("refs")] {
        std::fs::create_dir_all(directory).expect("create the inner fixture directories");
    }
    std::fs::write(metadata.join("HEAD"), "invalid HEAD\n")
        .expect("write the deliberately invalid inner metadata");
    let mut probe = assert_cmd::Command::new("git");
    isolate_fixture_git(&mut probe, workspace);
    let discovered = probe
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        .current_dir(&inner)
        .timeout(Duration::from_secs(5))
        .assert()
        .success();
    let common = String::from_utf8_lossy(&discovered.get_output().stdout);
    assert_eq!(
        Path::new(common.trim())
            .canonicalize()
            .expect("Git's discovered common directory"),
        workspace
            .join(".git")
            .canonicalize()
            .expect("the enclosing common directory"),
    );

    plan["git"]["repo"] = json!("inner");
    plan
}

pub(in crate::commands) fn invalid_inner_git_plan(workspace: &Path) -> Value {
    let mut plan = invalid_inner_git_enclosing_plan(workspace, false);
    let metadata = workspace.join("inner/.git");
    let mount = metadata.join("fixture-mount");
    std::fs::create_dir_all(&mount).expect("create the inner fixture mount");
    plan["agents"]["parent"]["policy"]["roots"][1]["path"] = json!(metadata);
    plan["commands"]["local"]["sandbox"]["rw"] = json!([mount]);
    plan
}

#[tokio::test]
async fn file_loader_admits_relocation_with_invalid_inner_git_metadata() {
    if !in_loader_child() {
        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        managed_loader_child(dir.path()).assert().success();
        return;
    }

    let cwd = std::env::current_dir().expect("fixture process workspace");
    let plan = invalid_inner_git_plan(&cwd);
    load_fixture_plan(&cwd.join("pipeline.mjs"), &plan)
        .await
        .unwrap_or_else(|error| panic!("Git selects the enclosing repository: {error:#}"));
}

#[tokio::test]
async fn file_loader_rejects_enclosing_overlap_with_invalid_inner_git_metadata() {
    const DELEGATED: &str = "ORNO_TEST_ENCLOSING_OVERLAP_DELEGATED";

    if !in_loader_child() {
        for delegated in [false, true] {
            let dir = tempfile::tempdir().expect("create an isolated process workspace");
            managed_loader_child(dir.path())
                .env(DELEGATED, delegated.to_string())
                .assert()
                .success()
                .stdout(predicates::str::contains("test result: ok. 1 passed;"));
        }
        return;
    }

    let cwd = std::env::current_dir().expect("fixture process workspace");
    let delegated = std::env::var(DELEGATED).is_ok_and(|value| value == "true");
    let plan = invalid_inner_git_enclosing_plan(&cwd, delegated);
    let path = cwd.join("pipeline.mjs");
    let mut disjoint = plan.clone();
    disjoint["commands"]["local"]["sandbox"]["rw"] = json!([cwd.join("writable")]);
    load_fixture_plan(&path, &disjoint)
        .await
        .expect("a mount disjoint from the enclosing Git root must load");

    let error = load_fixture_plan(&path, &plan)
        .await
        .expect_err("enclosing checkout's retained read-only Git root must reject the overlap");
    assert!(
        error
            .to_string()
            .contains("pipeline plan validation failed"),
        "{error:#}"
    );
    let direct = PipelineSpec::from_plan_value_with(
        plan,
        &[],
        &ValidationOptions::default().with_git_only_workspaces(),
    )
    .expect_err("validation must report the enclosing Git root overlap");
    let detail = direct.to_string();
    assert!(
        detail.contains("overlaps the read-only root")
            && detail.contains(cwd.join(".git").to_str().expect("fixture path is UTF-8")),
        "{detail}"
    );
}
// End file loader tests for managed Git roots
