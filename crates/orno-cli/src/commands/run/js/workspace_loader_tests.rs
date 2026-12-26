use serde_json::json;

use super::super::flags::SdkRunArgs;
use super::{Result, run_sdk};
use crate::commands::script::workspace_loader_tests::{
    in_loader_child, loader_child, overlap_plan,
};

#[tokio::test]
async fn workspace_loader_worker_rejects_fixed_overlap() -> Result<()> {
    check_worker_loader(false, false).await
}

#[tokio::test]
async fn workspace_loader_worker_rejects_an_ancestors_overlap() -> Result<()> {
    check_worker_loader(true, false).await
}

#[tokio::test]
async fn workspace_loader_worker_accepts_declared_relocation() -> Result<()> {
    check_worker_loader(false, true).await
}

async fn check_worker_loader(delegated: bool, git: bool) -> Result<()> {
    if in_loader_child() {
        return run_sdk(SdkRunArgs::default()).await;
    }

    let dir = tempfile::tempdir().expect("create an isolated process workspace");
    let mut plan = overlap_plan(dir.path(), delegated);
    let mut child = loader_child(dir.path());
    if git {
        plan["git"] = json!({"repo": "absent-repo", "max_worktrees": 1});
        // Sandbox admission precedes Git admission. Use a PATH without a backend.
        child.env("PATH", dir.path());
    }
    let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
    let output = child
        .write_stdin(format!("{start}\n"))
        .output()
        .expect("run the SDK Worker fixture");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
    assert!(
        !stdout.contains(r#""type":"started""#),
        "{stdout}\n{stderr}"
    );
    if git {
        assert!(
            stderr.contains("the run needs a sandbox it cannot set up"),
            "{stderr}"
        );
        return Ok(());
    }
    for message in [
        "validating the SDK pipeline plan",
        "`cmd.local`",
        "overlaps the read-only root",
    ] {
        assert!(stderr.contains(message), "{stderr}");
    }
    let protected = dir.path().join("protected");
    assert!(
        stderr.contains(protected.to_str().expect("fixture path is UTF-8")),
        "{stderr}"
    );
    if delegated {
        assert!(
            stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
            "{stderr}"
        );
    }
    Ok(())
}
// Begin SDK loader tests for managed Git roots

#[tokio::test]
async fn sdk_loader_rejects_direct_overlap_retained_by_managed_git() -> Result<()> {
    check_managed_overlap(false).await
}

#[tokio::test]
async fn sdk_loader_rejects_delegated_overlap_retained_by_managed_git() -> Result<()> {
    check_managed_overlap(true).await
}

async fn check_managed_overlap(delegated: bool) -> Result<()> {
    use crate::commands::script::workspace_loader_tests::{
        managed_loader_child, managed_overlap_plan,
    };

    if in_loader_child() {
        return run_sdk(SdkRunArgs::default()).await;
    }

    let dir = tempfile::tempdir().expect("create an isolated process workspace");
    let cwd = dir
        .path()
        .canonicalize()
        .expect("resolve the fixture checkout");
    let plan = managed_overlap_plan(&cwd, delegated);
    let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
    let output = managed_loader_child(&cwd)
        .write_stdin(format!("{start}\n"))
        .output()
        .expect("run the SDK Worker fixture");
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
    assert!(
        !stdout.contains(r#""type":"started""#),
        "{stdout}\n{stderr}"
    );
    for message in [
        "validating the SDK pipeline plan",
        "`cmd.local`",
        "overlaps the read-only root",
        cwd.join(".git").to_str().expect("fixture path is UTF-8"),
    ] {
        assert!(stderr.contains(message), "missing {message:?} in {stderr}");
    }
    if delegated {
        assert!(
            stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
            "{stderr}"
        );
    }
    Ok(())
}
#[tokio::test]
async fn sdk_loader_admits_relocation_with_invalid_inner_git_metadata() -> Result<()> {
    use crate::commands::script::workspace_loader_tests::{
        invalid_inner_git_plan, managed_loader_child,
    };

    if in_loader_child() {
        return run_sdk(SdkRunArgs::default()).await;
    }

    let dir = tempfile::tempdir().expect("create an isolated process workspace");
    let cwd = dir
        .path()
        .canonicalize()
        .expect("resolve the fixture checkout");
    let plan = invalid_inner_git_plan(&cwd);
    let system_path = std::env::var_os("PATH").expect("PATH for the fixture Git binary");
    let git_name = format!("git{}", std::env::consts::EXE_SUFFIX);
    let git = std::env::split_paths(&system_path)
        .map(|path| path.join(&git_name))
        .find(|path| path.is_file())
        .expect("find the fixture Git binary");
    std::fs::copy(git, cwd.join(git_name)).expect("keep Git available without a sandbox backend");
    let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
    let output = managed_loader_child(&cwd)
        .env("PATH", &cwd)
        .write_stdin(format!("{start}\n"))
        .output()
        .expect("run the SDK worker fixture");

    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
    assert!(
        stderr.contains("the run needs a sandbox it cannot set up"),
        "the plan must pass SDK admission and reach sandbox setup: {stderr}"
    );
    Ok(())
}

#[tokio::test]
async fn sdk_loader_rejects_enclosing_overlap_with_invalid_inner_git_metadata() -> Result<()> {
    use crate::commands::script::workspace_loader_tests::{
        invalid_inner_git_enclosing_plan, managed_loader_child,
    };

    if in_loader_child() {
        return run_sdk(SdkRunArgs::default()).await;
    }

    for delegated in [false, true] {
        let dir = tempfile::tempdir().expect("create an isolated process workspace");
        let cwd = dir
            .path()
            .canonicalize()
            .expect("resolve the fixture checkout");
        let plan = invalid_inner_git_enclosing_plan(&cwd, delegated);
        let start = json!({"type": "start", "plan": plan, "env": {}, "secrets": {}});
        let output = managed_loader_child(&cwd)
            .write_stdin(format!("{start}\n"))
            .output()
            .expect("run the SDK worker fixture");

        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!output.status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains(r#""type":"ready""#), "{stdout}\n{stderr}");
        assert!(
            !stdout.contains(r#""type":"started""#),
            "{stdout}\n{stderr}"
        );
        for message in [
            "validating the SDK pipeline plan",
            "`cmd.local`",
            "overlaps the read-only root",
            cwd.join(".git").to_str().expect("fixture path is UTF-8"),
        ] {
            assert!(stderr.contains(message), "missing {message:?} in {stderr}");
        }
        if delegated {
            assert!(
                stderr.contains("agent `leaf` delegates from rooted agent `parent`"),
                "{stderr}"
            );
        }
    }
    Ok(())
}
// End SDK loader tests for managed Git roots
