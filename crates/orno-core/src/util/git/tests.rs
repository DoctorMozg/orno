use std::os::unix::fs::PermissionsExt;

use super::test_repo;
use crate::test_support::rerun::{current_test, is_rerun, with_env};

/// Setting `PATH` or clearing the environment would make std fork the host for each call.
#[test]
fn a_git_command_leaves_path_to_the_child() {
    if !is_rerun() {
        with_env(&current_test!(), &[("PATH", "/usr/bin:/bin".as_ref())]);
        return;
    }
    let cmd = super::command();
    let cmd = cmd.as_std();

    assert_eq!(cmd.get_program(), "git");
    assert!(
        cmd.get_envs()
            .all(|(name, value)| name != "PATH" && value.is_none())
    );
    // Only the debug form shows that a command clears its environment.
    assert!(!format!("{cmd:?}").contains("env -i"), "{cmd:?}");
}

#[tokio::test]
async fn an_outer_git_dir_does_not_redirect_git() {
    if !is_rerun() {
        with_env(&current_test!(), &[("GIT_DIR", "/nonexistent".as_ref())]);
        return;
    }
    let repo = tempfile::tempdir().expect("tempdir");
    super::checked(repo.path(), &["init", "-q"])
        .await
        .expect("init");

    let git_dir = super::checked(repo.path(), &["rev-parse", "--git-dir"])
        .await
        .expect("find the repository");

    assert_eq!(git_dir, ".git");
}

#[tokio::test]
async fn hooks_from_the_work_tree_never_run() {
    let repo = test_repo::init();
    let marker = repo.path().join("hook-ran");
    let hooks = repo.path().join(".hooks");
    std::fs::create_dir(&hooks).expect("mkdir");
    let hook = hooks.join("pre-commit");
    std::fs::write(&hook, format!("#!/bin/sh\ntouch '{}'\n", marker.display()))
        .expect("write hook");
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    test_repo::git(repo.path(), &["config", "core.hooksPath", ".hooks"]);
    std::fs::write(repo.path().join("b.txt"), "two\n").expect("write");

    super::checked(repo.path(), &["add", "-A"])
        .await
        .expect("add");
    super::checked(repo.path(), &["commit", "-q", "-m", "second"])
        .await
        .expect("commit");

    test_repo::git(
        repo.path(),
        &["commit", "-q", "--allow-empty", "-m", "control"],
    );
    assert!(marker.exists(), "control: plain git runs the hook");
    std::fs::remove_file(&marker).expect("rm");
    super::checked(
        repo.path(),
        &["commit", "-q", "--allow-empty", "-m", "third"],
    )
    .await
    .expect("commit");
    assert!(!marker.exists(), "orno's git must not run work-tree hooks");
}
