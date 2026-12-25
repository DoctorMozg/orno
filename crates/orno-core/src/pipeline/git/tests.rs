use super::*;

fn spec(repo: &str) -> GitSpec {
    GitSpec {
        repo: repo.into(),
        max_worktrees: 1,
        merge_into: vec![],
    }
}

#[test]
fn merge_globs_do_not_cross_a_slash() {
    let mut git = spec(".");
    git.merge_into = vec!["orno/*".to_string()];
    let matcher = git.merge_matcher().expect("globs compile");
    assert!(matcher.is_match("orno/integrate"));
    assert!(!matcher.is_match("orno/run_x/task"));
    assert!(!matcher.is_match("main"));
}

#[test]
fn repo_inside_a_work_tree_passes_from_a_subdirectory() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir(dir.path().join(".git")).expect("mkdir .git");
    std::fs::create_dir_all(dir.path().join("sub/deep")).expect("mkdir");
    spec("sub/deep").check_repo(dir.path()).expect("inside");
}

#[test]
fn a_gitfile_marks_a_linked_work_tree() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join(".git"), "gitdir: elsewhere").expect("write");
    spec(".").check_repo(dir.path()).expect("linked worktree");
}

#[test]
fn repo_outside_any_work_tree_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let err = spec(".").check_repo(dir.path()).expect_err("no repo");
    assert!(err.to_string().contains("git.repo `.`"), "{err}");
}

#[test]
fn missing_repo_path_is_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let err = spec("nope").check_repo(dir.path()).expect_err("missing");
    assert!(err.to_string().contains("git.repo `nope`"), "{err}");
}
