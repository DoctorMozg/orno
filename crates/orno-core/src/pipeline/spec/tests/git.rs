//! The `git` block.

use super::*;

fn with_git(git: Value) -> Value {
    let mut value = minimal();
    value["git"] = git;
    value
}

#[test]
fn git_block_is_accepted_and_kept() {
    let spec = parse(with_git(
        json!({"repo": ".", "max_worktrees": 4, "merge_into": ["orno/*"]}),
    ))
    .expect("valid");
    let git = spec.git.expect("git block");
    assert_eq!(git.max_worktrees, 4);
    assert_eq!(git.merge_into, ["orno/*"]);
}

#[test]
fn git_block_defaults_to_no_merge_targets() {
    let spec = parse(with_git(json!({"repo": "r", "max_worktrees": 1}))).expect("valid");
    assert!(spec.git.expect("git block").merge_into.is_empty());
}

#[test]
fn spec_without_git_is_valid_and_prints_no_git_key() {
    let spec = parse(minimal()).expect("valid");
    assert!(spec.git.is_none());
    assert!(
        spec.to_plan_value()
            .expect("serializes")
            .get("git")
            .is_none()
    );
}

#[rstest::rstest]
#[case::missing_max(json!({"repo": "."}), "git")]
#[case::missing_repo(json!({"max_worktrees": 1}), "git")]
#[case::unknown_field(json!({"repo": ".", "max_worktrees": 1, "branch": "x"}), "branch")]
#[case::zero_max(json!({"repo": ".", "max_worktrees": 0}), "git.max_worktrees")]
#[case::empty_repo(json!({"repo": "", "max_worktrees": 1}), "git.repo")]
#[case::absolute_repo(json!({"repo": "/srv/x", "max_worktrees": 1}), "/srv/x")]
#[case::bad_glob(
    json!({"repo": ".", "max_worktrees": 1, "merge_into": ["ok/*", "bad/[x"]}),
    "bad/[x"
)]
fn bad_git_block_is_rejected(#[case] git: Value, #[case] needle: &str) {
    let err = parse(with_git(git)).expect_err("bad git block");
    assert!(err.contains("git") && err.contains(needle), "{err}");
}

#[rstest::rstest]
#[case::worktree("worktree")]
#[case::merge("merge")]
fn a_command_named_like_a_git_call_clashes_only_under_git(#[case] name: &str) {
    let mut value = with_git(json!({"repo": ".", "max_worktrees": 1}));
    value["commands"] = json!({ name: {"argv": ["t"]} });
    let err = parse(value.clone()).expect_err("reserved name");
    assert!(
        err.contains(&format!("`{name}` names `ctx.{name}`")),
        "{err}"
    );

    value.as_object_mut().expect("object").remove("git");
    parse(value).expect("without git the name is free");
}
