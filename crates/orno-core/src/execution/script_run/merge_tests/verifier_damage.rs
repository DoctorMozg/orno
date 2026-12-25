//! A verify command that moves branches or commits.

use super::*;

#[rstest]
#[case::absent(false)]
#[case::existing(true)]
#[tokio::test]
async fn u5b_successful_verifier_cannot_replace_the_staged_commit(#[case] existing: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "target base"]);
    let target = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &target]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "replacement tip"]);
    let replacement = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base});
               const committed = await ctx.cmd.sh(
                 ["echo intended > intended.txt && git add intended.txt && git commit -qm intended"],
                 {{ workspace: a }});
               if (!committed.ok) throw new Error(committed.stderr);
               return await ctx.merge({{ into, branches: [a], verify: "check" }});"#,
            base = json!(base),
        ),
        Some(json!({ "argv": ["sh", "-ec", r#"
            test "$(cat intended.txt)" = intended
            git switch --detach refs/heads/main
            test -z "$(git branch --show-current)"
            test ! -e intended.txt
            git rev-parse HEAD > "$(git rev-parse --git-common-dir)/detached-verified"
        "#] })),
    );

    let done = run(&fx, &s).await;

    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/detached-verified"))
            .expect("the successful verifier replaced detached HEAD")
            .trim(),
        replacement
    );
    let out = output(&done);
    let actual_target = fx.git(&[
        "branch",
        "--list",
        "--format=%(objectname)",
        "orno/integrate",
    ]);
    assert_eq!(actual_target, if existing { target.as_str() } else { "" });
    assert_eq!(statuses(&out), pairs(&[("a", "verify_failed")]));
    assert_eq!(out["head_sha"], if existing { target } else { base });
    assert!(out["results"][0].get("sha").is_none());
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one merge step: {events:?}");
    };
    assert_eq!(step["branch"], "a");
    assert_eq!(step["status"], "verify_failed");
    assert!(step["sha"].is_null());
}

const VERIFIER_BRANCH: &str = "refs/heads/verifier-topic";

#[tokio::test]
async fn u5b_failed_verifier_leaves_its_branch_intact_and_the_queue_continues() {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    let s = merge_script_with_check(
        r#"const a = await mk("a"); const b = await mk("b");
           const first = await ctx.cmd.sh(
             ["echo blocked > blocked.txt && git add blocked.txt && git commit -qm blocked"],
             { workspace: a });
           const second = await ctx.cmd.sh(
             ["echo later > later.txt && git add later.txt && git commit -qm later"],
             { workspace: b });
           if (!first.ok || !second.ok) throw new Error("source commits failed");
           return await ctx.merge({ into, branches: [a, b], verify: "check" });"#,
        Some(json!({ "argv": ["sh", "-ec", r#"
            if test -e blocked.txt; then
                git switch -c verifier-topic
                test "$(git symbolic-ref HEAD)" = refs/heads/verifier-topic
                git rev-parse HEAD > "$(git rev-parse --git-common-dir)/attached-verified"
                exit 7
            fi
            test "$(cat later.txt)" = later
        "#] })),
    );

    let done = run(&fx, &s).await;

    let rejected = std::fs::read_to_string(fx.path().join(".git/attached-verified"))
        .expect("the failing verifier attached HEAD");
    let rejected = rejected.trim();
    assert_eq!(
        fx.git(&["show", &format!("{rejected}:blocked.txt")]),
        "blocked"
    );
    assert_eq!(
        fx.git(&["rev-parse", VERIFIER_BRANCH]),
        rejected,
        "rewinding staging moved the verifier's branch"
    );

    let out = output(&done);
    assert_eq!(
        statuses(&out),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let published = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(out["head_sha"], published);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), base);
    assert_eq!(fx.git(&["show", "orno/integrate:later.txt"]), "later");
    assert!(!files_in(&fx, "orno/integrate").contains(&"blocked.txt".to_string()));
}

#[tokio::test]
async fn u5b_reusing_attached_retained_staging_leaves_its_branch_intact() {
    let fx = Fixture::new();
    let first = merge_script(
        r#"const a = await mk("a");
           const committed = await ctx.cmd.sh(
             ["echo first > first.txt && git add first.txt && git commit -qm first"], { workspace: a });
           if (!committed.ok) throw new Error(committed.stderr);
           await ctx.merge({ into, branches: [a] });
           throw new Error("retain staging for the next invocation");"#,
    );

    let retained = run(&fx, &first).await;

    assert!(
        matches!(&retained.outcome.error, Some(RunFailure::Exception { message, .. })
        if message.contains("retain staging for the next invocation"))
    );
    assert_eq!(steps(&retained)[0]["status"], "merged");
    let first_tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    let paths = staging_dirs(&fx);
    let [staging] = paths.as_slice() else {
        panic!("expected one retained staging worktree: {paths:?}");
    };
    let git = |args: &[&str]| test_repo::git(staging, args);
    assert_eq!(git(&["rev-parse", "HEAD"]), first_tip);
    git(&["switch", "-c", "verifier-topic"]);
    std::fs::write(staging.join("verifier.txt"), "keep this branch\n").expect("verifier change");
    git(&["add", "verifier.txt"]);
    git(&["commit", "-qm", "verifier's own commit"]);
    let attached = git(&["rev-parse", "HEAD"]);
    assert_ne!(attached, first_tip);

    let second = merge_script(
        r#"const b = await mk("b");
           const committed = await ctx.cmd.sh(
             ["echo later > later.txt && git add later.txt && git commit -qm later"], { workspace: b });
           if (!committed.ok) throw new Error(committed.stderr);
           return await ctx.merge({ into, branches: [b] });"#,
    );
    let done = run(&fx, &second).await;

    assert_eq!(fx.git(&["rev-parse", VERIFIER_BRANCH]), attached);
    let out = output(&done);
    assert_eq!(statuses(&out), pairs(&[("b", "merged")]));
    assert_eq!(out["head_sha"], fx.git(&["rev-parse", EXISTING_TARGET]));
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), first_tip);
    assert_eq!(fx.git(&["show", "orno/integrate:later.txt"]), "later");
    assert!(!files_in(&fx, "orno/integrate").contains(&"verifier.txt".to_string()));
}
