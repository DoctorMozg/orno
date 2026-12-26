//! The merge queue: order, conflicts, commits and staging cleanup.

use super::*;

#[tokio::test]
async fn disjoint_worktrees_merge_into_a_new_branch_and_the_checkout_is_untouched() {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "second base"]);
    let second_base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let before = checkout_state(&fx);
    assert_ne!(base, before[0]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); const b = await mk("b", {second_base});
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           return {{ a, res: await ctx.merge({{ into, branches: [a, b], verify: "seen" }}) }};"#,
        base = json!(base),
        second_base = json!(second_base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    let res = &out["res"];
    assert_eq!(statuses(res), pairs(&[("a", "merged"), ("b", "merged")]));
    let tip = fx.git(&["rev-parse", "orno/integrate"]);
    let first_tip = fx.git(&["rev-parse", "orno/integrate^1"]);
    assert_eq!(res["results"][0]["sha"], first_tip);
    assert_eq!(res["head_sha"], json!(tip));
    assert_eq!(res["results"][1]["sha"], json!(tip));
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fb.txt".to_string()));
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1^1"]),
        base,
        "a new target starts at the first worktree's base"
    );
    assert_eq!(checkout_state(&fx), before);
    assert!(!files_in(&fx, "HEAD").contains(&"fa.txt".to_string()));
    let events = steps(&done);
    let [first, second] = events.as_slice() else {
        panic!("expected two ordered merge steps: {events:?}");
    };
    assert_eq!(first["branch"], "a");
    assert_eq!(first["status"], "merged");
    assert_eq!(first["sha"], first_tip);
    assert_eq!(second["branch"], "b");
    assert_eq!(second["status"], "merged");
    assert_eq!(second["sha"], tip);
    assert_eq!(fx.git(&["show", &format!("{first_tip}:fa.txt")]), "A");
    assert!(!files_in(&fx, &first_tip).contains(&"fb.txt".to_string()));
    let seen = std::fs::read_to_string(fx.path().join(".git/seen")).expect("both verifiers ran");
    assert_eq!(
        seen,
        format!("absent\n{first_tip}\n"),
        "the second verifier must see the first published tip"
    );
}

#[tokio::test]
async fn a_good_run_removes_staging_but_keeps_the_target_branch() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert!(done.outcome.kept_worktrees.is_empty());
    assert!(!fx.run_dir().exists());
    assert_eq!(
        fx.git(&["branch", "--list", "orno/integrate"]).trim(),
        "orno/integrate"
    );
    assert_eq!(fx.git(&["branch", "--list", "orno/run_test/*"]), "");
    assert_eq!(
        fx.git(&["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_conflict_aborts_that_branch_and_the_queue_goes_on() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b"); const c = await mk("c");
           await put(a, "a.txt", "from-a"); await put(b, "a.txt", "from-b"); await put(c, "fc.txt", "C");
           await ctx.merge({ into, branches: [a, b, c] });
           throw new Error("keep the run's directories");"#,
    );

    let done = run(&fx, &s).await;

    let seen: Vec<_> = steps(&done)
        .iter()
        .map(|e| {
            (
                e["branch"].as_str().expect("branch").to_string(),
                e["status"].as_str().expect("status").to_string(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        pairs(&[("a", "merged"), ("b", "conflict"), ("c", "merged")])
    );
    let conflict = &steps(&done)[1];
    assert!(
        conflict["stderr_tail"]
            .as_str()
            .expect("tail")
            .contains("CONFLICT"),
        "{conflict}"
    );
    assert!(conflict.get("sha").is_none());

    let staging = staging_dirs(&fx);
    assert_eq!(staging.len(), 1, "one staging worktree per target");
    assert!(
        done.outcome
            .kept_worktrees
            .contains(&staging[0].to_string_lossy().into_owned())
    );
    assert_eq!(test_repo::git(&staging[0], &["status", "--porcelain"]), "");
    let merge_head = test_repo::git(&staging[0], &["rev-parse", "--git-path", "MERGE_HEAD"]);
    assert!(!staging[0].join(&merge_head).exists() && !Path::new(&merge_head).exists());
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fc.txt".to_string()));
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "from-a");
}

#[tokio::test]
async fn uncommitted_changes_are_committed_as_orno_name_before_merging() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a], message: "land a" });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    let log = fx.git(&["log", "orno/integrate", "--format=%s"]);
    let subjects: Vec<_> = log.lines().collect();
    assert!(
        subjects.contains(&"land a") && subjects.contains(&"orno: a"),
        "{subjects:?}"
    );
}

#[tokio::test]
async fn a_worktree_with_nothing_new_merges_as_already_up_to_date() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a");
           return await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    let res = output(&done);
    assert_eq!(statuses(&res), pairs(&[("a", "merged")]));
    assert_eq!(res["results"][0]["sha"], res["head_sha"]);
}

#[rstest]
#[case::unknown_verify(
    r#"ctx.merge({ into, branches: [a], verify: "nope" })"#,
    "declares no command named `nope`"
)]
#[case::no_branches(r"ctx.merge({ into, branches: [] })", "non-empty array")]
#[case::forged_path(
    r#"ctx.merge({ into, branches: [{ ...a, path: "/tmp/elsewhere" }] })"#,
    "is not at `/tmp/elsewhere`"
)]
#[case::forged_name(
    r#"ctx.merge({ into, branches: [{ ...a, name: "ghost" }] })"#,
    "is not at"
)]
#[case::not_a_worktree(
    r#"ctx.merge({ into, branches: ["a"] })"#,
    "objects ctx.worktree.create returned"
)]
#[case::same_worktree_twice(r"ctx.merge({ into, branches: [a, a] })", "queued twice")]
#[tokio::test]
async fn a_malformed_queue_is_rejected_before_anything_is_merged(
    #[case] call: &str,
    #[case] needle: &str,
) {
    let fx = Fixture::new();
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try {{ await {call}; return "merged"; }} catch (e) {{ return e.message; }}"#
    ));

    let done = run(&fx, &s).await;

    let message = output(&done);
    assert!(
        message.as_str().expect("text").contains(needle),
        "{message}"
    );
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

#[tokio::test]
async fn concurrent_merges_into_one_branch_run_one_after_the_other() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const [a, b, c, d] = await Promise.all(["a", "b", "c", "d"].map((n) => mk(n)));
           await Promise.all([a, b, c, d].map((w) => put(w, `f${w.name}.txt`, w.name)));
           const [x, y] = await Promise.all([
             ctx.merge({ into, branches: [a, b] }),
             ctx.merge({ into, branches: [c, d] }),
           ]);
           return [x, y];"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    for res in out.as_array().expect("two results") {
        assert!(
            res["results"]
                .as_array()
                .expect("results")
                .iter()
                .all(|r| r["status"] == "merged")
        );
    }
    let nodes: Vec<String> = steps(&done)
        .iter()
        .map(|e| e["node_id"].as_str().expect("node").to_string())
        .collect();
    assert_eq!(nodes.len(), 4);
    assert_eq!(
        nodes[0], nodes[1],
        "one call finishes its queue first: {nodes:?}"
    );
    assert_eq!(nodes[2], nodes[3], "{nodes:?}");
    assert_ne!(nodes[0], nodes[2]);
    let files = files_in(&fx, "orno/integrate");
    for name in ["fa.txt", "fb.txt", "fc.txt", "fd.txt"] {
        assert!(files.contains(&name.to_string()), "{files:?}");
    }
}

#[tokio::test]
async fn two_calls_into_one_target_share_the_staging_worktree() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           await ctx.merge({ into, branches: [a] });
           await ctx.merge({ into, branches: [b] });
           throw new Error("keep the run's directories");"#,
    );

    run(&fx, &s).await;

    assert_eq!(staging_dirs(&fx).len(), 1);
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fb.txt".to_string()));
}

#[tokio::test]
async fn a_failed_run_leaves_the_target_free_to_check_out() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.merge({ into, branches: [a] });
           throw new Error("later step failed");"#,
    );

    let done = run(&fx, &s).await;

    assert!(!done.outcome.ok);
    assert!(
        !staging_dirs(&fx).is_empty(),
        "a failed run keeps its staging"
    );
    fx.git(&["checkout", "-q", "orno/integrate"]);
    assert!(files_in(&fx, "HEAD").contains(&"fa.txt".to_string()));
}
