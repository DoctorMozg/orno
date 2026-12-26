//! The target branch: when it is created, advanced or refused.

use super::*;

#[rstest]
#[case::first_branch(r#"{ ...a, base_sha: "no-such-rev" }, b"#, "first", "no-such-rev")]
#[case::second_branch(r#"a, { ...b, base_sha: "no-such-rev" }"#, "second", "no-such-rev")]
#[case::tree_object(r#"{ ...a, base_sha: "HEAD^{tree}" }, b"#, "first", "HEAD^{tree}")]
#[tokio::test]
async fn a_base_that_names_no_commit_is_refused_and_the_target_is_not_created(
    #[case] branches: &str,
    #[case] culprit: &str,
    #[case] base: &str,
) {
    let fx = Fixture::new();
    let s = merge_script(&format!(
        r#"const a = await mk("first"); const b = await mk("second");
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           try {{ await ctx.merge({{ into, branches: [{branches}] }}); }}
           catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
           return {{ kind: "unexpected-success" }};"#
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    let message = out["message"].as_str().expect("message");
    // Names that occur nowhere else in the message, so a match pins the culprit.
    assert!(
        message.contains(base) && message.contains(culprit),
        "{message}"
    );
    assert!(steps(&done).is_empty(), "{:?}", steps(&done));
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    assert!(staging_dirs(&fx).is_empty(), "{:?}", staging_dirs(&fx));
}

#[tokio::test]
async fn an_existing_target_is_advanced_from_its_own_tip() {
    let fx = Fixture::new();
    fx.git(&["branch", "orno/integrate"]);
    std::fs::write(fx.path().join("later.txt"), "x\n").expect("write");
    fx.git(&["add", "later.txt"]);
    fx.git(&["commit", "-q", "-m", "later"]);
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"later.txt".to_string()));
    assert_eq!(fx.git(&["branch", "--show-current"]), "main");
}

#[rstest]
#[case::outside_every_glob("main", "matches no `git.merge_into` glob")]
#[case::star_stops_at_slash("orno/run_test/a", "matches no `git.merge_into` glob")]
#[case::option_like("-x", "must not start with `-`")]
#[case::empty("", "it is empty")]
#[tokio::test]
async fn a_target_outside_merge_into_is_rejected_and_nothing_moves(
    #[case] target: &str,
    #[case] needle: &str,
) {
    let fx = Fixture::new();
    let before = checkout_state(&fx);
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try {{ await ctx.merge({{ into: {target:?}, branches: [a] }}); return "merged"; }}
           catch (e) {{ return e.message; }}"#
    ));

    let done = run(&fx, &s).await;

    let message = output(&done);
    assert!(
        message.as_str().expect("text").contains(needle),
        "{message}"
    );
    assert_eq!(checkout_state(&fx), before);
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

#[tokio::test]
async fn a_target_checked_out_in_the_main_checkout_is_refused_untouched() {
    let fx = Fixture::new();
    fx.git(&["checkout", "-q", "-b", "orno/integrate"]);
    let before = checkout_state(&fx);
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try { await ctx.merge({ into, branches: [a] }); return "merged"; }
           catch (e) { return e.message; }"#,
    );

    let done = run(&fx, &s).await;

    let message = output(&done);
    let message = message.as_str().expect("text");
    assert!(
        message.contains("is checked out at") && message.contains("never moves"),
        "{message}"
    );
    assert!(
        message.contains(&fx.path().to_string_lossy().to_string()),
        "{message}"
    );
    assert_eq!(checkout_state(&fx), before);
    assert!(!files_in(&fx, "orno/integrate").contains(&"fa.txt".to_string()));
}

#[rstest]
#[case::absent(false)]
#[case::existing(true)]
#[tokio::test]
async fn the_target_moves_only_after_verify_passes(#[case] existing: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "existing target tip"]);
    let target_tip = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &target_tip]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); await put(a, "fa.txt", "A");
           return {{ a, res: await ctx.merge({{ into, branches: [a], verify: "seen" }}) }};"#,
        base = json!(base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out["res"]), pairs(&[("a", "merged")]));
    let seen = std::fs::read_to_string(fx.path().join(".git/seen")).expect("verify ran");
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(seen.trim(), if existing { &target_tip } else { "absent" });
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1"]),
        if existing { target_tip } else { base }
    );
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate"]),
        out["res"]["head_sha"].as_str().expect("head")
    );
}

#[rstest]
#[case::missing(false)]
#[case::existing(true)]
#[tokio::test]
async fn a_failed_first_verify_preserves_the_target_ref(#[case] exists: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "existing target tip"]);
    let target_tip = fx.git(&["rev-parse", "HEAD"]);
    if exists {
        fx.git(&["branch", "orno/integrate", &target_tip]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); await put(a, "BAD", "blocked");
           return await ctx.merge({{ into, branches: [a], verify: "check" }});"#,
        base = json!(base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out), pairs(&[("a", "verify_failed")]));
    assert_eq!(
        out["head_sha"].as_str(),
        Some(if exists {
            target_tip.as_str()
        } else {
            base.as_str()
        })
    );
    assert!(out["results"][0].get("sha").is_none());
    if exists {
        assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), target_tip);
    } else {
        assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    }
    let workspace = fx.run_dir().join("a");
    assert_eq!(
        done.outcome.kept_worktrees,
        [workspace.to_string_lossy().into_owned()]
    );
    assert_eq!(test_repo::git(&workspace, &["show", "HEAD:BAD"]), "blocked");
}

#[tokio::test]
async fn first_success_creates_the_missing_target_after_an_earlier_failed_verification() {
    let fx = Fixture::new();
    let first_base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&[
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "second worktree base",
    ]);
    let check = json!({
        "argv": ["sh", "-c", r#"
            if git show-ref --verify --quiet refs/heads/orno/integrate; then
                state=present
            else
                state=absent
            fi
            if test -e BAD; then branch=first; else branch=second; fi
            printf '%s %s\n' "$branch" "$state" >> "$(git rev-parse --git-common-dir)/verify-refs"
            test "$branch" = second
        "#]
    });
    let s = merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base}); const b = await mk("b");
               await put(a, "BAD", "blocked"); await put(b, "landed.txt", "second");
               return await ctx.merge({{ into, branches: [a, b], verify: "check" }});"#,
            base = json!(first_base),
        ),
        Some(check),
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(
        statuses(&out),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let events = steps(&done);
    let [first, second] = events.as_slice() else {
        panic!("expected two ordered verify steps: {events:?}");
    };
    assert_eq!(first["branch"], "a");
    assert_eq!(first["status"], "verify_failed");
    assert!(first["sha"].is_null());
    assert!(out["results"][0].get("sha").is_none());
    assert_eq!(second["branch"], "b");
    assert_eq!(second["status"], "merged");

    let published = fx.git(&["rev-parse", "orno/integrate"]);
    assert_eq!(second["sha"], published);
    assert_eq!(out["results"][1]["sha"], published);
    assert_eq!(out["head_sha"], published);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), first_base);
    assert_eq!(fx.git(&["show", "orno/integrate:landed.txt"]), "second");
    assert!(!files_in(&fx, "orno/integrate").contains(&"BAD".to_string()));
    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/verify-refs")).expect("both verifiers ran"),
        "first absent\nsecond absent\n"
    );
}

#[tokio::test]
async fn a_verified_advance_refuses_a_target_checked_out_while_verify_ran() {
    let fx = Fixture::new();
    let original = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &original]);
    let check = json!({
        "argv": ["sh", "-c", "git worktree add -q ../../during-verify orno/integrate"]
    });
    let s = merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "topic.txt", "topic");
           try { await ctx.merge({ into, branches: [a], verify: "check" }); }
           catch (e) { return { kind: e.kind, message: e.message }; }
           return { kind: "unexpected-success" };"#,
        Some(check),
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert!(
        out["message"]
            .as_str()
            .expect("message")
            .contains("checked out")
    );
    assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), original);
    let checkout = fx.run_dir().join("../during-verify");
    assert_eq!(
        test_repo::git(&checkout, &["branch", "--show-current"]),
        "orno/integrate"
    );
    assert!(!checkout.join("topic.txt").exists());
}

#[tokio::test]
async fn staging_directory_uses_a_full_128_bit_target_suffix() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "topic.txt", "topic");
           await ctx.merge({ into, branches: [a] });
           throw new Error("retain staging for inspection");"#,
    );

    let done = run(&fx, &s).await;

    assert!(
        matches!(
            &done.outcome.error,
            Some(RunFailure::Exception { message, .. })
                if message.contains("retain staging for inspection")
        ),
        "{:?}",
        done.outcome
    );
    let published = fx.git(&["rev-parse", "orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "topic");
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one successful merge step: {events:?}");
    };
    assert_eq!(step["status"], "merged");
    assert_eq!(step["sha"], published);
    let staging = staging_dirs(&fx);
    let [path] = staging.as_slice() else {
        panic!("exactly one staging directory: {staging:?}");
    };
    let name = path
        .file_name()
        .expect("staging name")
        .to_str()
        .expect("UTF-8");
    let suffix = name.strip_prefix(".merge-").expect("staging prefix");
    assert_eq!(suffix.len(), 32, "{name}");
    assert!(
        suffix.bytes().all(|digit| digit.is_ascii_hexdigit()),
        "{name}"
    );
}

#[cfg(unix)]
const TARGET_BRANCH_QUERY: [&str; 4] =
    ["branch", "--list", "--format=%(refname)", "orno/integrate"];

#[cfg(unix)]
#[tokio::test]
async fn a_merge_without_verify_keeps_the_target_absent_until_the_staged_merge() {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        run_git_probe(
            "execution::script_run::merge_tests::targets::a_merge_without_verify_keeps_the_target_absent_until_the_staged_merge",
            r#"
if [ "$(git_command "$@")" = merge ] && ! has_arg --abort "$@" &&
   [ ! -e "$probe/paused" ]; then
    pause_git
fi
exec git "$@"
"#,
        )
        .await;
        return;
    };
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    assert_ne!(fx.git(&["rev-parse", "HEAD"]), base);
    assert!(fx.git(&TARGET_BRANCH_QUERY).is_empty());
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base});
           const written = await put(a, "topic.txt", "topic");
           if (!written.ok) throw new Error(written.stderr);
           return {{ a, res: await ctx.merge({{ into, branches: [a] }}) }};"#,
        base = json!(base),
    ));

    let (done, target_before_merge, staged_head) =
        run_with_staged_merge_checkpoint(&fx, &s, Path::new(&probe)).await;

    let out = output(&done);
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(statuses(&out["res"]), pairs(&[("a", "merged")]));
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "topic");
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one successful merge step: {events:?}");
    };
    assert_eq!(step["branch"], "a");
    assert_eq!(step["status"], "merged");
    assert_eq!(step["sha"], published);
    assert_eq!(out["res"]["results"][0]["sha"], published);
    assert_eq!(out["res"]["head_sha"], published);
    assert_eq!(staged_head, base, "staging starts at the recorded base");
    assert!(
        target_before_merge.is_empty(),
        "the target must stay absent until Git merges, found {target_before_merge}"
    );
}

#[cfg(unix)]
async fn run_with_staged_merge_checkpoint(
    fx: &Fixture,
    s: &Script,
    probe: &Path,
) -> (Finished, String, String) {
    let mut merging = std::pin::pin!(run(fx, s));
    let paused = probe.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&paused) => {},
        finished = &mut merging => panic!("merge finished before the staged Git merge: {:?}", finished.outcome),
    }
    let staging = staging_dirs(fx);
    let [staged] = staging.as_slice() else {
        panic!("expected one staging worktree at the Git merge: {staging:?}");
    };
    let repo = fx.path();
    let (target_before_merge, staged_head) = tokio::time::timeout(Duration::from_secs(5), async {
        let target = crate::util::git::checked(&repo, &TARGET_BRANCH_QUERY)
            .await
            .expect("read target during the staged Git merge");
        let head = crate::util::git::checked(staged, &["rev-parse", "--verify", "HEAD"])
            .await
            .expect("read staging HEAD before Git merges");
        (target, head)
    })
    .await
    .expect("observe Git refs before releasing the checkpoint");
    std::fs::write(probe.join("resume"), []).expect("allow Git to merge");

    let done = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("Git merge finishes after release");
    (done, target_before_merge, staged_head)
}
