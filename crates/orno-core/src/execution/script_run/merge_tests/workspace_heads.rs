//! Worktrees whose identity or Git state is not what orno left.

use super::*;

/// The state of a fresh CI machine, where git has nobody to commit as.
#[rstest::rstest]
#[case::nobody_at_all(&[])]
#[case::only_a_committer(&[("committer.name", "Someone")])]
#[tokio::test]
async fn a_missing_git_identity_rejects_the_merge_before_anything_is_committed(
    #[case] known: &[(&str, &str)],
) {
    let fx = Fixture::new();
    // Empty local names also hide the ones in the developer's own git config.
    for key in ["user.name", "author.name", "committer.name"] {
        fx.git(&["config", key, ""]);
    }
    for (key, value) in known {
        fx.git(&["config", key, value]);
    }
    for (role, identified) in [
        ("GIT_COMMITTER_IDENT", !known.is_empty()),
        ("GIT_AUTHOR_IDENT", false),
    ] {
        let found = crate::util::git::attempt(&fx.path(), &["var", role]).await;
        assert_eq!(found.expect("git runs").success, identified, "{role}");
    }
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           let message = "merged";
           try { await ctx.merge({ into, branches: [a] }); } catch (e) { message = e.message; }
           const git = async (...args) => {
             const done = await ctx.cmd.git(args, { workspace: a });
             if (!done.ok) throw new Error(done.stderr);
             return done.stdout.trim();
           };
           return {
             message,
             base: a.base_sha,
             head: await git("rev-parse", "HEAD"),
             pending: await git("status", "--porcelain", "--untracked-files=all"),
             worktrees: await git("worktree", "list", "--porcelain"),
           };"#,
    );

    let done = run(&fx, &s).await;

    let result = output(&done);
    let message = result["message"].as_str().expect("text");
    assert!(
        message.contains("git has no identity to commit with"),
        "{message}"
    );
    assert_eq!(result["pending"], "?? fa.txt");
    assert_eq!(result["head"], result["base"]);
    // The end of the run removes staging, so only the script can see whether it was made.
    let worktrees = result["worktrees"].as_str().expect("text");
    assert!(!worktrees.contains(".merge-"), "{worktrees}");
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

#[cfg(unix)]
#[tokio::test]
async fn a_git_file_an_agent_replaced_never_makes_orno_run_its_config() {
    let fx = Fixture::new();
    let marker = fx.path().join("fsmonitor-ran");
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.cmd.sh([`git init -q evil && git -C evil -c user.name=x -c user.email=x@y.invalid commit -q --allow-empty -m e && git -C evil config core.fsmonitor "touch {}; false" && echo "gitdir: evil/.git" > .git`], {{ workspace: a }});
           return await ctx.merge({{ into, branches: [a] }});"#,
        marker.display()
    ));

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    assert!(files_in(&fx, "orno/integrate").contains(&"fa.txt".to_string()));
    assert!(
        !marker.exists(),
        "orno ran git with the worktree's own config"
    );
}

#[rstest]
#[case::detached("checkout --detach")]
#[case::local_branch("checkout -b local/rewound")]
#[tokio::test]
async fn a_second_workspace_with_an_invalid_actual_head_refuses_the_queue(#[case] checkout: &str) {
    invalid_workspace_head_refuses_the_queue(checkout, "[a, b]").await;
}

#[tokio::test]
async fn a_first_workspace_with_an_invalid_actual_head_refuses_the_queue() {
    invalid_workspace_head_refuses_the_queue("checkout --detach", "[b, a]").await;
}

async fn invalid_workspace_head_refuses_the_queue(checkout: &str, queue: &str) {
    let fx = Fixture::new();
    let ancestor = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "recorded base"]);
    let base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", "HEAD^"); const b = await mk("b");
           const rewound = await ctx.cmd.sh(["git {checkout} HEAD^"], {{ workspace: b }});
           const first = await put(a, "pending.txt", "first");
           const second = await put(b, "pending.txt", "second");
           if (!rewound.ok || !first.ok || !second.ok) throw new Error("workspace setup failed");
           try {{ await ctx.merge({{ into, branches: {queue} }}); }}
           catch (e) {{ return {{ kind: e.kind, message: e.message, aBase: a.base_sha, bBase: b.base_sha }}; }}
           return {{ kind: "unexpected-success" }};"#
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert_eq!(out["aBase"], ancestor);
    assert_eq!(out["bBase"], base);
    let error = out["message"].as_str().expect("typed base diagnostic");
    assert!(error.contains(&base) && error.contains("`b`"), "{error}");
    assert!(steps(&done).is_empty());
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    assert_eq!(fx.git(&["rev-parse", "refs/heads/orno/run_test/b"]), base);
    for (name, pending) in [("a", "first\n"), ("b", "second\n")] {
        let workspace = fx.run_dir().join(name);
        assert_eq!(test_repo::git(&workspace, &["rev-parse", "HEAD"]), ancestor);
        assert_eq!(
            test_repo::git(&workspace, &["status", "--porcelain"]),
            "?? pending.txt"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("pending.txt")).expect("pending file"),
            pending
        );
    }
}

#[rstest]
#[case::detached("checkout --detach")]
#[case::local_branch("checkout -b local/topic")]
#[tokio::test]
async fn merge_lands_a_switched_workspace_head_and_its_pending_files(#[case] checkout: &str) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a");
           const changed = await ctx.cmd.sh(
             ["git {checkout} && echo landed > topic.txt && git add topic.txt && git commit -qm topic"],
             {{ workspace: a }});
           if (!changed.ok) throw new Error(changed.stderr);
           const head = await ctx.cmd.git(["rev-parse", "HEAD"], {{ workspace: a }});
           const pending = await put(a, "pending.txt", "pending");
           if (!head.ok || !pending.ok) throw new Error("workspace setup failed");
           return {{ head: head.stdout.trim(), merged: await ctx.merge({{ into, branches: [a], verify: "check" }}) }};"#,
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out["merged"]), pairs(&[("a", "merged")]));
    let head = out["head"].as_str().expect("workspace head");
    assert_ne!(head, base);
    fx.git(&["merge-base", "--is-ancestor", head, "orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "landed");
    assert_eq!(fx.git(&["show", "orno/integrate:pending.txt"]), "pending");
    assert_eq!(
        out["merged"]["head_sha"],
        fx.git(&["rev-parse", "orno/integrate"])
    );
}
