//! Merges as recorded calls: node kind, replay and safe diagnostics.

use super::*;

#[tokio::test]
async fn merges_are_a_node_kind_of_their_own_and_cost_no_command_call() {
    let fx = Fixture::new();
    let mut s = merge_script(
        r#"const a = await mk("a");
           await ctx.merge({ into, branches: [a], verify: "check" });"#,
    );
    s.spec.budget.max_cmd_calls = Some(0);

    let done = run(&fx, &s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let seen: Vec<_> = done
        .events
        .iter()
        .map(|e| {
            (
                e["event"]["type"].as_str().unwrap_or_default().to_string(),
                e["event"]["node_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect();
    assert_eq!(
        seen[4..seen.len() - 1],
        pairs(&[
            ("node_started", "merge#1"),
            ("merge_step", "merge#1"),
            ("node_finished", "merge#1"),
        ])
    );
}

/// What a replay of a recording must not need: the repository itself.
#[tokio::test]
async fn replay_serves_a_merge_without_git_or_a_repository() {
    let fx = Fixture::new();
    let body = r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "BAD", "B");
           return await ctx.merge({ into, branches: [a, b], verify: "check" });"#;
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &merge_script(body),
        FakeTransport::echo(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            ..TapeSetup::default()
        },
    )
    .await;
    let result = output(&recorded);
    assert_eq!(
        statuses(&result),
        pairs(&[("a", "merged"), ("b", "verify_failed")])
    );
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(result["head_sha"], published);
    assert_eq!(result["results"][0]["sha"], published);
    assert!(result["results"][1].get("sha").is_none());
    assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
    assert!(!files_in(&fx, "orno/integrate").contains(&"BAD".to_string()));
    let again = merge_script(body);
    let repo = fx.path();
    drop(fx);

    let replayed = run_script_with(
        &again,
        FakeTransport::echo(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert!(
        recorded
            .outcome
            .kept_worktrees
            .iter()
            .any(|p| p.ends_with("/b")),
        "the branch that failed verify keeps its worktree: {:?}",
        recorded.outcome.kept_worktrees
    );
    assert_eq!(
        without_kept_worktrees(&replayed.events),
        without_kept_worktrees(&recorded.events)
    );
    assert!(!repo.exists(), "replay created nothing");
}

#[tokio::test]
async fn git_merge_diagnostics_are_protected_in_both_the_step_event_and_result() {
    let fx = Fixture::new();
    let source = "merge-private@example.invalid";
    std::fs::write(fx.path().join("verify.txt"), source).expect("write fixture");
    fx.git(&["add", "verify.txt"]);
    fx.git(&["commit", "-qm", "add verify fixture"]);
    let mut plan = spec_json(&json!({"max_agent_calls": 1, "timeout_secs": 30}));
    plan["git"] = json!({ "repo": ".", "max_worktrees": 1, "merge_into": ["orno/*"] });
    plan["middleware"]["pii"] = tests::email_pii("redact");
    plan["commands"]["sh"] = json!({"argv": ["sh", "-c"]});
    plan["commands"]["verify"] = json!({
        "argv": ["sh", "-c", r#"
            test -e staged.txt &&
            test "$(git rev-parse --abbrev-ref HEAD)" = HEAD &&
            test -s verify.txt && cat verify.txt >&2 &&
            printf 'emitted\n' > "$(git rev-parse --git-common-dir)/verify-emitted"
            exit 1
        "#]
    });
    let s = script(
        &plan,
        r#"const a = await ctx.worktree.create({ name: "a" });
           const staged = await ctx.cmd.sh(["echo stage > staged.txt"], {workspace: a});
           if (!staged.ok) throw new Error(staged.stderr);
           return await ctx.merge({ into: "orno/integrate", branches: [a], verify: "verify" });"#,
    );

    let done = run(&fx, &s).await;

    let result = output(&done);
    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/verify-emitted"))
            .expect("verifier acknowledgement"),
        "emitted\n"
    );
    let merge_steps = steps(&done);
    let [step] = merge_steps.as_slice() else {
        panic!("one typed merge event: {merge_steps:?}");
    };
    assert_eq!(step["node_id"], "merge#1");
    assert_eq!(step["status"], "verify_failed");
    assert_eq!(
        step["stderr_tail"],
        "[output omitted: incomplete git diagnostic]"
    );
    assert_eq!(result["results"][0]["stderr_tail"], step["stderr_tail"]);
    assert!(
        !serde_json::to_string(&done.events)
            .expect("events JSON")
            .contains(source)
    );
}
