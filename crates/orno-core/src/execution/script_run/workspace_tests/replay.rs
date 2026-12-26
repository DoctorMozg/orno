//! Replay and resume of calls bound to a worktree.

use super::*;

const BOUND: &str = "const w = await ctx.worktree.create({ name: \"a\" });\n\
     await ctx.agent.coder(\"hi\", { workspace: w });\n\
     const r = await ctx.cmd.git([\"status\", \"--short\"], { workspace: w });\n\
     return { stdout: r.stdout };";

#[tokio::test]
async fn replay_serves_bound_calls_without_the_repository() {
    let fx = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(output(&recorded)["stdout"], json!("?? note.txt\n"));
    let again = script(&spec(), BOUND);
    let repo = fx.path();
    drop(fx);

    let replayed = run_script_with(
        &again,
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert_eq!(
        without_kept_worktrees(&replayed.events),
        without_kept_worktrees(&recorded.events)
    );
    assert!(!repo.exists(), "replay recreated nothing");
    explicit_provider::assert_strict_replay_skips_provider(
        &again,
        &path,
        &repo,
        recorded.outcome.output.as_ref(),
    )
    .await;
}

/// A recording made in one checkout answers a run in another: the hash of a
/// bound call holds the worktree's name, not where it lives.
#[tokio::test]
async fn a_recording_matches_a_run_in_a_different_checkout() {
    let first = Fixture::new();
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(first.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;
    let second = Fixture::new();
    assert_ne!(first.path(), second.path());

    let resumed = run_script_with(
        &script(&spec(), BOUND),
        writer(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            repo: Some(second.path()),
            builtin_tools: true,
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(output(&resumed), output(&recorded));
    assert!(
        !second.path().join(".git/orno-worktrees").exists(),
        "every call came from the recording"
    );
}
