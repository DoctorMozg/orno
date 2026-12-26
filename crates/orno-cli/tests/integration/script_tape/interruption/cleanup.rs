//! MCP and worktree cleanup before the terminal event.

use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one fixture verifies live cleanup and strict and legacy replay"
)]
async fn managed_drain_precedes_terminal_and_commits_the_worktree_outcome() {
    for interrupted in [true, false] {
        let fixture = mcp_drain_fixture(None);
        let tape = fixture.file("drain.ndjson");
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args(["run", &fixture.script(), "--record", &tape]),
        );
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        fixture_file(&fixture.file("draining")).await;
        assert!(!event_types(&run.events).contains(&"run_finished"));
        let worktree = run
            .events
            .iter()
            .find(|line| line["event"]["type"] == "worktree_created")
            .unwrap();
        let worktree = PathBuf::from(worktree["event"]["path"].as_str().unwrap());
        assert!(worktree.is_dir());
        if interrupted {
            run.signal(Signal::TERM);
            run.diagnostic("SIGTERM received").await;
        }
        fs::write(fixture.file("release"), "").unwrap();
        let live = run.exit(if interrupted { 143 } else { 0 }).await;
        assert!(event_types(&live).ends_with(&[
            "mcp_server_shutting_down",
            "mcp_server_exited",
            "run_finished"
        ]));
        let entries = lines(&tape);
        let end = terminal(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(worktree.exists(), interrupted);

        let offline = replay(&tape, i32::from(interrupted)).await;
        let replayed = terminal(&offline);
        assert!(event_types(&offline).ends_with(&[
            "mcp_server_shutting_down",
            "mcp_server_exited",
            "run_finished"
        ]));
        assert_eq!(replayed["usage"], end["usage"]);
        assert!(replayed.get("kept_worktrees").is_none());
        if interrupted {
            assert_eq!(
                assert_interrupted(&live)["failed_nodes"],
                json!(["failure#1", "<interrupted>"])
            );
            assert_eq!(
                assert_interrupted(&offline)["failed_nodes"],
                end["failed_nodes"]
            );
            assert_eq!(end["kept_worktrees"], json!([worktree]));
            assert_eq!(
                marker(&entries),
                &json!({"type":"interrupted", "stage":"after_script", "run_started":true})
            );
            fs::write(fixture.file("payload.js"), "export const extra = true;").unwrap();
            let miss = run_command(
                worker().args(["replay", &tape, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_eq!(terminal(&miss)["error"]["kind"], "replay_miss");
        } else {
            assert_eq!(end["ok"], true);
            assert_eq!(replayed["ok"], true);
            let legacy_entries: Vec<_> = entries
                .into_iter()
                .map(|mut entry| {
                    if entry["phase"] == "drain" {
                        entry["phase"] = json!("after");
                        let position = entry.as_object_mut().unwrap().remove("position");
                        assert!(position.is_some_and(|p| p.is_u64()), "{entry}");
                    }
                    entry
                })
                .collect();
            let legacy = fixture.file("legacy.ndjson");
            write_lines(&legacy, &legacy_entries);
            assert!(event_types(&replay(&legacy, 0).await).ends_with(&[
                "run_finished",
                "mcp_server_shutting_down",
                "mcp_server_exited"
            ]));
        }
    }
}

fn git_path_with_cleanup_gate(fixture: &Fixture) -> std::ffi::OsString {
    use std::os::unix::fs::PermissionsExt as _;

    let shim_dir = fixture.dir.path().join("shim");
    fs::create_dir(&shim_dir).unwrap();
    let git = shim_dir.join("git");
    fs::write(
        &git,
        r#"#!/bin/sh
case " $* " in
    *" worktree remove --force "*)
        fixture_dir=$(dirname "$0")/..
        touch "$fixture_dir/cleanup"
        tries=0
        until test -e "$fixture_dir/cleanup-release"; do
            test "$tries" -lt 600 || exit 1
            tries=$((tries + 1))
            sleep 0.01
        done
        ;;
esac
export PATH="${PATH#*:}"
exec git "$@"
"#,
    )
    .unwrap();
    fs::set_permissions(&git, fs::Permissions::from_mode(0o755)).unwrap();
    let original_path = std::env::var_os("PATH").unwrap();
    std::env::join_paths(std::iter::once(shim_dir).chain(std::env::split_paths(&original_path)))
        .unwrap()
}

#[tokio::test]
async fn late_signal_during_committed_cleanup_preserves_success() {
    let fixture = mcp_drain_fixture(None);
    let tape = fixture.file("late-signal.ndjson");
    let path = git_path_with_cleanup_gate(&fixture);
    let mut run = Live::start(
        worker()
            .current_dir(fixture.dir.path())
            .env("PATH", path)
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args(["run", &fixture.script(), "--record", &tape]),
    );
    run.through(|event| event["type"] == "mcp_server_shutting_down")
        .await;
    fixture_file(&fixture.file("draining")).await;
    fs::write(fixture.file("release"), "").unwrap();
    run.through(|event| event["type"] == "mcp_server_exited")
        .await;
    fixture_file(&fixture.file("cleanup")).await;
    let worktree = run
        .events
        .iter()
        .find(|line| line["event"]["type"] == "worktree_created")
        .unwrap();
    let worktree = PathBuf::from(worktree["event"]["path"].as_str().unwrap());
    assert!(worktree.is_dir());
    run.signal(Signal::TERM);
    run.diagnostic("SIGTERM received").await;
    fs::write(fixture.file("cleanup-release"), "").unwrap();

    let live = run.exit(0).await;
    let end = terminal(&live);
    assert_eq!(end["ok"], true);
    assert!(!worktree.exists());
    assert!(end["kept_worktrees"].as_array().is_none_or(Vec::is_empty));
    assert!(
        lines(&tape)
            .iter()
            .all(|line| line["type"] != "interrupted")
    );
    let offline = replay(&tape, 0).await;
    assert_eq!(terminal(&offline)["ok"], true);
    assert_eq!(terminal(&offline)["usage"], end["usage"]);
}
