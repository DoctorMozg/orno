//! Queued calls replayed in their original order.

use super::*;

async fn run_command_streams(command: &mut Command, code: i32) -> (Vec<Value>, String, String) {
    let output = timeout(STEP, command.output())
        .await
        .expect("bounded command")
        .unwrap();
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    let stdout_text = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr_text = String::from_utf8_lossy(&output.stderr).into_owned();
    (stream(&output.stdout), stdout_text, stderr_text)
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies ordered and single-reply orderless FIFO swap, missing, extra, duplicates, and call limits"
)]
async fn drain_interruption_enforces_exact_fifo_for_swapped_queued_requests() {
    for (case_name, left_orig, right_orig) in
        [("distinct", "left", "right"), ("equal", "dup", "dup")]
    {
        let fixture = Fixture::from_source(
            r#"
import { file } from "orno";
import { argsList } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    for (const item of argsList) {
        void ctx.cmd.work([item]);
    }
    return "discarded";
}
"#,
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(10);
        declaration["commands"]["held"] = json!({"argv": ["python3", "-c", HELD_EXECUTOR]});
        declaration["commands"]["work"] =
            json!({"argv": ["touch", fixture.file("work-dispatched")]});
        write_mcp_drain_plan(&fixture, &declaration);
        fs::write(
            fixture.file("payload.js"),
            format!(
                "export const argsList = {};",
                json!([left_orig, right_orig])
            ),
        )
        .unwrap();

        let tape = fixture.file(&format!("fifo-{case_name}.ndjson"));
        let live = interrupt_queued_drain(&fixture, &tape).await;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(end["failed_nodes"], json!(["held#1", "<interrupted>"]));
        assert!(!Path::new(&fixture.file("work-dispatched")).exists());

        let tape_entries = lines(&tape);
        assert_eq!(marker(&tape_entries)["stage"], "after_script");
        assert_eq!(marker(&tape_entries)["run_started"], true);
        assert_eq!(marker(&tape_entries)["queued"].as_array().unwrap().len(), 2);

        // Only one reply-bearing call (primary#1) precedes held#1 (unsettled): orderless is unambiguous.
        let stripped = strip_order_lines(
            &fixture,
            &tape,
            &format!("fifo-{case_name}-stripped.ndjson"),
        );
        assert_gap_refused(
            &fixture,
            worker().args(["replay", &stripped]),
            &stripped,
            &[],
        )
        .await;
        let orderless = orderless_control(
            &fixture,
            &tape,
            &format!("fifo-{case_name}-orderless.ndjson"),
        );
        for recording in [&tape, &orderless] {
            let offline = replay(recording, 1).await;
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
            assert!(replayed.get("kept_worktrees").is_none());
            assert_eq!(nodes_for(&offline, "node_started"), ["primary#1", "held#1"]);
            assert_eq!(
                nodes_for(&offline, "node_finished"),
                ["primary#1", "held#1"]
            );
            assert_queued_lifecycle(&offline);
        }

        if case_name == "distinct" {
            // Swap [left, right] -> [right, left]: both ordered and orderless MUST reject at work#1!
            for (items, want_node, want_reason) in [
                (
                    vec!["right", "left"],
                    "work#1",
                    "its request differs from the recorded one",
                ),
                (
                    vec!["left", "changed"],
                    "work#2",
                    "its request differs from the recorded one",
                ),
                (
                    vec!["left"],
                    "<run>",
                    "run() finished before consuming the recorded calls",
                ),
                (
                    vec!["left", "right", "left"],
                    "work#3",
                    "the recording has no such call",
                ),
            ] {
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const argsList = {};", json!(items)),
                )
                .unwrap();
                for recording in [&tape, &orderless] {
                    let miss = run_command(
                        worker().args(["replay", recording, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&miss)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                    assert_eq!(error["node_id"], want_node, "{recording}: {miss:?}");
                    assert_eq!(error["reason"], want_reason, "{recording}: {miss:?}");
                }
            }

            // Queue-limit match vs mismatch: max_cmd_calls = 2 blocks work#2 (held#1=1, work#1=2, work#2=3).
            declaration["budget"]["max_cmd_calls"] = json!(2);
            write_mcp_drain_plan(&fixture, &declaration);
            fs::write(
                fixture.file("payload.js"),
                format!("export const argsList = {};", json!(["left", "right"])),
            )
            .unwrap();
            for recording in [&tape, &orderless] {
                let cap = run_command(
                    worker().args(["replay", recording, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let error = &terminal(&cap)["error"];
                assert_eq!(error["kind"], "budget_exceeded", "{recording}: {cap:?}");
                assert_eq!(error["budget_kind"], "cmd_calls", "{recording}: {cap:?}");
            }
            fs::write(
                fixture.file("payload.js"),
                format!("export const argsList = {};", json!(["left", "changed"])),
            )
            .unwrap();
            for recording in [&tape, &orderless] {
                let miss = run_command(
                    worker().args(["replay", recording, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let error = &terminal(&miss)["error"];
                assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                assert_eq!(error["node_id"], "work#2", "{recording}: {miss:?}");
                assert_eq!(
                    error["reason"], "its request differs from the recorded one",
                    "{recording}: {miss:?}"
                );
            }
        } else {
            // Equal entries ["dup", "dup"]: each consumed once -> missing 2nd or extra 3rd misses.
            for (items, want_node, want_reason) in [
                (
                    vec!["dup"],
                    "<run>",
                    "run() finished before consuming the recorded calls",
                ),
                (
                    vec!["dup", "dup", "dup"],
                    "work#3",
                    "the recording has no such call",
                ),
            ] {
                fs::write(
                    fixture.file("payload.js"),
                    format!("export const argsList = {};", json!(items)),
                )
                .unwrap();
                for recording in [&tape, &orderless] {
                    let miss = run_command(
                        worker().args(["replay", recording, "--script", &fixture.script()]),
                        1,
                    )
                    .await;
                    let error = &terminal(&miss)["error"];
                    assert_eq!(error["kind"], "replay_miss", "{recording}: {miss:?}");
                    assert_eq!(error["node_id"], want_node, "{recording}: {miss:?}");
                    assert_eq!(error["reason"], want_reason, "{recording}: {miss:?}");
                }
            }
        }
        assert!(!Path::new(&fixture.file("work-dispatched")).exists());
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers two-gate and single-reply masked queued refusals, drifted IDs, ordinary control, and verbose tracing"
)]
async fn drain_interruption_preserves_masked_queued_refusal_without_secret() {
    const SECRET_CANARY: &str = "orno_canary_tok_9b4e2f";
    let canary_cmd = format!("cmd_{SECRET_CANARY}");
    let gated_executor = r#"
import atexit, os, pathlib, sys, time
peer = sys.argv[1]
pathlib.Path(peer + "-pid.tmp").write_text(str(os.getpid()))
pathlib.Path(peer + "-pid.tmp").replace(peer + "-pid")
atexit.register(pathlib.Path(peer + "-exited").touch)
pathlib.Path(peer + "-entered").touch()
deadline = time.monotonic() + 30
while not pathlib.Path(peer + "-stop").exists():
    if time.monotonic() >= deadline:
        sys.exit(1)
    time.sleep(0.005)
print(peer)
"#;

    // Part A: Two-gate reversed completion with queued canary refusal.
    {
        let fixture = Fixture::from_source(
            &r#"
import { file } from "orno";
import { arg } from "./payload.js";
export const secrets = ["CANARY_SECRET"];
export { plan } from "./plan.js";
export async function run(ctx) {
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held_a();
        void ctx.cmd.held_b();
        for (;;) {
            try { file("held-a-entered"); file("held-b-entered"); break; } catch {}
        }
        void ctx.cmd["__CANARY_CMD__"]([arg]);
    });
    const fast = ctx.cmd.fast().then(async () => {
        await ctx.agent.primary("spend");
    });
    await Promise.all([slow, fast]);
    return "discarded";
}
"#
            .replace("__CANARY_CMD__", &canary_cmd),
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(10);
        for (cmd, peer) in [
            ("slow", "slow-gate"),
            ("fast", "fast-gate"),
            ("held_a", "held-a"),
            ("held_b", "held-b"),
        ] {
            declaration["commands"][cmd] = json!({"argv": ["python3", "-c", gated_executor, peer]});
        }
        declaration["commands"][&canary_cmd] =
            json!({"argv": ["touch", fixture.file("canary-dispatched")]});
        write_mcp_drain_plan(&fixture, &declaration);
        fs::write(fixture.file("payload.js"), "export const arg = 'orig';").unwrap();

        let tape = fixture.file("canary-two-gate.ndjson");
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
                .env("CANARY_SECRET", SECRET_CANARY)
                .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
                .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
                .args([
                    "run",
                    &fixture.script(),
                    "--record",
                    &tape,
                    "--max-parallel",
                    "2",
                ]),
        );
        let mut signal_sent = false;
        let attempt = catch_fixture_panic(async {
            fixture_file(&fixture.file("slow-gate-entered")).await;
            fixture_file(&fixture.file("fast-gate-entered")).await;
            fs::write(fixture.file("fast-gate-stop"), "").unwrap();
            run.through(|e| e["type"] == "node_finished" && e["node_id"] == "primary#1")
                .await;
            fs::write(fixture.file("slow-gate-stop"), "").unwrap();
            run.through(|e| e["type"] == "mcp_server_shutting_down")
                .await;
            fixture_file(&fixture.file("draining")).await;
            run.signal(Signal::TERM);
            signal_sent = true;
            run.diagnostic("SIGTERM received").await;
            fs::write(fixture.file("release"), "").unwrap();
            run.wait(143).await;
            for peer in ["slow-gate", "fast-gate", "mcp"] {
                assert_fixture_peer_exited(&fixture, peer).await;
            }
            for peer in ["held-a", "held-b"] {
                wait_for_fixture_peer(&fixture, peer).await.unwrap();
            }
        })
        .await;
        if let Err(panic) = attempt {
            for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                release_fixture_peer(&fixture, &format!("{peer}-stop"));
            }
            reap_failed_mcp_run(&mut run.child, &fixture, signal_sent).await;
            for peer in ["slow-gate", "fast-gate", "held-a", "held-b"] {
                if let Err(error) = wait_for_fixture_peer(&fixture, peer).await {
                    report_cleanup_error(&error);
                }
            }
            resume_unwind(panic);
        }
        let live = run.events;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert!(!Path::new(&fixture.file("canary-dispatched")).exists());

        let tape_text = fs::read_to_string(&tape).unwrap();
        assert!(!tape_text.contains(SECRET_CANARY), "tape exposed canary");
        let tape_entries = lines(&tape);
        assert_eq!(marker(&tape_entries)["queued"].as_array().unwrap().len(), 1);
        assert!(!tape_entries.iter().any(|e| {
            e["type"] == "call"
                && e["node_id"]
                    .as_str()
                    .is_some_and(|id| id.contains(SECRET_CANARY))
        }));

        // Ordered replay WITHOUT CANARY_SECRET and WITH verbose tracing must succeed cleanly.
        let (offline, stdout, stderr) = run_command_streams(
            worker()
                .env_remove("CANARY_SECRET")
                .env("RUST_LOG", "debug")
                .args(["replay", &tape, "--script", &fixture.script()]),
            1,
        )
        .await;
        let replayed = assert_interrupted(&offline);
        assert_eq!(replayed["usage"], end["usage"]);
        assert!(
            !stdout.contains(SECRET_CANARY),
            "stdout exposed canary: {stdout}"
        );
        assert!(
            !stderr.contains(SECRET_CANARY),
            "stderr exposed canary: {stderr}"
        );

        // The stripped copy is refused at load and its control fails closed with <run>,
        // both for the unchanged and the changed import, with zero canary.
        let stripped = strip_order_lines(&fixture, &tape, "canary-two-gate-stripped.ndjson");
        let control = orderless_control(&fixture, &tape, "canary-two-gate-control.ndjson");
        for arg_val in ["orig", "changed"] {
            fs::write(
                fixture.file("payload.js"),
                format!("export const arg = {};", json!(arg_val)),
            )
            .unwrap();
            assert_gap_refused(
                &fixture,
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", &stripped, "--script", &fixture.script()]),
                &stripped,
                &[SECRET_CANARY],
            )
            .await;
            let (events, stdout, stderr) = run_command_streams(
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", &control, "--script", &fixture.script()]),
                1,
            )
            .await;
            assert_chronology_miss(&events);
            assert!(
                !stdout.contains(SECRET_CANARY),
                "stdout exposed canary: {stdout}"
            );
            assert!(
                !stderr.contains(SECRET_CANARY),
                "stderr exposed canary: {stderr}"
            );
        }
        assert!(!Path::new(&fixture.file("canary-dispatched")).exists());
    }

    // Part B: Unambiguous single-reply orderless refusal without token + ordinary counterpart + changed/drifted.
    let unseen_cmd = format!("extra_{SECRET_CANARY}");
    for protected_live in [true, false] {
        let fixture = Fixture::from_source(
            &r#"
import { file } from "orno";
import * as payload from "./payload.js";
export const secrets = ["CANARY_SECRET"];
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    void ctx.cmd["__CANARY_CMD__"]([payload.arg]);
    if (payload.extra) void ctx.cmd[payload.extra]();
    return "discarded";
}
"#
            .replace("__CANARY_CMD__", &canary_cmd),
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(10);
        declaration["commands"]["held"] = json!({"argv": ["python3", "-c", HELD_EXECUTOR]});
        declaration["commands"][&canary_cmd] =
            json!({"argv": ["touch", fixture.file("canary-dispatched")]});
        declaration["commands"][&unseen_cmd] =
            json!({"argv": ["touch", fixture.file("extra-dispatched")]});
        write_mcp_drain_plan(&fixture, &declaration);
        fs::write(fixture.file("payload.js"), "export const arg = 'orig';").unwrap();

        let tape = fixture.file("single-reply-canary.ndjson");
        let mut cmd = worker();
        cmd.current_dir(fixture.dir.path())
            .env(
                "CANARY_SECRET",
                if protected_live {
                    SECRET_CANARY
                } else {
                    "unrelated-secret-value"
                },
            )
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args([
                "run",
                &fixture.script(),
                "--record",
                &tape,
                "--max-parallel",
                "1",
            ]);
        let mut run = Live::start(&mut cmd);
        let mut signal_sent = false;
        let attempt = catch_fixture_panic(async {
            run.through(|e| e["type"] == "mcp_server_shutting_down")
                .await;
            fixture_file(&fixture.file("held-entered")).await;
            fixture_file(&fixture.file("draining")).await;
            run.signal(Signal::TERM);
            signal_sent = true;
            run.diagnostic("SIGTERM received").await;
            fs::write(fixture.file("release"), "").unwrap();
            run.wait(143).await;
            assert_fixture_peer_exited(&fixture, "mcp").await;
            assert_fixture_peer_exited(&fixture, "held").await;
        })
        .await;
        if let Err(panic) = attempt {
            release_fixture_peer(&fixture, "held-stop");
            reap_failed_mcp_run(&mut run.child, &fixture, signal_sent).await;
            if let Err(error) = wait_for_fixture_peer(&fixture, "held").await {
                report_cleanup_error(&error);
            }
            resume_unwind(panic);
        }
        let live = run.events;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        if protected_live {
            assert!(
                !fs::read_to_string(&tape).unwrap().contains(SECRET_CANARY),
                "single-reply refusal tape exposed canary"
            );
        }

        let stripped = strip_order_lines(&fixture, &tape, "single-reply-stripped.ndjson");
        for arg_val in ["changed", "orig"] {
            fs::write(
                fixture.file("payload.js"),
                format!("export const arg = {};", json!(arg_val)),
            )
            .unwrap();
            assert_gap_refused(
                &fixture,
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", &stripped, "--script", &fixture.script()]),
                &stripped,
                &[SECRET_CANARY],
            )
            .await;
        }
        let orderless = orderless_control(&fixture, &tape, "single-reply-orderless.ndjson");
        for recording in [&tape, &orderless] {
            let (offline, stdout, stderr) = run_command_streams(
                worker()
                    .env_remove("CANARY_SECRET")
                    .env("RUST_LOG", "debug")
                    .args(["replay", recording, "--script", &fixture.script()]),
                1,
            )
            .await;
            let replayed = assert_interrupted(&offline);
            assert_eq!(replayed["usage"], end["usage"]);
            if protected_live {
                assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
            }
        }

        if protected_live {
            assert_unseen_call_after_fifo(
                &fixture,
                [&tape, &orderless],
                &unseen_cmd,
                SECRET_CANARY,
            )
            .await;
            // Changed protected request (same ID) -> synthetic privacy-refusal:* ID, zero canary.
            fs::write(fixture.file("payload.js"), "export const arg = 'changed';").unwrap();
            for recording in [&tape, &orderless] {
                let (events, stdout, stderr) = run_command_streams(
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", recording, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let error = &terminal(&events)["error"];
                assert_eq!(error["kind"], "replay_miss", "{events:?}");
                assert!(
                    error["node_id"]
                        .as_str()
                        .is_some_and(|id| id.starts_with("privacy-refusal:")),
                    "{events:?}"
                );
                assert_eq!(error["reason"], "its request differs from the recorded one");
                assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
            }

            // Changed protected request with drifted refusal node_hash -> masked <run>, zero canary.
            for (base, out_name) in [
                (&tape, "drifted-ordered.ndjson"),
                (&orderless, "drifted-orderless.ndjson"),
            ] {
                let mut drifted_entries = lines(base);
                let m = drifted_entries
                    .iter_mut()
                    .find(|e| e["type"] == "interrupted")
                    .unwrap();
                m["queued"][0]["node_hash"] = json!("0".repeat(64));
                let drifted = fixture.file(out_name);
                write_lines(&drifted, &drifted_entries);
                let (events, stdout, stderr) = run_command_streams(
                    worker()
                        .env_remove("CANARY_SECRET")
                        .env("RUST_LOG", "debug")
                        .args(["replay", &drifted, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let error = &terminal(&events)["error"];
                assert_eq!(error["kind"], "replay_miss", "{events:?}");
                assert_eq!(error["node_id"], "<run>", "{events:?}");
                assert!(!stdout.contains(SECRET_CANARY), "stdout exposed canary");
                assert!(!stderr.contains(SECRET_CANARY), "stderr exposed canary");
            }
        }
        assert!(!Path::new(&fixture.file("canary-dispatched")).exists());
    }
}

async fn assert_unseen_call_after_fifo(
    fixture: &Fixture,
    recordings: [&str; 2],
    unseen_cmd: &str,
    canary: &str,
) {
    fs::write(
        fixture.file("payload.js"),
        format!("export const arg = 'orig', extra = {};", json!(unseen_cmd)),
    )
    .unwrap();
    for recording in recordings {
        let tape_before = fs::read_to_string(recording).unwrap();
        assert!(!tape_before.contains(canary));
        let (events, stdout, stderr) = run_command_streams(
            worker()
                .env_remove("CANARY_SECRET")
                .env("RUST_LOG", "debug")
                .args(["replay", recording, "--script", &fixture.script()]),
            1,
        )
        .await;
        let end = terminal(&events);
        let error = &end["error"];
        assert_eq!(error["kind"], "replay_miss");
        assert_eq!(error["reason"], "the recording has no such call");
        assert!(
            error["node_id"] == "<run>",
            "an unknown name after the exact FIFO must be masked"
        );
        assert!(!stdout.contains(canary), "stdout exposed an unproved name");
        assert!(!stderr.contains(canary), "stderr exposed an unproved name");
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(
            events
                .iter()
                .map(|line| &line["event"])
                .filter(|event| event["type"] == "run_finished")
                .count(),
            1,
        );
        let starts: Vec<_> = events
            .iter()
            .map(|line| &line["event"])
            .filter(|event| event["type"] == "node_started")
            .map(|event| &event["node_id"])
            .collect();
        assert_eq!(starts, [&json!("primary#1"), &json!("held#1")]);
        assert!(end["output"].is_null());
        assert!(!Path::new(&fixture.file("extra-dispatched")).exists());
        assert_eq!(fs::read_to_string(recording).unwrap(), tape_before);
    }
}
