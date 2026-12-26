//! The recorded order in which promises settled.

use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "covers equal, distinct, and multi-queue reversed settled-promise ownership"
)]
async fn drain_interruption_preserves_settled_promise_ownership_and_rejects_stripped_order() {
    let gated_executor = r#"
import atexit, os, pathlib, sys, time
peer = sys.argv[1]
pathlib.Path(peer + "-pid.tmp").write_text(str(os.getpid()))
pathlib.Path(peer + "-pid.tmp").replace(peer + "-pid")
atexit.register(pathlib.Path(peer + "-exited").touch)
with open("entries", "a") as entries:
    entries.write(peer + "\n")
pathlib.Path(peer + "-entered").touch()
deadline = time.monotonic() + 30
while not pathlib.Path(peer + "-stop").exists():
    if time.monotonic() >= deadline:
        sys.exit(1)
    time.sleep(0.005)
print(peer)
"#;
    let instant_executor = r#"
import sys
arg = sys.argv[1]
with open("entries", "a") as entries:
    entries.write(arg + "\n")
print(arg)
"#;
    for (case_name, fast_arg, slow_args) in [
        ("equal", "same", vec!["same"]),
        ("distinct", "fast-work", vec!["slow-work"]),
        ("multi-queue", "same", vec!["same", "queued-second"]),
    ] {
        let fixture = Fixture::from_source(
            &r#"
import { file } from "orno";
import { slowArgs, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.agent.primary("spend");
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held_a();
        void ctx.cmd.held_b();
        for (;;) {
            try { file("held-a-entered"); file("held-b-entered"); break; } catch {}
        }
        for (const arg of slowArgs) {
            void ctx.cmd.work([arg]);
        }
        if (extra) void ctx.cmd.work(["extra-work"]);
    });
    const fast = ctx.cmd.fast().then(async () => {
        const res = await ctx.cmd.work([__FAST_ARG__]);
        if (!res.ok) throw new Error("work failed");
        await ctx.cmd.followup();
    });
    await Promise.all([slow, fast]);
    return "discarded";
}
"#
            .replace("__FAST_ARG__", &json!(fast_arg).to_string()),
        );
        let mut declaration = mcp_drain_plan(&fixture);
        declaration.as_object_mut().unwrap().remove("git");
        declaration["budget"]["max_cmd_calls"] = json!(12);
        declaration["budget"]["timeout_secs"] = json!(30);
        for (cmd, peer) in [
            ("slow", "slow-gate"),
            ("fast", "fast-gate"),
            ("held_a", "held-a"),
            ("held_b", "held-b"),
        ] {
            declaration["commands"][cmd] = json!({"argv": ["python3", "-c", gated_executor, peer]});
        }
        declaration["commands"]["work"] = json!({"argv": ["python3", "-c", instant_executor]});
        declaration["commands"]["followup"] =
            json!({"argv": ["python3", "-c", instant_executor, "followup"]});
        write_mcp_drain_plan(&fixture, &declaration);
        fs::write(
            fixture.file("payload.js"),
            format!(
                "export const slowArgs = {}; export const extra = false;",
                json!(slow_args)
            ),
        )
        .unwrap();

        let tape = fixture.file(&format!("{case_name}.ndjson"));
        let mut run = Live::start(
            worker()
                .current_dir(fixture.dir.path())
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
            run.through(|e| e["type"] == "node_finished" && e["node_id"] == "followup#1")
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
        assert_eq!(gate_terminals(&live), ["fast#1", "slow#1"]);
        assert_queued_lifecycle(&live);

        let tape_entries = lines(&tape);
        assert_eq!(marker(&tape_entries)["stage"], "after_script");
        assert_eq!(marker(&tape_entries)["run_started"], true);
        assert_eq!(
            marker(&tape_entries)["queued"].as_array().unwrap().len(),
            slow_args.len()
        );
        let witness = fs::read_to_string(fixture.file("entries")).unwrap();
        assert_eq!(witness.lines().filter(|l| *l == fast_arg).count(), 1);
        assert_eq!(witness.lines().filter(|l| *l == "followup").count(), 1);
        if slow_args[0] != fast_arg {
            assert!(!witness.lines().any(|l| l == slow_args[0]));
        }

        // Full-order replay reaches followup#1 and never replies to or starts the queued work.
        let offline = replay(&tape, 1).await;
        let replayed = assert_interrupted(&offline);
        assert_eq!(replayed["usage"], end["usage"]);
        assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
        assert!(replayed.get("kept_worktrees").is_none());
        assert_eq!(gate_terminals(&offline), ["fast#1", "slow#1"]);
        assert!(nodes_for(&offline, "node_finished").contains(&"followup#1".to_owned()));
        assert!(!nodes_for(&offline, "node_started").contains(&"work#2".to_owned()));
        assert_queued_lifecycle(&offline);

        // The stripped copy is refused at load, well before the 30s deadline.
        let stripped = strip_order_lines(&fixture, &tape, &format!("{case_name}-stripped.ndjson"));
        let start = Instant::now();
        assert_gap_refused(
            &fixture,
            worker().args(["replay", &stripped]),
            &stripped,
            &[],
        )
        .await;
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "stripped multi-reply tape must fail at load, not deadline"
        );
        // Its renumbered control must still miss on chronology.
        let control = orderless_control(&fixture, &tape, &format!("{case_name}-control.ndjson"));
        let start = Instant::now();
        let stripped_events = replay(&control, 1).await;
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "renumbered multi-reply control must fail at classification, not deadline"
        );
        assert_chronology_miss(&stripped_events);
        assert!(!nodes_for(&stripped_events, "node_started").contains(&"followup#1".to_owned()));

        // Focused negative controls on full chronology for equal case.
        if case_name == "equal" {
            for (args, extra, want_node, want_reason) in [
                (
                    vec!["changed-slow"],
                    false,
                    "work#2",
                    "its request differs from the recorded one",
                ),
                (
                    vec![],
                    false,
                    "<run>",
                    "run() finished before consuming the recorded calls",
                ),
                (
                    vec!["same"],
                    true,
                    "work#3",
                    "the recording has no such call",
                ),
            ] {
                fs::write(
                    fixture.file("payload.js"),
                    format!(
                        "export const slowArgs = {}; export const extra = {extra};",
                        json!(args)
                    ),
                )
                .unwrap();
                let miss = run_command(
                    worker().args(["replay", &tape, "--script", &fixture.script()]),
                    1,
                )
                .await;
                let error = &terminal(&miss)["error"];
                assert_eq!(error["kind"], "replay_miss", "{miss:?}");
                assert_eq!(error["node_id"], want_node, "{miss:?}");
                assert_eq!(error["reason"], want_reason, "{miss:?}");
            }
        }
        assert_eq!(
            fs::read_to_string(fixture.file("entries")).unwrap(),
            witness
        );
    }
}
