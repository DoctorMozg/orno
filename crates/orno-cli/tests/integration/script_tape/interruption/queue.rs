//! Calls still queued when the run is interrupted.

use super::*;

const QUEUED_PAYLOAD_CANARY: &str = "orno-fixture-queued-request-canary-460f";

fn queued_drain_fixture() -> Fixture {
    let fixture = Fixture::from_source(
        r#"
import { file } from "orno";
import { payload, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.cmd.failure();
    await ctx.agent.primary("spend");
    void ctx.cmd.held();
    // The child writes this on entry. The VM watchdog bounds the wait.
    for (;;) {
        try { file("held-entered"); break; } catch {}
    }
    void ctx.cmd.queued([payload]);
    if (extra) void ctx.cmd.queued(["extra"]);
    return "discarded on interruption";
}
"#,
    );
    let mut declaration = mcp_drain_plan(&fixture);
    declaration.as_object_mut().unwrap().remove("git");
    declaration["budget"]["max_cmd_calls"] = json!(8);
    declaration["commands"]["held"] = json!({
        "argv": ["python3", "-c", HELD_EXECUTOR]
    });
    declaration["commands"]["queued"] = json!({
        "argv": ["touch", fixture.file("queued-dispatched")]
    });
    write_mcp_drain_plan(&fixture, &declaration);
    write_queued_payload(&fixture, QUEUED_PAYLOAD_CANARY, false);
    fixture
}

fn write_queued_payload(fixture: &Fixture, payload: &str, extra: bool) {
    fs::write(
        fixture.file("payload.js"),
        format!(
            "export const payload = {}; export const extra = {extra};",
            json!(payload)
        ),
    )
    .unwrap();
}

#[tokio::test]
async fn drain_interruption_replays_the_original_undispatched_queue() {
    let fixture = queued_drain_fixture();
    let tape = fixture.file("queued.ndjson");
    let live = interrupt_queued_drain(&fixture, &tape).await;
    let end = assert_interrupted(&live);
    assert_eq!(end["usage"]["total_tokens"], 7);
    assert_eq!(
        end["failed_nodes"],
        json!(["failure#1", "held#1", "<interrupted>"])
    );
    assert!(end.get("kept_worktrees").is_none());
    assert_queued_lifecycle(&live);

    assert_eq!(
        nodes_for(&live, "node_started"),
        ["failure#1", "primary#1", "held#1"]
    );
    assert_eq!(
        nodes_for(&live, "node_finished"),
        ["failure#1", "primary#1", "held#1"]
    );
    assert_held_call_cancelled(&live);
    assert!(!Path::new(&fixture.file("queued-dispatched")).exists());
    assert_queued_drain_replay(&fixture, &tape, &live, end).await;
    assert!(!Path::new(&fixture.file("queued-dispatched")).exists());
}

fn assert_queued_tape_protection(tape: &str, entries: &[Value]) {
    assert!(
        !fs::read_to_string(tape)
            .unwrap()
            .contains(QUEUED_PAYLOAD_CANARY),
        "finalized tape exposes the queued request payload"
    );
    assert!(
        !entries.iter().any(|entry| {
            entry["type"] == "call"
                && entry["node_id"] == "queued#1"
                && (entry["result"].get("resolved").is_some()
                    || entry["result"].get("rejected").is_some())
        }),
        "finalized tape contains a settled reply for the undispatched queue"
    );
}

/// The stripped copy, refused for its shutdown positions, and its renumbered control.
fn queued_call_block_tape(fixture: &Fixture, tape: &str) -> (String, String) {
    let mut entries = lines(tape);
    assert_eq!(marker(&entries)["stage"], "after_script");
    assert_eq!(marker(&entries)["run_started"], true);
    assert_queued_tape_protection(tape, &entries);
    let held = entries
        .iter()
        .find(|entry| entry["type"] == "call" && entry["node_id"] == "held#1")
        .expect("held call is recorded");
    assert_eq!(held["result"], "unsettled", "{held:?}");
    assert_queued_drain_pair(
        entries
            .iter()
            .filter(|entry| entry["type"] == "run_event" && entry["phase"] == "drain")
            .map(|entry| &entry["event"]),
    );
    for entry in &mut entries {
        if entry["type"] == "call" {
            assert!(
                entry["order"]
                    .as_array()
                    .is_some_and(|order| !order.is_empty()),
                "original call is missing ordered replay positions: {entry:?}"
            );
        }
        entry.as_object_mut().unwrap().remove("order");
    }
    let fallback = fixture.file("queued-call-block.ndjson");
    write_lines(&fallback, &entries);
    assert!(
        lines(&fallback)
            .iter()
            .all(|entry| entry.get("order").is_none())
    );
    let control = orderless_control(fixture, tape, "queued-call-block-control.ndjson");
    (fallback, control)
}

async fn assert_queued_drain_replay(fixture: &Fixture, tape: &str, live: &[Value], end: &Value) {
    let (stripped, fallback) = queued_call_block_tape(fixture, tape);
    assert_gap_refused(
        fixture,
        worker().args(["replay", &stripped]),
        &stripped,
        &[QUEUED_PAYLOAD_CANARY],
    )
    .await;
    let offline = replay(tape, 1).await;
    let replayed = assert_interrupted(&offline);
    assert_held_call_cancelled(&offline);
    assert_eq!(replayed["usage"], end["usage"]);
    assert_eq!(replayed["failed_nodes"], end["failed_nodes"]);
    assert!(replayed.get("kept_worktrees").is_none());
    assert_eq!(
        nodes_for(&offline, "node_started"),
        nodes_for(live, "node_started")
    );
    assert_eq!(
        nodes_for(&offline, "node_finished"),
        nodes_for(live, "node_finished")
    );
    assert_queued_lifecycle(&offline);
    // The stripped copy has two reply-bearing calls (failure#1 and primary#1), so chronology is ambiguous.
    assert_chronology_miss(&replay(&fallback, 1).await);

    for (payload, extra, node) in [
        ("changed", false, "queued#1"),
        (QUEUED_PAYLOAD_CANARY, true, "queued#2"),
    ] {
        write_queued_payload(fixture, payload, extra);
        let miss = run_command(
            worker().args(["replay", tape, "--script", &fixture.script()]),
            1,
        )
        .await;
        let error = &terminal(&miss)["error"];
        assert_eq!(error["kind"], "replay_miss", "{miss:?}");
        assert_eq!(error["node_id"], node, "{miss:?}");

        let stripped_miss = run_command(
            worker().args(["replay", &fallback, "--script", &fixture.script()]),
            1,
        )
        .await;
        assert_chronology_miss(&stripped_miss);
    }
}

fn reversed_queue_fixture(payload: &str) -> Fixture {
    let fixture = Fixture::from_source(
        r#"
import { payload, extra } from "./payload.js";
export { plan } from "./plan.js";
export async function run(ctx) {
    await ctx.cmd.failure();
    await ctx.agent.primary("spend");
    const slow = ctx.cmd.slow().then(() => {
        void ctx.cmd.held();
        if (payload !== null) void ctx.cmd.work([payload]);
    });
    const fast = ctx.cmd.fast().then(() => { void ctx.cmd.work(["fast"]); });
    await Promise.all([slow, fast]);
    if (extra) void ctx.cmd.work([payload]);
}
"#,
    );
    let mut declaration = mcp_drain_plan(&fixture);
    declaration.as_object_mut().unwrap().remove("git");
    declaration["budget"]["max_cmd_calls"] = json!(10);
    let executor = r#"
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
    for (command, peer) in [
        ("slow", "slow-gate"),
        ("fast", "fast-gate"),
        ("held", "held"),
        ("work", "work"),
    ] {
        let mut argv = vec!["python3", "-c", executor];
        if command != "work" {
            argv.push(peer);
        }
        declaration["commands"][command] = json!({"argv": argv});
    }
    write_mcp_drain_plan(&fixture, &declaration);
    write_reversed_payload(&fixture, Some(payload), false);
    fixture
}

fn write_reversed_payload(fixture: &Fixture, payload: Option<&str>, extra: bool) {
    fs::write(
        fixture.file("payload.js"),
        format!(
            "export const payload = {}; export const extra = {extra};",
            json!(payload)
        ),
    )
    .unwrap();
}

async fn record_reversed_queue(fixture: &Fixture, tape: &str) -> Vec<Value> {
    let mut run = Live::start(
        worker()
            .current_dir(fixture.dir.path())
            .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
            .env("ORNO_TEST_SCRIPTED_TAPE", fixture.file("replies.json"))
            .args([
                "run",
                &fixture.script(),
                "--record",
                tape,
                "--max-parallel",
                "2",
            ]),
    );
    let mut signal_sent = false;
    let attempt = catch_fixture_panic(async {
        fixture_file(&fixture.file("slow-gate-entered")).await;
        fixture_file(&fixture.file("fast-gate-entered")).await;
        fs::write(fixture.file("fast-gate-stop"), "").unwrap();
        run.through(|event| event["type"] == "node_finished" && event["node_id"] == "fast#1")
            .await;
        assert_eq!(run.events.last().unwrap()["event"]["ok"], true);
        fixture_file(&fixture.file("fast-entered")).await;
        fs::write(fixture.file("slow-gate-stop"), "").unwrap();
        run.through(|event| event["type"] == "mcp_server_shutting_down")
            .await;
        assert_reversed_cutoff(&run.events, "work#1");
        fixture_file(&fixture.file("draining")).await;
        run.signal(Signal::TERM);
        signal_sent = true;
        run.diagnostic("SIGTERM received").await;
        fs::write(fixture.file("release"), "").unwrap();
        run.wait(143).await;
        for peer in ["slow-gate", "fast-gate", "fast", "mcp"] {
            assert_fixture_peer_exited(fixture, peer).await;
        }
        wait_for_fixture_peer(fixture, "held").await.unwrap();
    })
    .await;
    if let Err(panic) = attempt {
        for peer in ["slow-gate", "fast-gate", "fast", "held", "slow"] {
            release_fixture_peer(fixture, &format!("{peer}-stop"));
        }
        reap_failed_mcp_run(&mut run.child, fixture, signal_sent).await;
        for peer in ["slow-gate", "fast-gate", "fast", "held", "slow"] {
            if let Err(error) = wait_for_fixture_peer(fixture, peer).await {
                report_cleanup_error(&error);
            }
        }
        resume_unwind(panic);
    }
    run.events
}

fn assert_reversed_cutoff(events: &[Value], work: &str) {
    for kind in ["node_started", "node_finished"] {
        let mut actual = nodes_for(events, kind);
        actual.sort_unstable();
        assert_eq!(
            actual,
            ["failure#1", "fast#1", "held#1", "primary#1", "slow#1", work]
        );
    }
    assert_held_call_cancelled(events);
    let cutoff = events
        .iter()
        .map(|envelope| &envelope["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == work)
        .unwrap();
    assert_eq!(cutoff["failure"]["kind"], "cancelled");
}

fn reversed_queue_call_blocks(fixture: &Fixture, tape: &str) -> (String, String) {
    let entries = lines(tape);
    assert_eq!(marker(&entries)["queued"].as_array().unwrap().len(), 1);
    let calls: Vec<_> = entries
        .iter()
        .filter(|line| line["type"] == "call")
        .collect();
    assert_eq!(calls.len(), 6);
    for (id, peer) in [("fast#1", "fast-gate"), ("slow#1", "slow-gate")] {
        let entry = calls.iter().find(|line| line["node_id"] == id).unwrap();
        assert_eq!(entry["result"]["resolved"]["stdout"], format!("{peer}\n"));
    }
    let work = calls
        .iter()
        .find(|line| line["node_id"] == "work#1")
        .unwrap();
    assert_eq!(work["result"], "unsettled");
    assert!(calls.iter().all(|line| line["node_id"] != "work#2"));
    let mut positions: Vec<_> = calls
        .iter()
        .flat_map(|line| line["order"].as_array().unwrap())
        .map(|position| position.as_u64().unwrap())
        .collect();
    positions.sort_unstable();
    assert_eq!(positions.first(), Some(&0));
    assert!(positions.iter().copied().eq(0..positions.len() as u64));
    queued_call_block_tape(fixture, tape)
}

#[tokio::test]
async fn drain_interruption_replays_renumbered_queued_and_unsettled_calls() {
    for payload in ["slow", "fast"] {
        let fixture = reversed_queue_fixture(payload);
        let tape = fixture.file("reversed.ndjson");
        let live = record_reversed_queue(&fixture, &tape).await;
        let end = assert_interrupted(&live);
        assert_eq!(end["usage"]["total_tokens"], 7);
        assert_eq!(gate_terminals(&live), ["fast#1", "slow#1"]);
        assert_queued_lifecycle(&live);
        let witness = fs::read_to_string(fixture.file("entries")).unwrap();
        assert_eq!(witness.lines().filter(|peer| *peer == "fast").count(), 1);
        assert!(!witness.lines().any(|peer| peer == "slow"));
        let (stripped, blocks) = reversed_queue_call_blocks(&fixture, &tape);
        assert_gap_refused(
            &fixture,
            worker().args(["replay", &stripped]),
            &stripped,
            &[],
        )
        .await;
        let offline = replay(&tape, 1).await;
        assert!(event_types(&offline).contains(&"run_started"));
        assert_eq!(gate_terminals(&offline), ["fast#1", "slow#1"]);
        let replayed = assert_interrupted(&offline);
        assert_eq!(replayed["usage"], end["usage"]);
        assert!(replayed.get("kept_worktrees").is_none());
        assert_reversed_cutoff(&offline, "work#1");
        assert_queued_lifecycle(&offline);

        assert_chronology_miss(&replay(&blocks, 1).await);
        if payload == "slow" {
            assert_reversed_queue_misses(&fixture, &tape, &blocks).await;
        }
        assert_eq!(
            fs::read_to_string(fixture.file("entries")).unwrap(),
            witness
        );
    }
}

async fn assert_reversed_queue_misses(fixture: &Fixture, tape: &str, blocks: &str) {
    for (payload, extra, ordered_node) in [
        (Some("changed"), false, "work#2"),
        (None, false, "<run>"),
        (Some("slow"), true, "work#3"),
    ] {
        write_reversed_payload(fixture, payload, extra);
        let events = run_command(
            worker().args(["replay", tape, "--script", &fixture.script()]),
            1,
        )
        .await;
        assert!(event_types(&events).contains(&"run_started"), "{events:?}");
        let error = &terminal(&events)["error"];
        assert_eq!(error["kind"], "replay_miss", "{events:?}");
        assert_eq!(error["node_id"], ordered_node, "{events:?}");
        if ordered_node == "<run>" {
            assert_eq!(
                error["reason"],
                "run() finished before consuming the recorded calls"
            );
        }

        let stripped = run_command(
            worker().args(["replay", blocks, "--script", &fixture.script()]),
            1,
        )
        .await;
        assert_chronology_miss(&stripped);
    }
}
