use rstest::rstest;
use serde_json::{Value, json};

use super::*;

const UNKNOWN: &str = ReplayTape::MISSING_CALL;
const DIFFERS: &str = ReplayTape::REQUEST_DIFFERS;
const NO_REPLY: &str = "the recorded call has no reply";

/// How the recording around the call under test ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Complete,
    BeforeScript,
    DuringScript,
    AfterScript,
    OrderedQueue,
    LegacyQueue,
    UnclearQueue,
    WallClock,
    SiblingOverBudget,
}

const ENDINGS: [Ending; 9] = [
    Ending::Complete,
    Ending::BeforeScript,
    Ending::DuringScript,
    Ending::AfterScript,
    Ending::OrderedQueue,
    Ending::LegacyQueue,
    Ending::UnclearQueue,
    Ending::WallClock,
    Ending::SiblingOverBudget,
];

const RESULTS: [&str; 4] = ["reply", "unsettled", "over_budget", "protocol_failure"];

fn result(name: &str) -> Value {
    match name {
        "reply" => json!({ "resolved": 1 }),
        "unsettled" => json!("unsettled"),
        "over_budget" => json!({ "budget_exceeded": { "budget_kind": "tokens" } }),
        "protocol_failure" => json!({ "protocol_failure": { "message": "no reply" } }),
        _ => unreachable!("unknown result {name}"),
    }
}

/// Loads a recording with `cmd#2` under hash `H`, ended as asked.
fn load(ending: Ending, recorded: &str, on_miss: OnMiss) -> ReplayTape {
    let mut lines = vec![json!({
        "type": "header", "format_version": TAPE_FORMAT_VERSION, "host": "cli",
        "script": { "path": "p.js", "blake3": "ab" },
        "run_id": "run_x", "clock_ms": 1.0, "env": {},
    })];
    let mut call = |id: &str, hash: &str, recorded: &str, start: u64| {
        let mut line = json!({
            "type": "call", "node_id": id, "request_hash": hash, "failure": null,
            "result": result(recorded), "events": [],
            "usage": { "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 },
        });
        if ending != Ending::LegacyQueue {
            line["order"] = json!([start, start + 1]);
        }
        lines.push(line);
    };
    call("cmd#2", "H", recorded, 0);
    match ending {
        // Queued calls count as proof only after a call that was cut off.
        Ending::OrderedQueue | Ending::LegacyQueue | Ending::UnclearQueue => {
            call("cmd#3", "K", "unsettled", 2);
        },
        Ending::SiblingOverBudget => call("cmd#3", "K", "over_budget", 2),
        _ => {},
    }
    let interrupted = |stage: &str, run_started: bool, queued: Value| {
        json!({
            "type": "interrupted", "stage": stage,
            "run_started": run_started, "queued": queued,
        })
    };
    let queued = json!([QueuedCall::new("cmd#4", "Q".to_owned())]);
    match ending {
        Ending::Complete | Ending::SiblingOverBudget => {},
        Ending::BeforeScript => lines.push(interrupted("before_script", true, json!([]))),
        Ending::DuringScript => lines.push(interrupted("during_script", true, json!([]))),
        Ending::AfterScript => lines.push(interrupted("after_script", true, json!([]))),
        Ending::OrderedQueue | Ending::LegacyQueue => {
            lines.push(interrupted("after_script", true, queued));
        },
        Ending::UnclearQueue => lines.push(interrupted("after_script", false, queued)),
        Ending::WallClock => {
            lines.push(json!({ "type": "budget_breached", "kind": "wall_clock" }));
        },
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("run.ndjson");
    let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
    std::fs::write(&path, text).expect("write the recording");
    ReplayTape::load(&path, on_miss).expect("load the recording")
}

/// The verdict on one request, or the reason for a miss.
fn verdict(mut tape: ReplayTape, node_id: &str, hash: &str) -> String {
    match tape.decide(node_id, hash, None) {
        Decision::Replay(line) => {
            assert_eq!(line.entry.node_id, node_id);
            "replay".to_owned()
        },
        Decision::Live => "live".to_owned(),
        Decision::Miss(reason) => reason,
    }
}

fn strict(ending: Ending, node_id: &str, hash: &str) -> [String; 4] {
    RESULTS.map(|recorded| verdict(load(ending, recorded, OnMiss::Fail), node_id, hash))
}

/// Columns follow `RESULTS`: a reply, unsettled, over budget, protocol failure.
#[rstest]
#[case::complete(Ending::Complete, ["replay", NO_REPLY, "replay", "replay"])]
#[case::before_script(Ending::BeforeScript, ["replay", NO_REPLY, "replay", "replay"])]
#[case::during_script(Ending::DuringScript, ["replay"; 4])]
#[case::after_script(Ending::AfterScript, ["replay"; 4])]
#[case::ordered_queue(Ending::OrderedQueue, ["replay"; 4])]
#[case::legacy_queue(Ending::LegacyQueue, ["replay"; 4])]
#[case::unclear_queue(Ending::UnclearQueue, ["replay"; 4])]
#[case::wall_clock(Ending::WallClock, ["replay"; 4])]
#[case::sibling_over_budget(Ending::SiblingOverBudget, ["replay"; 4])]
fn strict_replay_of_the_same_call(#[case] ending: Ending, #[case] expected: [&str; 4]) {
    assert_eq!(strict(ending, "cmd#2", "H"), expected);
}

/// A run stopped with calls still queued knows its ids, so an equal request cannot stand in.
#[rstest]
#[case::complete(Ending::Complete, ["replay", UNKNOWN, "replay", "replay"])]
#[case::before_script(Ending::BeforeScript, ["replay", UNKNOWN, "replay", "replay"])]
#[case::during_script(Ending::DuringScript, ["replay"; 4])]
#[case::after_script(Ending::AfterScript, ["replay", UNKNOWN, "replay", "replay"])]
#[case::ordered_queue(Ending::OrderedQueue, [UNKNOWN; 4])]
#[case::legacy_queue(Ending::LegacyQueue, [UNKNOWN; 4])]
#[case::unclear_queue(Ending::UnclearQueue, [UNKNOWN; 4])]
#[case::wall_clock(Ending::WallClock, ["replay"; 4])]
#[case::sibling_over_budget(Ending::SiblingOverBudget, ["replay"; 4])]
fn strict_replay_of_an_equal_request_under_a_new_id(
    #[case] ending: Ending,
    #[case] expected: [&str; 4],
) {
    assert_eq!(strict(ending, "cmd#5", "H"), expected);
}

#[test]
fn strict_replay_refuses_a_changed_request_however_the_run_ended() {
    for ending in ENDINGS {
        assert_eq!(strict(ending, "cmd#2", "X"), [DIFFERS; 4], "{ending:?}");
    }
}

/// Resume needs an answer the script can use, so only a recorded reply counts.
#[test]
fn resume_reuses_only_replies_however_the_run_ended() {
    for ending in ENDINGS {
        let resume = |node_id: &str, hash: &str| {
            RESULTS.map(|recorded| verdict(load(ending, recorded, OnMiss::GoLive), node_id, hash))
        };
        assert_eq!(
            resume("cmd#2", "H"),
            ["replay", "live", "live", "live"],
            "{ending:?}"
        );
        assert_eq!(resume("cmd#5", "H"), ["live"; 4], "{ending:?}");
        assert_eq!(resume("cmd#2", "X"), ["live"; 4], "{ending:?}");
    }
}

#[rstest]
#[case::no_queue(Ending::AfterScript, AfterScriptQueueMode::None)]
#[case::ordered(Ending::OrderedQueue, AfterScriptQueueMode::Ordered)]
#[case::legacy(Ending::LegacyQueue, AfterScriptQueueMode::LegacySingleReply)]
#[case::unclear(Ending::UnclearQueue, AfterScriptQueueMode::InsufficientTimeline)]
fn queued_calls_set_how_strictly_they_are_replayed(
    #[case] ending: Ending,
    #[case] expected: AfterScriptQueueMode,
) {
    let mode = |on_miss| load(ending, "reply", on_miss).after_script_queue_mode;

    assert_eq!(mode(OnMiss::Fail), expected);
    assert_eq!(mode(OnMiss::GoLive), AfterScriptQueueMode::None);
}
