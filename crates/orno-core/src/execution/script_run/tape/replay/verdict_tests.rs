use rstest::rstest;
use serde_json::{Value, json};

use super::super::TAPE_FORMAT_VERSION;
use super::*;

const UNKNOWN: &str = ReplayTape::MISSING_CALL;
const DIFFERS: &str = ReplayTape::REQUEST_DIFFERS;
const NO_REPLY: &str = "the recorded call has no reply";
const SPAWN_FAILED: &str = "cannot start the command";

/// How the recording around the call under test ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Complete,
    /// Loads although no run can record a call before its script starts.
    BeforeScript,
    DuringScript,
    AfterScript,
    OrderedQueue,
    LegacyQueue,
    UnclearQueue,
    WallClock,
    SiblingOverBudget,
    SiblingProtocolFailure,
}

const ENDINGS: [Ending; 10] = [
    Ending::Complete,
    Ending::BeforeScript,
    Ending::DuringScript,
    Ending::AfterScript,
    Ending::OrderedQueue,
    Ending::LegacyQueue,
    Ending::UnclearQueue,
    Ending::WallClock,
    Ending::SiblingOverBudget,
    Ending::SiblingProtocolFailure,
];

const RESULTS: [&str; 5] = [
    "resolved",
    "rejected",
    "unsettled",
    "over_budget",
    "protocol_failure",
];

/// The recorded results `ending` can hold, in the order of `RESULTS`.
fn results(ending: Ending) -> &'static [&'static str] {
    match ending {
        // One budget or protocol failure ends a run, so none can be recorded beside these.
        Ending::OrderedQueue
        | Ending::LegacyQueue
        | Ending::SiblingOverBudget
        | Ending::SiblingProtocolFailure => &RESULTS[..3],
        _ => &RESULTS,
    }
}

fn result(name: &str) -> Value {
    match name {
        "resolved" => json!({ "resolved": 1 }),
        "rejected" => json!({ "rejected": {
            "name": "OrnoError", "kind": "executor_error", "message": SPAWN_FAILED,
        } }),
        "unsettled" => json!("unsettled"),
        "over_budget" => json!({ "budget_exceeded": { "budget_kind": "tokens" } }),
        "protocol_failure" => json!({ "protocol_failure": { "message": "no reply" } }),
        _ => unreachable!("unknown result {name}"),
    }
}

fn call_line(node_id: &str, hash: &str, recorded: &str) -> Value {
    let failure = (recorded == "rejected")
        .then(|| json!({ "kind": "executor_error", "error": SPAWN_FAILED }));
    json!({
        "type": "call", "node_id": node_id, "request_hash": hash, "failure": failure,
        "result": result(recorded), "events": [],
        "usage": { "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 },
    })
}

/// The line that says how the run ended, if it did not simply finish.
fn ending_line(ending: Ending) -> Option<Value> {
    let interrupted = |stage: &str, run_started: bool, queued: &[QueuedCall]| {
        Some(json!({
            "type": "interrupted", "stage": stage,
            "run_started": run_started, "queued": queued,
        }))
    };
    let queued = [QueuedCall::new("cmd#4", "Q".to_owned())];
    match ending {
        Ending::Complete | Ending::SiblingOverBudget | Ending::SiblingProtocolFailure => None,
        Ending::BeforeScript => interrupted("before_script", true, &[]),
        Ending::DuringScript => interrupted("during_script", true, &[]),
        Ending::AfterScript => interrupted("after_script", true, &[]),
        Ending::OrderedQueue | Ending::LegacyQueue => interrupted("after_script", true, &queued),
        Ending::UnclearQueue => interrupted("after_script", false, &queued),
        Ending::WallClock => Some(json!({ "type": "budget_breached", "kind": "wall_clock" })),
    }
}

/// Loads a recording with `cmd#2` under hash `H`, ended as asked.
fn load(ending: Ending, recorded: &str, on_miss: OnMiss) -> ReplayTape {
    let mut lines = vec![json!({
        "type": "header", "format_version": TAPE_FORMAT_VERSION, "host": "cli",
        "script": { "path": "p.js", "blake3": "ab" },
        "run_id": "run_x", "clock_ms": 1.0, "env": {},
    })];
    let mut call = |node_id: &str, hash: &str, recorded: &str, order: [u64; 2]| {
        let mut line = call_line(node_id, hash, recorded);
        if ending != Ending::LegacyQueue {
            line["order"] = json!(order);
        }
        lines.push(line);
    };
    match ending {
        // A queue is proven by a call cut off beside it, and both must start before the cut-off.
        Ending::OrderedQueue | Ending::LegacyQueue | Ending::UnclearQueue => {
            call("cmd#2", "H", recorded, [0, 2]);
            call("cmd#3", "K", "unsettled", [1, 3]);
        },
        Ending::SiblingOverBudget | Ending::SiblingProtocolFailure => {
            let cause = if ending == Ending::SiblingOverBudget {
                "over_budget"
            } else {
                "protocol_failure"
            };
            // Only the call that was cut off finishes after its cause.
            if recorded == "unsettled" {
                call("cmd#3", "K", cause, [1, 2]);
                call("cmd#2", "H", recorded, [0, 3]);
            } else {
                call("cmd#2", "H", recorded, [0, 2]);
                call("cmd#3", "K", cause, [1, 3]);
            }
        },
        _ => call("cmd#2", "H", recorded, [0, 1]),
    }
    lines.extend(ending_line(ending));
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("run.ndjson");
    let lines: Vec<_> = lines.iter().map(Value::to_string).collect();
    std::fs::write(&path, lines.join("\n") + "\n").expect("write the recording");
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

fn verdicts(ending: Ending, on_miss: OnMiss, node_id: &str, hash: &str) -> Vec<String> {
    results(ending)
        .iter()
        .map(|recorded| verdict(load(ending, recorded, on_miss), node_id, hash))
        .collect()
}

/// Columns follow `RESULTS`: resolved, rejected, unsettled, over budget, protocol failure.
#[rstest]
#[case::complete(Ending::Complete, &["replay", "replay", NO_REPLY, "replay", "replay"])]
#[case::before_script(Ending::BeforeScript, &["replay", "replay", NO_REPLY, "replay", "replay"])]
#[case::during_script(Ending::DuringScript, &["replay"; 5])]
#[case::after_script(Ending::AfterScript, &["replay"; 5])]
#[case::ordered_queue(Ending::OrderedQueue, &["replay"; 3])]
#[case::legacy_queue(Ending::LegacyQueue, &["replay"; 3])]
#[case::unclear_queue(Ending::UnclearQueue, &["replay"; 5])]
#[case::wall_clock(Ending::WallClock, &["replay"; 5])]
#[case::sibling_over_budget(Ending::SiblingOverBudget, &["replay"; 3])]
#[case::sibling_protocol_failure(Ending::SiblingProtocolFailure, &["replay"; 3])]
fn strict_replay_of_the_same_call(#[case] ending: Ending, #[case] expected: &[&str]) {
    assert_eq!(verdicts(ending, OnMiss::Fail, "cmd#2", "H"), expected);
}

/// A run stopped with calls still queued knows its ids, so an equal request cannot stand in.
#[rstest]
#[case::complete(Ending::Complete, &["replay", "replay", UNKNOWN, "replay", "replay"])]
#[case::before_script(Ending::BeforeScript, &["replay", "replay", UNKNOWN, "replay", "replay"])]
#[case::during_script(Ending::DuringScript, &["replay"; 5])]
#[case::after_script(Ending::AfterScript, &["replay", "replay", UNKNOWN, "replay", "replay"])]
#[case::ordered_queue(Ending::OrderedQueue, &[UNKNOWN; 3])]
#[case::legacy_queue(Ending::LegacyQueue, &[UNKNOWN; 3])]
#[case::unclear_queue(Ending::UnclearQueue, &[UNKNOWN; 5])]
#[case::wall_clock(Ending::WallClock, &["replay"; 5])]
#[case::sibling_over_budget(Ending::SiblingOverBudget, &["replay"; 3])]
#[case::sibling_protocol_failure(Ending::SiblingProtocolFailure, &["replay"; 3])]
fn strict_replay_of_an_equal_request_under_a_new_id(
    #[case] ending: Ending,
    #[case] expected: &[&str],
) {
    assert_eq!(verdicts(ending, OnMiss::Fail, "cmd#5", "H"), expected);
}

#[test]
fn strict_replay_refuses_a_changed_request_however_the_run_ended() {
    for ending in ENDINGS {
        let expected = vec![DIFFERS; results(ending).len()];
        assert_eq!(
            verdicts(ending, OnMiss::Fail, "cmd#2", "X"),
            expected,
            "{ending:?}"
        );
    }
}

/// Resume needs an answer the script can use. A recorded rejection is one, a cut-off is not.
#[test]
fn resume_reuses_only_replies_however_the_run_ended() {
    for ending in ENDINGS {
        let count = results(ending).len();
        let mut same_call = vec!["live"; count];
        same_call[..2].fill("replay");
        let resume = |node_id: &str, hash: &str| verdicts(ending, OnMiss::GoLive, node_id, hash);

        assert_eq!(resume("cmd#2", "H"), same_call, "{ending:?}");
        assert_eq!(resume("cmd#5", "H"), vec!["live"; count], "{ending:?}");
        assert_eq!(resume("cmd#2", "X"), vec!["live"; count], "{ending:?}");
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
    for recorded in results(ending) {
        let mode = |on_miss| load(ending, recorded, on_miss).mode.after_script_queue();

        assert_eq!(mode(OnMiss::Fail), expected, "{recorded}");
        assert_eq!(
            mode(OnMiss::GoLive),
            AfterScriptQueueMode::None,
            "{recorded}"
        );
    }
}
