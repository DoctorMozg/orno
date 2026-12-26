//! Replaying a recording without a model or a process.

use super::*;

#[test]
fn replay_reproduces_the_stream_without_a_model_or_a_process() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (original, rec) = recorded(&fixture, "run.ndjson");

    // No fake transport, no keys: the recording is the only source.
    let out = orno()
        .args(["replay", &rec])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();

    assert_eq!(stream(&out), original);
}

const MULTI_TURN_EXAMPLE: &str = "../../examples/multi-turn/pipeline.js";
const HISTORY_OPTION: &str = ", { history: first.transcript }";

/// Records `script` into `dir/run.ndjson` while the scripted model answers
/// "first reply", then "second reply"; returns the event stream and the tape path.
fn record_multi_turn(script: &str, dir: &std::path::Path) -> (Vec<Value>, String) {
    let replies = dir.join("replies.json");
    let tape = serde_json::json!([
        { "content": "first reply", "finish_reason": "stop" },
        { "content": "second reply", "finish_reason": "stop" },
    ]);
    std::fs::write(&replies, tape.to_string()).expect("write scripted replies");
    let recording = dir.join("run.ndjson").display().to_string();
    let out = orno()
        .env("ORNO_TEST_LLM_TRANSPORT", "scripted")
        .env("ORNO_TEST_SCRIPTED_TAPE", &replies)
        .args(["run", script, "--record", &recording])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    (stream(&out), recording)
}

/// The two `call` entries of a recording, in tape order.
fn two_recorded_calls(recording: &str) -> [Value; 2] {
    let calls: Vec<Value> = std::fs::read_to_string(recording)
        .expect("read recording")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("one tape entry per line"))
        .filter(|entry| entry["type"] == "call")
        .collect();
    calls
        .try_into()
        .unwrap_or_else(|calls: Vec<Value>| panic!("expected two recorded calls: {calls:?}"))
}

#[test]
fn multi_turn_example_records_and_replays() {
    require_test_transport();
    let dir = tempfile::tempdir().expect("tempdir");
    let (original, recording) = record_multi_turn(MULTI_TURN_EXAMPLE, dir.path());
    let agent_calls: Vec<&Value> = original
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished" && event["node_kind"] == "agent")
        .collect();
    assert_eq!(agent_calls.len(), 2, "{agent_calls:?}");
    assert!(
        agent_calls.iter().all(|event| event["ok"] == true),
        "{agent_calls:?}"
    );
    let end = &original.last().expect("events")["event"];
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["ok"], true, "{end}");
    assert_eq!(
        end["output"],
        serde_json::json!({ "first": "first reply", "answer": "second reply" })
    );

    let [first, _] = two_recorded_calls(&recording);
    let transcript = first["result"]["resolved"]["transcript"]
        .as_array()
        .unwrap_or_else(|| panic!("call #1 settled without a transcript: {first}"));
    let roles: Vec<&str> = transcript
        .iter()
        .map(|message| message["role"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(roles, ["user", "assistant"], "{transcript:?}");
    let prompt = transcript[0]["content"].as_str().unwrap_or_default();
    assert!(!prompt.is_empty(), "{transcript:?}");
    assert_eq!(
        transcript[0],
        serde_json::json!({ "role": "user", "content": prompt })
    );
    assert_eq!(
        transcript[1],
        serde_json::json!({ "role": "assistant", "content": "first reply" })
    );

    // No fake transport: the second call, history included, comes from the recording.
    let out = orno()
        .args(["replay", &recording])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(stream(&out), original);
}

#[test]
fn multi_turn_example_history_changes_the_second_request_hash() {
    require_test_transport();
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, recording) = record_multi_turn(MULTI_TURN_EXAMPLE, dir.path());
    let [first, second] = two_recorded_calls(&recording);
    let source = std::fs::read_to_string(MULTI_TURN_EXAMPLE).expect("read the multi-turn example");
    assert!(
        source.contains(HISTORY_OPTION),
        "the example's second call no longer passes `{HISTORY_OPTION}`"
    );
    let calls_with = |history_option: &str| {
        let fixture = Fixture::from_source(&source.replace(HISTORY_OPTION, history_option));
        let (_, recording) = record_multi_turn(&fixture.script(), fixture.dir.path());
        two_recorded_calls(&recording)
    };

    // The scripted transport ignores requests, so compare request hashes with and
    // without the option to prove history reaches call #2.
    let [first_alone, second_alone] = calls_with("");
    assert_eq!(
        first_alone["request_hash"], first["request_hash"],
        "call #1 must not depend on history"
    );
    assert_eq!(second_alone["node_id"], second["node_id"]);
    assert_ne!(
        second_alone["request_hash"], second["request_hash"],
        "call #2 must carry the history"
    );

    // Call #1's recorded transcript, passed as a literal, hashes the same: the
    // example sends exactly that transcript, in order.
    let transcript = &first["result"]["resolved"]["transcript"];
    let [_, second_literal] = calls_with(&format!(", {{ history: {transcript} }}"));
    assert_eq!(
        second_literal["request_hash"], second["request_hash"],
        "call #2 must send call #1's transcript as its history"
    );
}

#[test]
fn a_moved_recording_and_script_still_replay() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (original, rec) = recorded(&fixture, "run.ndjson");
    let header: Value = serde_json::from_str(
        std::fs::read_to_string(&rec)
            .expect("read")
            .lines()
            .next()
            .expect("header line"),
    )
    .expect("json header");
    // Relative to the recording, so no machine-specific prefix lands in it.
    assert_eq!(header["script"]["path"], "pipeline.js");

    let moved = tempfile::tempdir().expect("tempdir");
    for name in ["pipeline.js", "run.ndjson"] {
        std::fs::copy(fixture.file(name), moved.path().join(name)).expect("copy");
    }
    drop(fixture);

    let out = orno()
        .current_dir(std::env::temp_dir())
        .arg("replay")
        .arg(moved.path().join("run.ndjson"))
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(stream(&out), original);
}

#[test]
fn replay_with_a_changed_script_is_refused() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");
    let edited = std::fs::read_to_string(fixture.script())
        .expect("read")
        .replace("\"hello\"", "\"goodbye\"");
    std::fs::write(fixture.script(), edited).expect("write");

    orno()
        .args(["replay", &rec])
        .assert()
        .code(1)
        .stdout("")
        .stderr(contains("changed since it was recorded"));
}

#[test]
fn replay_of_a_truncated_recording_fails_at_the_missing_call() {
    let fixture = Fixture::new(GREET_THEN_ECHO);
    let (_, rec) = recorded(&fixture, "run.ndjson");
    let cut = fixture.file("cut.ndjson");
    let lines: Vec<String> = std::fs::read_to_string(&rec)
        .expect("read")
        .lines()
        .take(2)
        .map(str::to_string)
        .collect();
    std::fs::write(&cut, lines.join("\n") + "\n").expect("write");

    let out = orno()
        .args(["replay", &cut])
        .assert()
        .code(1)
        .stderr(contains("replay cannot answer call `echo#1`"))
        .get_output()
        .stdout
        .clone();

    let events = stream(&out);
    let end = &events.last().expect("events")["event"];
    assert_eq!(end["type"], "run_finished");
    assert_eq!(end["error"]["kind"], "replay_miss");
}
