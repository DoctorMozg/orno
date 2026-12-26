//! Recordings and their strict replay.

use super::*;

#[tokio::test(start_paused = true)]
async fn cutoff_tape_distinguishes_completed_and_aborted_custom_calls() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("cutoff.ndjson");
    let completed = Arc::new(FixtureExecutor {
        ready_after_release: Some(Duration::ZERO),
        ..FixtureExecutor::default()
    });
    let expired = Arc::new(FixtureExecutor::default());
    let aborted = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&completed, &["ok"]);
    registry
        .register_custom("expired", expired.clone())
        .expect("register timed-out control");
    registry
        .register_custom("aborted", aborted.clone())
        .expect("register aborted control");
    let mut spec = recording_plan(4, false);
    spec["budget"]["timeout_secs"] = json!(4);
    let (run, hold, _) = Run::record_with_held_command(spec, registry, &path).await;

    let (outcome, mut replies) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("saved"), None);
            completed.entered.notified().await;
            client.custom(
                62,
                ("expired", 1),
                json!("wait"),
                Some(Duration::from_secs(2)),
            );
            expired.entered.notified().await;
            client.custom(63, ("aborted", 1), json!("wait"), None);
            aborted.entered.notified().await;
            client.command(64, "custom/overlap", 1);
            hold.held.notified().await;

            completed.release.notify_one();
            completed.result_ready.notified().await;
            tokio::time::advance(Duration::from_millis(2001)).await;
            expired.wait_stopped.notified().await;
            assert_eq!(run.inputs.started_at.elapsed(), Duration::from_millis(2001));
            assert_custom_still_unpublished(&run, client);
            assert!(!aborted.wait_dropped.load(Ordering::Acquire));

            tokio::time::advance(Duration::from_secs(2)).await;
            hold.release.notify_one();
            client.take_replies()
        })
        .await;
    assert_wall_clock_cutoff(&outcome);
    assert!(aborted.wait_dropped.load(Ordering::Acquire));
    assert!(
        replies.try_recv().is_err(),
        "cutoff sent a reply for a custom call"
    );
    assert_custom_cutoff_tape(&run, &path).await;
}

async fn assert_custom_cutoff_tape(run: &Run, path: &Path) {
    let frames = run.node_frames();
    for (id, ok) in [
        ("custom/ok#1", true),
        ("custom/expired#1", false),
        ("custom/aborted#1", false),
    ] {
        let [started, finished]: [&Value; 2] = frames
            .iter()
            .filter(|frame| frame["node_id"] == id)
            .collect::<Vec<_>>()
            .try_into()
            .expect("one lifecycle pair for each custom cutoff");
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["ok"], ok);
        if !ok {
            assert_eq!(finished["failure"]["kind"], "timed_out");
            assert_eq!(
                finished["failure"]["limit_secs"],
                if id == "custom/expired#1" { 2 } else { 4 }
            );
        }
    }
    run.sync_tape().await;
    let entries = tape_entries(path);
    assert!(
        ReplayTape::load(path, OnMiss::Fail).is_ok(),
        "custom tape IDs must be unique"
    );
    let entry = |id: &str| entries.iter().find(|entry| entry["node_id"] == id);
    let completed = entry("custom/ok#1").expect("cutoff retained its completed custom result");
    let expired = entry("custom/expired#1").expect("cutoff retained the completed custom timeout");
    let aborted = entry("custom/aborted#1").expect("cutoff retained the aborted custom call");
    assert_eq!(completed["failure"], Value::Null);
    assert_eq!(expired["failure"]["kind"], "timed_out");
    assert_eq!(aborted["failure"]["kind"], "timed_out");
    assert_eq!(
        expired["events"]
            .as_array()
            .expect("captured timeout")
            .len(),
        1
    );
    assert_eq!(expired["events"][0]["type"], "node_timed_out");
    assert_eq!(expired["events"][0]["limit_secs"], 2);
    let events = run.sink.snapshot();
    for entry in [completed, expired, aborted] {
        assert_eq!(entry["result"], "unsettled");
        let id = entry["node_id"].as_str().expect("custom node ID");
        let positions: Vec<_> = events
            .iter()
            .filter_map(|envelope| envelope.event.node_id())
            .enumerate()
            .filter_map(|(position, node_id)| (node_id == id).then_some(position))
            .collect();
        assert_eq!(entry["order"], json!(positions));
    }
}

#[tokio::test]
async fn strict_replay_refuses_a_changed_custom_payload_under_the_same_node_id() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("payload.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let record = Run::record(plan(1), registry(&fixture, &["ok"]), Arc::default(), &path).await;
    let (outcome, ()) = record
        .drive(async |client| {
            client.custom(71, ("ok", 1), json!({"label": "original"}), None);
            assert_eq!(
                client.reply(71).await.value,
                json!({"echo": {"label": "original"}})
            );
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    record
        .inputs
        .tape
        .recorder
        .as_ref()
        .expect("recorder")
        .finish()
        .await
        .expect("sync tape");

    let offline = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(1),
        registry(&offline, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    replay.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let (events, incoming) = mpsc::unbounded_channel();
    let (replies, received) = mpsc::unbounded_channel();
    let client = Client {
        events,
        replies,
        received,
    };
    client.custom(71, ("ok", 1), json!({"label": "different"}), None);

    let outcome = tokio::time::timeout(
        BOUND,
        replay
            .runner
            .run_with(replay.inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("strict replay misses without dispatch");

    assert!(
        matches!(outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "custom/ok#1"),
        "{outcome:?}"
    );
    assert!(offline.seen().is_empty());
}

/// A strict custom call recorded before admitted-input evidence existed.
fn write_protected_custom_tape(path: &Path, format_version: u32, protected_reply: &Value) {
    let mut header = json!({
        "type": "header", "format_version": format_version,
        "script": { "path": "fixture.js", "blake3": "0".repeat(64) },
        "run_id": RUN_ID, "clock_ms": 0.0, "env": {},
    });
    let mut usage = json!({ "total_tokens": 0, "input_tokens": 0, "output_tokens": 0 });
    if format_version == 1 {
        usage = json!({ "tokens": 0, "input_tokens": 0, "output_tokens": 0 });
    } else {
        header["host"] = json!("cli");
    }
    // The predecessor fingerprint binds the raw custom call but has no admitted-input evidence.
    let call = json!({
        "type": "call", "node_id": "custom/ok#1",
        "request_hash": "53edfb3f048fd585f12ca65650668150b9f26cd5edc0e2217b13746c11c6d1c9",
        "failure": null, "result": { "resolved": protected_reply },
        "usage": usage, "events": [],
    });
    std::fs::write(path, format!("{header}\n{call}\n")).expect("protected custom tape");
}

#[test]
fn strict_custom_replay_refuses_a_format_1_tape() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("format-1.ndjson");
    write_protected_custom_tape(&path, 1, &json!({ "echo": "***" }));

    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("format 1 is refused");

    assert!(
        matches!(&err, orno_core::error::TapeError::Header { reason, .. }
            if reason.contains("it is version 1")),
        "{err}"
    );
}

#[tokio::test]
async fn strict_custom_replay_reads_protected_results_without_the_recording_redactor() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("protected.ndjson");
    let protected_reply = json!({ "echo": "***" });
    write_protected_custom_tape(&path, TAPE_FORMAT_VERSION, &protected_reply);

    let offline = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(1),
        registry(&offline, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP,
            ..RunnerConfig::default()
        },
    );
    replay.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let payload = json!(INPUT_SECRET);
    let (outcome, answer) = replay
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && answer.ok, "{outcome:?}, {answer:?}");
    assert_eq!(answer.value, protected_reply);
    assert!(offline.seen().is_empty());
    assert_protected(&replay, &path, &answer.value, &[INPUT_SECRET]);
}
