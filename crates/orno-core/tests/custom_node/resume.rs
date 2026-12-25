//! Resuming under the current privacy rules.

use super::*;

#[derive(Default)]
struct HoldCustomFinish {
    sink: InMemorySink,
    held: Notify,
    release: Notify,
}

#[async_trait]
impl EventSink for HoldCustomFinish {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "custom/ok#1") {
            self.held.notify_one();
            self.release.notified().await;
        }
        self.sink.record(event).await;
    }
}

const DEMO_FIELD: &str = "sample-document-label";

#[rstest]
#[case::live_without_middleware(false, false, false)]
#[case::live_with_middleware(true, false, false)]
#[case::live_refusal(true, false, true)]
#[case::resume_without_middleware(false, true, false)]
#[case::resume_with_middleware(true, true, false)]
#[case::resume_refusal(true, true, true)]
#[tokio::test]
async fn custom_terminal_publication_uses_current_protection(
    #[case] middleware: bool,
    #[case] resume: bool,
    #[case] refusal: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("terminal.ndjson");
    let spec = recording_plan(1, middleware);
    let (payload, marker) = if refusal {
        (
            json!({"opaque_fixture": true, (DEMO_FIELD): "sample text"}),
            DEMO_FIELD,
        )
    } else {
        (json!({"emit": true}), RESULT_SECRET)
    };
    let redactor = Arc::new(Redactor::default());
    let hold = Arc::new(HoldCustomFinish::default());
    let fixture = Arc::new(FixtureExecutor::default());
    let mut run = Run::record_with_sink(
        spec.clone(),
        registry(&fixture, &["ok"]),
        redactor.clone(),
        &path,
        RecordedSink {
            observer: Arc::new(hold.sink.clone()),
            sink: hold.clone(),
            config: RunnerConfig::default(),
        },
    )
    .await;
    if resume {
        let original = temp.path().join("original.ndjson");
        run.inputs.tape.replay =
            Some(record_terminal_resume_source(spec, &original, &payload).await);
    }
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(81, ("ok", 1), payload.clone(), None);
            hold.held.notified().await;
            assert!(matches!(
                client.received.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            redactor.register(marker);
            hold.release.notify_one();
            let reply = client.reply(81).await;
            client.finish();
            reply
        })
        .await;

    assert!(outcome.ok);
    assert_eq!(fixture.seen().len(), usize::from(!resume));
    run.sync_tape().await;
    assert_protected(&run, &path, &reply.value, &[marker]);
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("expected one terminal tape entry");
    };
    assert_eq!(entry["node_id"], "custom/ok#1");
    assert_eq!(entry["order"], json!([0, 1]));
    assert!(ReplayTape::load(&path, OnMiss::Fail).is_ok());
    if refusal {
        assert_eq!(entry["terminal_succeeded"], true);
        typed_rejection(&reply, "custom/ok#1", "privacy_blocked");
        let failure = serde_json::from_value::<NodeFailure>(entry["failure"].clone())
            .expect("typed recorded failure");
        assert!(matches!(failure, NodeFailure::PrivacyBlocked));
        let mut detail = reply.value.clone();
        detail
            .as_object_mut()
            .expect("typed rejection")
            .remove("node_id");
        assert_eq!(entry["result"]["rejected"], detail);
        assert_late_refusal_replays(&run, &path, &payload, &reply).await;
    } else {
        assert!(outcome.failed_nodes.is_empty());
        assert_successful_terminal_publication(&run, entry, &reply);
        let expected = json!({
            "type": "call",
            "node_id": "custom/ok#1",
            "request_hash": entry["request_hash"],
            "failure": null,
            "result": {"resolved": reply.value},
            "usage": {"total_tokens": 0, "input_tokens": 0, "output_tokens": 0},
            "events": [],
            "order": [0, 1]
        });
        assert_eq!(*entry, expected, "ordinary v1 call wire shape");
    }
}

async fn assert_late_refusal_replays(
    live: &Run,
    path: &Path,
    payload: &Value,
    live_reply: &ExternalReply,
) {
    let frames = live.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one lifecycle pair: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "custom/ok#1");
    assert_eq!(finished["ok"], true);
    assert!(finished["failure"].is_null());

    let block_path = path.with_file_name("call-block.ndjson");
    write_call_block_tape(path, &block_path);
    for replay_path in [path, block_path.as_path()] {
        let offline = Arc::new(FixtureExecutor::default());
        let mut replay = Run::new(
            live.inputs.plan_value.clone(),
            registry(&offline, &["ok"]),
            Arc::default(),
            RunnerConfig::default(),
        );
        replay.inputs.tape.replay =
            Some(ReplayTape::load(replay_path, OnMiss::Fail).expect("strict replay tape"));
        let (outcome, rejection) = replay
            .drive(async |client| custom_reply(client, payload).await)
            .await;
        assert!(outcome.ok, "{outcome:?}");
        assert!(offline.seen().is_empty());
        typed_rejection(&rejection, "custom/ok#1", "privacy_blocked");
        assert_eq!(rejection.value, live_reply.value);
        assert_eq!(
            replay.node_frames(),
            frames,
            "replay of {}",
            replay_path.display()
        );
    }
}

fn write_call_block_tape(path: &Path, block_path: &Path) {
    let recording = std::fs::read_to_string(path).expect("read ordered tape");
    let mut lines = String::new();
    for line in recording.lines() {
        let mut entry: Value = serde_json::from_str(line).expect("tape line");
        if entry["type"] == "call" {
            entry.as_object_mut().expect("call object").remove("order");
        }
        // Positions stay contiguous only while no shutdown event needs one.
        assert!(
            !(entry["type"] == "run_event" && entry["phase"] == "drain"),
            "a stripped call-block tape holds no shutdown event: {entry}"
        );
        lines.push_str(&entry.to_string());
        lines.push('\n');
    }
    std::fs::write(block_path, lines).expect("write call-block layout");
}

async fn record_terminal_resume_source(spec: Value, path: &Path, payload: &Value) -> ReplayTape {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::record(spec, registry(&fixture, &["ok"]), Arc::default(), path).await;
    let (outcome, reply) = run
        .drive(async |client| custom_reply(client, payload).await)
        .await;
    assert!(outcome.ok && reply.ok);
    assert_eq!(fixture.seen().len(), 1);
    run.sync_tape().await;
    ReplayTape::load(path, OnMiss::GoLive).expect("resumable tape")
}

fn assert_successful_terminal_publication(run: &Run, entry: &Value, reply: &ExternalReply) {
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one lifecycle pair for the custom node");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(started["node_id"], "custom/ok#1");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], "custom/ok#1");
    assert_eq!(finished["ok"], true);
    assert!(finished["failure"].is_null());
    assert_eq!(entry["failure"], finished["failure"]);
    assert!(reply.ok);
    assert_eq!(
        reply.value,
        json!({"email": RESULT_EMAIL, "text": "***", "visible": 17})
    );
    assert_eq!(entry["result"]["resolved"], reply.value);
}

const RESUME_EMAIL: &str = "resume-fixture@example.invalid";

fn email_resume_fixture(redact: bool) -> (Value, Value) {
    let mut spec = recording_plan(1, true);
    let admitted_email = if redact {
        spec["middleware"]["pii"]["recognizers"] = json!([
            { "kind": "email", "id": "contact", "action": "redact" }
        ]);
        "[REDACTED:EMAIL]"
    } else {
        RESUME_EMAIL
    };
    (spec, json!({ "contact": admitted_email }))
}

#[rstest]
#[case::unchanged_redaction(true, true)]
#[case::starts_redacting(false, true)]
#[case::stops_redacting(true, false)]
#[tokio::test]
async fn custom_resume_reuses_a_reply_only_for_equivalent_admitted_input(
    #[case] recorded_redaction: bool,
    #[case] current_redaction: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let original = temp.path().join("original.ndjson");
    let resumed = temp.path().join("resumed.ndjson");
    let raw = json!({ "contact": RESUME_EMAIL });
    let (recorded_spec, previously_admitted) = email_resume_fixture(recorded_redaction);
    let recorded_executor = Arc::new(FixtureExecutor {
        custom_tag: Some("recorded"),
        ..FixtureExecutor::default()
    });
    let record = Run::record(
        recorded_spec,
        registry(&recorded_executor, &["ok"]),
        Arc::default(),
        &original,
    )
    .await;
    let (outcome, saved) = record
        .drive(async |client| custom_reply(client, &raw).await)
        .await;
    assert!(outcome.ok && saved.ok, "{outcome:?}, {saved:?}");
    assert_eq!(
        recorded_executor.seen(),
        [("ok".into(), previously_admitted.clone())]
    );
    assert_eq!(
        saved.value,
        json!({ "executor": "recorded", "echo": previously_admitted })
    );
    record.sync_tape().await;
    let entries = tape_entries(&original);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], saved.value);
    if recorded_redaction {
        assert_protected(&record, &original, &saved.value, &[RESUME_EMAIL]);
    }

    let (current_spec, admitted_now) = email_resume_fixture(current_redaction);
    let current_executor = Arc::new(FixtureExecutor {
        custom_tag: Some("live"),
        ..FixtureExecutor::default()
    });
    let mut resume = Run::record(
        current_spec,
        registry(&current_executor, &["ok"]),
        Arc::default(),
        &resumed,
    )
    .await;
    resume.inputs.tape.replay =
        Some(ReplayTape::load(&original, OnMiss::GoLive).expect("resumable tape"));
    let (outcome, reply) = resume
        .drive(async |client| custom_reply(client, &raw).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    if previously_admitted == admitted_now {
        assert_eq!(reply.value, saved.value);
        assert!(current_executor.seen().is_empty());
    } else {
        assert_eq!(
            reply.value,
            json!({ "executor": "live", "echo": admitted_now })
        );
        assert_eq!(current_executor.seen(), [("ok".into(), admitted_now)]);
    }
    resume.sync_tape().await;
    let entries = tape_entries(&resumed);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], reply.value);
    if current_redaction {
        assert_protected(&resume, &resumed, &reply.value, &[RESUME_EMAIL]);
    }
}

#[rstest]
#[case::input(json!({"item": BLOCKED_INPUT}), BLOCKED_INPUT, false)]
#[case::result(json!("produce blocked result"), BLOCKED_OUTPUT, true)]
#[tokio::test]
async fn custom_resume_applies_current_content_policy_before_publication(
    #[case] payload: Value,
    #[case] blocked_marker: &str,
    #[case] live_may_dispatch: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let original = temp.path().join("open-policy.ndjson");
    let resumed = temp.path().join("blocked-policy.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let spec = recording_plan(1, true);
    let record = Run::record(
        spec.clone(),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &original,
    )
    .await;
    let (outcome, original_reply) = record
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(
        outcome.ok && original_reply.ok,
        "{outcome:?}, {original_reply:?}"
    );
    assert_eq!(original_reply.value, fixture.custom_output(payload.clone()));
    assert_eq!(fixture.seen(), [("ok".into(), payload.clone())]);
    record.sync_tape().await;
    let entries = tape_entries(&original);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], original_reply.value);

    let unchanged = Arc::new(FixtureExecutor::default());
    for mode in [OnMiss::GoLive, OnMiss::Fail] {
        let mut control = Run::new(
            spec.clone(),
            registry(&unchanged, &["ok"]),
            Arc::default(),
            RunnerConfig::default(),
        );
        control.inputs.tape.replay =
            Some(ReplayTape::load(&original, mode).expect("unchanged tape"));
        let (outcome, reply) = control
            .drive(async |client| custom_reply(client, &payload).await)
            .await;
        assert!(outcome.ok && reply.ok, "{mode:?}: {outcome:?}, {reply:?}");
        assert_eq!(reply.value, original_reply.value);
        assert_eq!(control.node_frames(), record.node_frames());
        assert!(unchanged.seen().is_empty(), "{mode:?} ran the live fixture");
    }

    assert_current_content_refusal(
        spec,
        (&original, &resumed),
        &payload,
        blocked_marker,
        live_may_dispatch,
    )
    .await;
}

async fn assert_current_content_refusal(
    mut spec: Value,
    (original, resumed): (&Path, &Path),
    payload: &Value,
    blocked_marker: &str,
    live_may_dispatch: bool,
) {
    spec["middleware"]["pii"]["recognizers"][0]["pattern"] = json!(format!("^{blocked_marker}$"));
    let fixture = Arc::new(FixtureExecutor::default());
    let mut run = Run::record(spec, registry(&fixture, &["ok"]), Arc::default(), resumed).await;
    run.inputs.tape.replay =
        Some(ReplayTape::load(original, OnMiss::GoLive).expect("resumable tape"));
    let (outcome, reply) = run
        .drive(async |client| custom_reply(client, payload).await)
        .await;
    assert!(outcome.ok, "{outcome:?}");
    typed_rejection(&reply, "custom/ok#1", "privacy_blocked");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    let seen = fixture.seen();
    if live_may_dispatch && !seen.is_empty() {
        assert_eq!(seen, [("ok".into(), payload.clone())]);
    } else {
        assert!(
            seen.is_empty(),
            "blocked input reached the executor: {seen:?}"
        );
    }
    run.sync_tape().await;
    let entries = tape_entries(resumed);
    let [entry] = entries.as_slice() else {
        panic!("expected one recorded resume refusal: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, entry, &reply.value, "custom/ok#1");
    assert_protected(&run, resumed, &reply.value, &[blocked_marker]);
}
