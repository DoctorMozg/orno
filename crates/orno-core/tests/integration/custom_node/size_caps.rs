//! Size limits on input and output.

use super::*;

const OVERSIZED_INPUT_MARKER: &str = "öö";

fn assert_size_refusal(
    run: &Run,
    reply: &ExternalReply,
    id: &str,
    (side, marker): (&str, &str),
) -> Value {
    let frames = run.node_frames();
    let [finished]: [&Value; 1] = frames
        .iter()
        .filter(|event| event["type"] == "node_finished" && event["node_id"] == id)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one terminal event for the size refusal");
    for surface in [&reply.value, finished] {
        assert!(
            !surface.to_string().contains(marker),
            "oversized {side} marker appeared on a public surface"
        );
    }
    typed_rejection(reply, id, "executor_error");
    assert_eq!(finished["ok"], false);
    let failure = finished["failure"].clone();
    let NodeFailure::ExecutorError { error } =
        serde_json::from_value(failure.clone()).expect("typed terminal failure")
    else {
        panic!("expected an executor error for oversized {side}");
    };
    assert!(error.to_ascii_lowercase().contains(side), "{error}");
    assert!(
        error
            .split(|character: char| !character.is_ascii_digit())
            .any(|number| number.parse::<usize>() == Ok(BYTE_CAP)),
        "size diagnostic lacks the configured byte cap: {error}"
    );
    assert_eq!(
        reply.value,
        json!({ "kind": "executor_error", "error": error, "message": error, "node_id": id })
    );
    failure
}

#[tokio::test]
async fn strict_custom_replay_respects_the_current_serialized_result_cap() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("replay-size.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let spec = recording_plan(1, false);
    let config = RunnerConfig {
        max_node_output_bytes: BYTE_CAP,
        ..RunnerConfig::default()
    };
    let recorded = Run::record_with_config(
        spec.clone(),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &path,
        config.clone(),
    )
    .await;
    let payload = json!({"unicode_result_suffix": ""});
    let expected = unicode_result("");
    assert_eq!(expected.to_string().len(), BYTE_CAP);
    assert!(payload.to_string().len() < BYTE_CAP - 1);

    let (outcome, reply) = recorded
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, expected);
    assert_eq!(fixture.seen(), [("ok".into(), payload.clone())]);
    recorded.sync_tape().await;
    let entries = tape_entries(&path);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["result"]["resolved"], expected);
    assert_eq!(entries[0]["order"], json!([0, 1]));

    let offline = Arc::new(FixtureExecutor::default());
    let mut same_cap = Run::new(
        spec.clone(),
        registry(&offline, &["ok"]),
        Arc::default(),
        config,
    );
    same_cap.inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict tape"));
    let (outcome, reply) = same_cap
        .drive(async |client| custom_reply(client, &payload).await)
        .await;
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, expected);
    assert_eq!(same_cap.node_frames(), recorded.node_frames());
    assert!(offline.seen().is_empty());

    assert_lower_cap_refusal(spec, &path, &payload, &offline).await;
}

async fn assert_lower_cap_refusal(
    spec: Value,
    path: &Path,
    payload: &Value,
    offline: &Arc<FixtureExecutor>,
) {
    let mut lower_cap = Run::new(
        spec,
        registry(offline, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP - 1,
            ..RunnerConfig::default()
        },
    );
    lower_cap.inputs.tape.replay = Some(ReplayTape::load(path, OnMiss::Fail).expect("strict tape"));
    let (outcome, mut replies) = lower_cap
        .drive(async |client| {
            client.custom(81, ("ok", 1), payload.clone(), None);
            client.finish();
            client.take_replies()
        })
        .await;
    let frames = lower_cap.node_frames();
    if outcome.ok {
        let reply = replies.try_recv().expect("a typed refusal must settle");
        typed_rejection(&reply, "custom/ok#1", "executor_error");
        let [started, finished] = frames.as_slice() else {
            panic!("expected one rejected custom lifecycle: {frames:?}");
        };
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["ok"], false);
        assert_eq!(finished["failure"]["kind"], "executor_error");
        assert!(!reply.value.to_string().contains(OVERSIZED_MARKER));
        assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    } else {
        assert!(
            matches!(outcome.error, Some(RunFailure::ReplayMiss { ref node_id, .. }) if node_id == "custom/ok#1"),
            "{outcome:?}"
        );
        assert!(
            frames.is_empty(),
            "a replay miss must precede custom publication"
        );
    }
    assert!(replies.try_recv().is_err());
    assert!(
        !serde_json::to_string(&frames)
            .unwrap()
            .contains(OVERSIZED_MARKER)
    );
    assert!(offline.seen().is_empty());
}

#[tokio::test]
async fn custom_serialization_caps_count_utf8_bytes_and_accept_values_at_the_limit() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("size-refusals.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::record_with_config(
        plan(4),
        registry(&fixture, &["ok"]),
        Arc::default(),
        &path,
        RunnerConfig {
            max_node_output_bytes: BYTE_CAP,
            ..RunnerConfig::default()
        },
    )
    .await;
    let input_at_cap = json!({"item": format!("{}x", "é".repeat(26))});
    let input_over_cap = json!({"item": "ö".repeat(27)});
    let output_at_cap = unicode_result("");
    let output_over_cap = unicode_result("x");
    for value in [&input_at_cap, &output_at_cap] {
        assert_eq!(value.to_string().len(), BYTE_CAP);
    }
    for value in [&input_over_cap, &output_over_cap] {
        let serialized = value.to_string();
        assert_eq!(serialized.len(), BYTE_CAP + 1);
        assert!(serialized.chars().count() < BYTE_CAP);
    }
    let (outcome, replies) = run
        .drive(async |client| {
            client.custom(91, ("ok", 1), input_over_cap, None);
            let over_cap_input = client.reply(91).await;

            client.custom(92, ("ok", 2), input_at_cap.clone(), None);
            let input = client.reply(92).await;
            assert!(input.ok);
            assert_eq!(input.value, json!({"accepted": true}));

            client.custom(93, ("ok", 3), json!({"unicode_result_suffix": "x"}), None);
            let over_cap_result = client.reply(93).await;

            client.custom(94, ("ok", 4), json!({"unicode_result_suffix": ""}), None);
            let output = client.reply(94).await;
            assert!(output.ok);
            assert_eq!(output.value, output_at_cap);
            client.finish();
            [over_cap_input, input, over_cap_result, output]
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), input_at_cap),
            ("ok".into(), json!({"unicode_result_suffix": "x"})),
            ("ok".into(), json!({"unicode_result_suffix": ""})),
        ]
    );
    assert_eq!(outcome.failed_nodes, ["custom/ok#1", "custom/ok#3"]);
    assert_recorded_size_boundaries(&run, &path, replies).await;
}

async fn assert_recorded_size_boundaries(run: &Run, path: &Path, replies: [ExternalReply; 4]) {
    run.sync_tape().await;
    let entries = tape_entries(path);
    assert_eq!(entries.len(), 4);
    let markers = [OVERSIZED_INPUT_MARKER, OVERSIZED_RESULT_MARKER];
    for (entry, (reply, id, refusal)) in entries.iter().zip([
        (&replies[0], "custom/ok#1", Some(("input", markers[0]))),
        (&replies[1], "custom/ok#2", None),
        (&replies[2], "custom/ok#3", Some(("result", markers[1]))),
        (&replies[3], "custom/ok#4", None),
    ]) {
        assert_eq!(entry["node_id"], id);
        if let Some(side) = refusal {
            let failure = assert_size_refusal(run, reply, id, side);
            let mut detail = reply.value.clone();
            detail
                .as_object_mut()
                .expect("typed rejection")
                .remove("node_id");
            assert_eq!(entry["failure"], failure);
            assert_eq!(entry["result"], json!({"rejected": detail}));
        } else {
            assert_eq!(entry["failure"], Value::Null);
            assert_eq!(entry["result"], json!({"resolved": reply.value}));
        }
    }
    assert_protected(
        run,
        path,
        &json!(replies.map(|reply| reply.value)),
        &markers,
    );
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
}
