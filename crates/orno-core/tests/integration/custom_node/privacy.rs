//! Privacy rules on names, input and output.

use super::*;

const PRIVATE_NAME: &str = "privateNode";
const PRIVATE_OVERLAP: &str = "privateOverlap";

#[tokio::test]
async fn custom_name_privacy_blocks_dispatch_and_custom_content_is_protected_before_and_after_execution()
 {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("protected.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(2);
    spec["commands"][format!("custom/{PRIVATE_OVERLAP}")] = json!({"argv": ["fixture"]});
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "email", "id": "contact", "action": "redact" },
        { "kind": "regex", "id": "identity", "action": "block",
          "pattern": format!("^({PRIVATE_NAME}|{PRIVATE_OVERLAP})$") }
    ] });
    let redactor = Arc::new(Redactor::default());
    redactor.register(INPUT_SECRET);
    redactor.register(RESULT_SECRET);
    let run = Run::record(
        spec,
        registry(&fixture, &[PRIVATE_NAME, PRIVATE_OVERLAP, "visible"]),
        redactor,
        &path,
    )
    .await;
    let (outcome, refusal) = run
        .drive(async |client| drive_name_privacy_calls(&run, client).await)
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["privacy-refusal:41"]);
    assert_eq!(
        fixture.seen(),
        [(
            "visible".into(),
            json!({
                "email": "[REDACTED:EMAIL]", "text": "***", "emit": true,
            })
        )]
    );
    run.sync_tape().await;
    let entries = tape_entries(&path);
    let [blocked, redacted] = entries.as_slice() else {
        panic!("the eventless collision must have no tape entry: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, blocked, &refusal, "privacy-refusal:41");
    assert_eq!(
        redacted["result"]["resolved"],
        json!({
            "email": "[REDACTED:EMAIL]", "text": "***", "visible": 17,
        })
    );
    assert_protected(
        &run,
        &path,
        &refusal,
        &[
            PRIVATE_NAME,
            PRIVATE_OVERLAP,
            INPUT_SECRET,
            "fixture-input@example.invalid",
            RESULT_EMAIL,
            RESULT_SECRET,
        ],
    );
}

async fn drive_name_privacy_calls(run: &Run, client: &mut Client) -> Value {
    client.custom(40, (PRIVATE_OVERLAP, 1), json!("shadow"), None);
    let collision = client.reply(40).await;
    typed_rejection(&collision, "privacy-refusal:40", "duplicate_node_id");
    assert!(!collision.value.to_string().contains(PRIVATE_OVERLAP));
    assert!(run.node_frames().is_empty());

    client.custom(41, (PRIVATE_NAME, 1), json!("never dispatched"), None);
    let refusal = client.reply(41).await;
    typed_rejection(&refusal, "privacy-refusal:41", "privacy_blocked");
    client.custom(
        42,
        ("visible", 1),
        json!({
            "email": "fixture-input@example.invalid",
            "text": INPUT_SECRET,
            "emit": true,
        }),
        None,
    );
    let reply = client.reply(42).await;
    assert!(reply.ok, "{:?}", reply.value);
    assert_eq!(
        reply.value,
        json!({
            "email": "[REDACTED:EMAIL]", "text": "***", "visible": 17,
        })
    );
    client.finish();
    refusal.value
}

#[rstest]
#[case::blocked_input(json!({"nested": [{"value": BLOCKED_INPUT, "token": INPUT_SECRET}]}), vec![])]
#[case::blocked_result(
    json!("produce blocked result"),
    vec![("ok".into(), json!("produce blocked result"))]
)]
#[tokio::test]
async fn custom_content_block_settles_privately(
    #[case] payload: Value,
    #[case] expected_dispatches: Vec<(String, Value)>,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("content-refusal.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(1);
    spec["middleware"]["pii"] = json!({ "recognizers": [
        { "kind": "regex", "id": "input", "pattern": format!("^{BLOCKED_INPUT}$"), "action": "block" },
        { "kind": "regex", "id": "result", "pattern": format!("^{BLOCKED_OUTPUT}$"), "action": "block" },
    ] });
    let redactor = Arc::new(Redactor::default());
    redactor.register(INPUT_SECRET);
    redactor.register(RESULT_SECRET);
    let run = Run::record(spec, registry(&fixture, &["ok"]), redactor, &path).await;

    let (outcome, refusal) = run
        .drive(async |client| {
            client.custom(44, ("ok", 1), payload, None);
            let refusal = client.reply(44).await;
            typed_rejection(&refusal, "custom/ok#1", "privacy_blocked");
            client.finish();
            refusal.value
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_eq!(fixture.seen(), expected_dispatches);
    run.inputs
        .tape
        .recorder
        .as_ref()
        .expect("recorder")
        .finish()
        .await
        .expect("sync tape");
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("one recorded privacy refusal: {entries:?}");
    };
    assert_recorded_privacy_refusal(&run, entry, &refusal, "custom/ok#1");
    assert!(ReplayTape::load(&path, OnMiss::Fail).is_ok());
    assert_protected(
        &run,
        &path,
        &refusal,
        &[BLOCKED_INPUT, BLOCKED_OUTPUT, INPUT_SECRET, RESULT_SECRET],
    );
}
