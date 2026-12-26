//! Executors that fail or panic.

use super::*;

#[tokio::test]
async fn a_registered_custom_executor_error_is_protected_and_settles_before_a_successful_sibling() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("executor-error.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let redactor = Arc::new(Redactor::default());
    redactor.register(DIAGNOSTIC_MARKER);
    let run = Run::record(plan(2), registry(&fixture, &["ok"]), redactor, &path).await;

    let (outcome, rejection) = run
        .drive(async |client| {
            client.custom(47, ("ok", 1), json!("typed-failure"), None);
            let rejection = client.reply(47).await;
            rejected(&rejection, "custom/ok#1");
            client.custom(48, ("ok", 2), json!("continues"), None);
            let sibling = client.reply(48).await;
            assert!(sibling.ok);
            assert_eq!(sibling.value, json!({"echo": "continues"}));
            client.finish();
            rejection.value
        })
        .await;

    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("typed-failure")),
            ("ok".into(), json!("continues"))
        ]
    );
    assert_eq!(rejection["kind"], "executor_error");
    let error = rejection["error"]
        .as_str()
        .expect("typed executor diagnostic");
    assert!(error.contains("custom fixture failed: ***"), "{error}");

    let frames = run.node_frames();
    let [started, failed, sibling_started, sibling_finished] = frames.as_slice() else {
        panic!("one lifecycle pair per executor call: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(started["node_id"], "custom/ok#1");
    assert_eq!(failed["type"], "node_finished");
    assert_eq!(failed["node_id"], "custom/ok#1");
    assert_eq!(failed["ok"], false);
    assert_eq!(failed["failure"]["kind"], "executor_error");
    assert_eq!(failed["failure"]["error"], error);
    assert_eq!(sibling_started["type"], "node_started");
    assert_eq!(sibling_started["node_id"], "custom/ok#2");
    assert_eq!(sibling_finished["type"], "node_finished");
    assert_eq!(sibling_finished["node_id"], "custom/ok#2");
    assert_eq!(sibling_finished["ok"], true);

    assert_recorded_executor_error(&run, &path, &rejection, failed).await;
}

async fn assert_recorded_executor_error(run: &Run, path: &Path, rejection: &Value, failed: &Value) {
    run.sync_tape().await;
    let entries = tape_entries(path);
    let [failed_call, sibling_call] = entries.as_slice() else {
        panic!("one tape entry per executor call: {entries:?}");
    };
    assert_eq!(failed_call["node_id"], "custom/ok#1");
    assert_eq!(failed_call["failure"], failed["failure"]);
    assert_eq!(failed_call["result"]["rejected"]["kind"], rejection["kind"]);
    assert_eq!(
        failed_call["result"]["rejected"]["error"],
        rejection["error"]
    );
    assert_eq!(
        failed_call["result"]["rejected"]["message"],
        rejection["message"]
    );
    assert_eq!(sibling_call["node_id"], "custom/ok#2");
    assert_eq!(
        sibling_call["result"]["resolved"],
        json!({"echo": "continues"})
    );
    for surface in [
        rejection.to_string(),
        serde_json::to_string(&run.sink.snapshot()).expect("events JSON"),
        std::fs::read_to_string(path).expect("recorded tape"),
    ] {
        assert!(
            !surface.contains(DIAGNOSTIC_MARKER),
            "raw executor error was published"
        );
    }
}

#[rstest]
#[case::in_task(false)]
#[case::on_drop(true)]
#[tokio::test(start_paused = true)]
async fn custom_executor_panic_settles_with_a_generic_diagnostic(#[case] panic_on_drop: bool) {
    const NODE_ID: &str = "custom/panic#1";
    const DIAGNOSTIC: &str = "custom executor panicked";

    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("executor-panic.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let redactor = Arc::new(Redactor::default());
    redactor.register(PANIC_MARKER);
    let run = Run::record(
        recording_plan(1, false),
        registry(&fixture, &["panic"]),
        redactor,
        &path,
    )
    .await;
    let (outcome, (reply, mut replies)) = run
        .drive(async |client| {
            if panic_on_drop {
                let limit = Duration::from_secs(2);
                client.custom(49, ("panic", 1), json!("panic on drop"), Some(limit));
                fixture.entered.notified().await;
                tokio::time::advance(limit + Duration::from_millis(1)).await;
            } else {
                client.custom(49, ("panic", 1), json!("panic fixture"), None);
            }
            // Let an unsettled call close the reply channel when its task unwinds.
            let mut replies = client.take_replies();
            let reply = replies.recv().await;
            if let Some(reply) = &reply {
                client
                    .events
                    .send(ScriptEvent::Finished(Err(ScriptError::Exception {
                        message: reply.value["message"]
                            .as_str()
                            .expect("reply message")
                            .into(),
                        stack: String::new(),
                    })))
                    .expect("propagate the rejection to the run result");
            }
            (reply, replies)
        })
        .await;

    assert!(
        !format!("{:?}", outcome.error).contains(PANIC_MARKER),
        "the run error exposed the synthetic panic marker"
    );
    let failure = json!(NodeFailure::ExecutorError {
        error: DIAGNOSTIC.into()
    });
    let frames = run.node_frames();
    let [started, finished] = frames.as_slice() else {
        panic!("expected one executor lifecycle pair: {frames:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["node_id"], NODE_ID);
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["failure"], failure);

    let reply = reply.expect("executor panic settles with a reply");
    assert_eq!(reply.id, fixture_id(49));
    assert!(replies.try_recv().is_err(), "expected only one reply");
    assert!(!reply.ok);
    assert_eq!(outcome.failed_nodes, [NODE_ID]);
    assert!(
        matches!(&outcome.error, Some(RunFailure::Exception { message, .. }) if message == DIAGNOSTIC)
    );
    assert!(matches!(
        &run.sink.snapshot().last().expect("run-finished event").event,
        Event::RunFinished { ok: false, error: Some(RunFailure::Exception { message, .. }), .. }
            if message == DIAGNOSTIC
    ));

    run.sync_tape().await;
    let entries = tape_entries(&path);
    let [entry] = entries.as_slice() else {
        panic!("expected one recorded executor panic: {entries:?}");
    };
    assert_eq!(entry["node_id"], NODE_ID);
    assert_eq!(entry["order"], json!([0, 1]));
    assert_eq!(entry["failure"], failure);
    let mut rejection = failure;
    rejection["message"] = json!(DIAGNOSTIC);
    assert_eq!(entry["result"]["rejected"], rejection);
    rejection["node_id"] = json!(NODE_ID);
    assert_eq!(reply.value, rejection);
    assert_protected(&run, &path, &reply.value, &[PANIC_MARKER]);
}

#[rstest]
#[case::live_without_middleware(false, false)]
#[case::live_with_middleware(false, true)]
#[case::cutoff_without_middleware(true, false)]
#[case::cutoff_with_middleware(true, true)]
#[tokio::test(start_paused = true)]
async fn custom_executor_error_is_protected_at_terminal_event_handoff(
    #[case] cutoff: bool,
    #[case] middleware: bool,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("late-diagnostic.ndjson");
    let fixture = Arc::new(FixtureExecutor {
        ready_after_release: Some(Duration::ZERO),
        ..FixtureExecutor::default()
    });
    let mut spec = recording_plan(2, middleware);
    spec["budget"]["timeout_secs"] = json!(4);
    let (run, hold, redactor) =
        Run::record_with_held_command(spec, registry(&fixture, &["ok"]), &path).await;

    let (outcome, settlement) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("typed-failure"), None);
            fixture.entered.notified().await;
            client.command(62, "custom/overlap", 1);
            hold.held.notified().await;
            fixture.release.notify_one();
            // On this current-thread runtime the executor and task-side protection finish
            // in the same poll that signals readiness.
            fixture.result_ready.notified().await;
            assert_custom_still_unpublished(&run, client);
            redactor.register(DIAGNOSTIC_MARKER);

            if cutoff {
                tokio::time::advance(Duration::from_secs(4)).await;
                hold.release.notify_one();
                return Err(client.take_replies());
            }
            hold.release.notify_one();
            let reply = client.reply(61).await;
            assert!(client.reply(62).await.ok);
            client.finish();
            Ok(reply)
        })
        .await;

    assert!(outcome.failed_nodes.iter().any(|id| id == "custom/ok#1"));
    let reply = match settlement {
        Ok(reply) => {
            assert!(outcome.ok, "{outcome:?}");
            typed_rejection(&reply, "custom/ok#1", "executor_error");
            reply.value
        },
        Err(mut replies) => {
            assert_wall_clock_cutoff(&outcome);
            assert!(replies.try_recv().is_err(), "cutoff published a reply");
            Value::Null
        },
    };
    run.sync_tape().await;
    assert_late_executor_error(&run, &path, &reply, cutoff);
}

fn assert_late_executor_error(run: &Run, path: &Path, reply: &Value, withheld: bool) {
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
    let entries = tape_entries(path);
    let entry = entries
        .iter()
        .find(|entry| entry["node_id"] == "custom/ok#1")
        .expect("recorded executor failure");
    let failure: NodeFailure =
        serde_json::from_value(entry["failure"].clone()).expect("typed recorded failure");
    let NodeFailure::ExecutorError { error } = failure else {
        panic!("expected an executor error: {failure:?}");
    };
    assert!(error.contains("custom fixture failed: ***"));
    if withheld {
        assert_eq!(entry["result"], "unsettled");
    } else {
        let detail = &entry["result"]["rejected"];
        assert_eq!(detail["kind"], "executor_error");
        assert_eq!(detail["error"], error);
        assert!(
            !detail["message"]
                .as_str()
                .unwrap()
                .contains(DIAGNOSTIC_MARKER)
        );
        let mut expected_reply = detail.clone();
        expected_reply["node_id"] = json!("custom/ok#1");
        assert_eq!(*reply, expected_reply);
    }
    assert!(entry["order"].is_array());
    let frames = run.node_frames();
    let terminals: Vec<_> = frames
        .iter()
        .filter(|frame| frame["node_id"] == "custom/ok#1" && frame["type"] == "node_finished")
        .collect();
    let [terminal] = terminals.as_slice() else {
        panic!("expected one custom terminal event: {frames:?}");
    };
    assert_eq!(terminal["ok"], false);
    assert_eq!(
        terminal["failure"], entry["failure"],
        "terminal failure at sink handoff"
    );
    assert_protected(run, path, reply, &[DIAGNOSTIC_MARKER]);
}
