//! Call and run deadlines.

use super::*;

#[tokio::test(start_paused = true)]
async fn earlier_call_deadline_drops_the_executor_before_the_queued_call_reuses_its_slot() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(2),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_parallel_calls: 1,
            ..RunnerConfig::default()
        },
    );
    let limit = Duration::from_secs(2);
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("wait"), Some(limit));
            fixture.entered.notified().await;
            let entered_at = Instant::now();
            client.custom(62, ("ok", 2), json!("after timeout"), None);

            assert_running_just_before_deadline(&run, &fixture, client, limit).await;
            tokio::time::advance(Duration::from_millis(2)).await;

            let reply = client.reply(61).await;
            assert_eq!(
                Instant::now() - entered_at,
                limit + Duration::from_millis(1),
                "a later timer advanced virtual time while awaiting the custom reply"
            );
            typed_rejection(&reply, "custom/ok#1", "timed_out");
            assert_eq!(reply.value["limit_secs"], limit.as_secs());
            assert!(reply.value["stderr_tail"].is_null());
            let sibling = client.reply(62).await;
            assert!(sibling.ok, "{sibling:?}");
            assert_eq!(sibling.value, json!({"echo": "after timeout"}));
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_custom_timeout(&run, limit);
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("wait")),
            ("ok".into(), json!("after timeout"))
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn earlier_remaining_run_deadline_times_out_the_active_custom_call() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut spec = plan(1);
    let full_budget = Duration::from_secs(15);
    let remaining = Duration::from_secs(4);
    spec["budget"]["timeout_secs"] = json!(full_budget.as_secs());
    let mut run = Run::new(
        spec,
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    let elapsed = full_budget
        .checked_sub(remaining)
        .expect("remaining run budget");
    run.inputs.started_at = Instant::now() - elapsed;
    let (outcome, mut replies) = run
        .drive(async |client| {
            client.custom(63, ("ok", 1), json!("wait"), Some(Duration::from_secs(20)));
            fixture.entered.notified().await;

            assert_running_just_before_deadline(&run, &fixture, client, remaining).await;
            tokio::time::advance(Duration::from_millis(2)).await;

            // Keep the actual reply receiver until the runner has finished tearing down.
            client.take_replies()
        })
        .await;
    assert_eq!(
        Instant::now() - run.inputs.started_at,
        full_budget + Duration::from_millis(1),
        "the run did not settle on the first tick after its configured deadline"
    );
    assert_eq!(fixture.seen(), [("ok".into(), json!("wait"))]);
    assert!(
        fixture.wait_dropped.load(Ordering::Acquire),
        "the run deadline must drop its active custom executor"
    );
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{outcome:?}"
    );
    assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
    assert_custom_timeout(&run, remaining);
    let reply = replies.try_recv();
    assert!(reply.is_err(), "the run deadline sent a reply: {reply:?}");
}

async fn assert_running_just_before_deadline(
    run: &Run,
    fixture: &FixtureExecutor,
    client: &mut Client,
    limit: Duration,
) {
    let just_before = limit
        .checked_sub(Duration::from_millis(1))
        .expect("deadline is at least one tick away");
    tokio::time::advance(just_before).await;
    tokio::task::yield_now().await;

    assert!(matches!(
        client.received.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    assert!(!fixture.wait_dropped.load(Ordering::Acquire));
    assert_eq!(fixture.seen(), [("ok".into(), json!("wait"))]);
    let frames = run.node_frames();
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["type"], "node_started");
    assert_eq!(frames[0]["node_id"], "custom/ok#1");
    assert!(run.sink.snapshot().iter().all(
        |frame| !matches!(&frame.event, Event::NodeTimedOut { node_id, .. } if node_id == "custom/ok#1")
    ));
}

fn assert_custom_timeout(run: &Run, applied: Duration) -> u64 {
    let events = run.sink.snapshot();
    let [started, timed_out, finished]: [&Event; 3] = events
        .iter()
        .filter(|frame| frame.event.node_id() == Some("custom/ok#1"))
        .map(|frame| &frame.event)
        .collect::<Vec<_>>()
        .try_into()
        .expect("one start, one timeout and one terminal custom event");
    assert!(matches!(started, Event::NodeStarted { node_kind, .. } if node_kind == "custom/ok"));
    let Event::NodeTimedOut {
        limit_secs,
        elapsed_ms,
        ..
    } = timed_out
    else {
        panic!("expected the custom timeout before its finish: {timed_out:?}");
    };
    assert_eq!(*limit_secs, applied.as_secs());
    assert!(
        matches!(
            finished,
            Event::NodeFinished {
                node_kind,
                ok: false,
                failure: Some(NodeFailure::TimedOut { limit_secs, stderr_tail: None }),
                ..
            } if node_kind == "custom/ok" && *limit_secs == applied.as_secs()
        ),
        "{finished:?}"
    );
    *elapsed_ms
}

#[rstest]
#[case::earlier_call_at_deadline(2, 6, 1)]
#[case::earlier_run_after_deadline(6, 2, 2)]
#[tokio::test(start_paused = true)]
async fn ready_custom_results_obey_the_earlier_deadline(
    #[case] call_secs: u64,
    #[case] run_secs: u64,
    #[case] final_step_ms: u64,
) {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("ready-timeout.ndjson");
    let call_limit = Duration::from_secs(call_secs);
    let run_limit = Duration::from_secs(run_secs);
    let final_step = Duration::from_millis(final_step_ms);
    let (run, outcome, reply) = run_ready_custom(&path, call_limit, run_limit, final_step).await;

    let applied = call_limit.min(run_limit);
    let elapsed_ms = assert_custom_timeout(&run, applied);
    assert_eq!(elapsed_ms, applied.as_secs() * 1000 - 1 + final_step_ms);
    let entry = ordered_custom_entry(&path);
    assert_eq!(
        entry["failure"],
        json!({"kind": "timed_out", "limit_secs": applied.as_secs()})
    );
    assert_eq!(
        entry["events"].as_array().expect("captured timeout").len(),
        1
    );
    assert_eq!(entry["events"][0]["type"], "node_timed_out");
    assert_eq!(entry["events"][0]["elapsed_ms"], elapsed_ms);
    if call_limit < run_limit {
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, ["custom/ok#1"]);
        let reply = reply.expect("call deadline replies");
        typed_rejection(&reply, "custom/ok#1", "timed_out");
        assert_eq!(reply.value["limit_secs"], applied.as_secs());
        assert_eq!(entry["result"]["rejected"]["kind"], "timed_out");
        assert_eq!(entry["result"]["rejected"]["limit_secs"], applied.as_secs());
    } else {
        assert_wall_clock_cutoff(&outcome);
        assert!(outcome.failed_nodes.iter().any(|id| id == "custom/ok#1"));
        assert!(reply.is_none());
        assert_eq!(entry["result"], "unsettled");
    }
}

#[tokio::test(start_paused = true)]
async fn a_custom_result_ready_before_its_call_deadline_survives_late_publication() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("ready-before-timeout.ndjson");
    let (run, outcome, reply) = run_ready_custom(
        &path,
        Duration::from_secs(2),
        Duration::from_secs(6),
        Duration::ZERO,
    )
    .await;

    let reply = reply.expect("earlier result settles");
    assert!(outcome.ok && reply.ok, "{outcome:?}, {reply:?}");
    assert_eq!(reply.value, json!({"echo": "ready"}));
    assert!(outcome.failed_nodes.is_empty());
    assert!(run.sink.snapshot().iter().all(
        |frame| !matches!(&frame.event, Event::NodeTimedOut { node_id, .. } if node_id == "custom/ok#1")
    ));
    let entry = ordered_custom_entry(&path);
    assert_eq!(entry["result"]["resolved"], reply.value);
    assert_eq!(entry["failure"], Value::Null);
}

async fn run_ready_custom(
    path: &Path,
    call_limit: Duration,
    run_limit: Duration,
    final_step: Duration,
) -> (Run, ScriptRunOutcome, Option<ExternalReply>) {
    let fixture = Arc::new(FixtureExecutor {
        ready_after_release: Some(final_step),
        ..FixtureExecutor::default()
    });
    let mut spec = recording_plan(2, true);
    spec["budget"]["timeout_secs"] = json!(run_limit.as_secs());
    let (run, hold, _) =
        Run::record_with_held_command(spec, registry(&fixture, &["ok"]), path).await;
    let (outcome, reply) = run
        .drive(async |client| {
            client.custom(61, ("ok", 1), json!("ready"), Some(call_limit));
            fixture.entered.notified().await;
            let started = Instant::now();
            client.command(62, "custom/overlap", 1);
            hold.held.notified().await;

            let just_before = call_limit
                .min(run_limit)
                .checked_sub(Duration::from_millis(1))
                .unwrap();
            tokio::time::advance(just_before).await;
            assert_custom_still_unpublished(&run, client);
            fixture.release.notify_one();
            fixture.result_ready.notified().await;
            assert_eq!(Instant::now() - started, just_before + final_step);
            assert_custom_still_unpublished(&run, client);

            tokio::time::advance(Duration::from_millis(250)).await;
            hold.release.notify_one();
            if run_limit < call_limit {
                return Err(client.take_replies());
            }
            let custom = client.reply(61).await;
            let built_in = client.reply(62).await;
            assert!(built_in.ok, "{built_in:?}");
            assert_eq!(built_in.value["stdout"], "built-in");
            client.finish();
            Ok(custom)
        })
        .await;
    let reply = match reply {
        Ok(reply) => Some(reply),
        Err(mut replies) => {
            assert!(replies.try_recv().is_err(), "run cutoff sent a reply");
            None
        },
    };
    assert_eq!(fixture.seen().first(), Some(&("ok".into(), json!("ready"))));
    run.sync_tape().await;
    (run, outcome, reply)
}

fn ordered_custom_entry(path: &Path) -> Value {
    let mut entries = tape_entries(path);
    assert_eq!(entries.len(), 2, "{entries:?}");
    let index = entries
        .iter()
        .position(|entry| entry["node_id"] == "custom/ok#1")
        .expect("custom tape entry");
    let entry = entries.swap_remove(index);
    assert!(entry["order"].is_array());
    assert!(ReplayTape::load(path, OnMiss::Fail).is_ok());
    entry
}
