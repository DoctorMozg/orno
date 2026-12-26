//! How custom calls share quotas and slots with built-in calls.

use super::*;

async fn accepted_calls(client: &mut Client) -> Vec<Value> {
    client.custom(11, ("overlap", 1), json!("shadow"), None);
    typed_rejection(
        &client.reply(11).await,
        "custom/overlap#1",
        "duplicate_node_id",
    );
    client.command(12, "custom/overlap", 1);
    let command = client.reply(12).await;
    assert!(
        command.ok && command.value["ok"] == true,
        "{:?}",
        command.value
    );
    assert_eq!(command.value["stdout"], "built-in");
    let opaque = opaque_payload();
    client.custom(13, ("ok", 1), opaque.clone(), None);
    let first = client.reply(13).await;
    assert!(first.ok);
    assert_eq!(first.value, opaque);
    client.custom(14, ("ok", 1), json!("different request"), None);
    typed_rejection(&client.reply(14).await, "custom/ok#1", "duplicate_node_id");
    client.custom(15, ("ok", 2), json!(["second"]), None);
    let second = client.reply(15).await;
    assert!(second.ok);
    assert_eq!(second.value, json!({"echo": ["second"]}));
    vec![command.value, first.value, second.value]
}

fn opaque_payload() -> Value {
    json!({
        "opaque_fixture": true,
        "workspace": {"name": "absent", "path": "synthetic"},
        "total_usage": {"input_tokens": 80, "output_tokens": 200, "cost_usd": 3.0}
    })
}

#[tokio::test]
async fn built_in_priority_and_unique_custom_ids_preserve_quota_tape_and_strict_replay() {
    let temp = tempfile::tempdir().expect("recording directory");
    let path = temp.path().join("custom.ndjson");
    let fixture = Arc::new(FixtureExecutor::default());
    let live = Run::record(
        plan(3),
        registry(&fixture, &["overlap", "ok"]),
        Arc::default(),
        &path,
    )
    .await;
    let (recorded_outcome, recorded_replies) = live
        .drive(async |client| {
            let replies = accepted_calls(client).await;
            client.finish();
            replies
        })
        .await;
    assert!(recorded_outcome.ok, "{recorded_outcome:?}");
    assert!(recorded_outcome.failed_nodes.is_empty());
    assert_eq!(
        fixture.seen(),
        [
            ("fixture".into(), json!(["value"])),
            ("ok".into(), opaque_payload()),
            ("ok".into(), json!(["second"])),
        ]
    );
    live.sync_tape().await;
    let frames = assert_recorded_built_in_and_custom_calls(&live, &path, &recorded_replies);

    let no_live_calls = Arc::new(FixtureExecutor::default());
    let mut replay = Run::new(
        plan(3),
        registry(&no_live_calls, &["overlap", "ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    replay.inputs.tape.replay =
        Some(ReplayTape::load(&path, OnMiss::Fail).expect("unique tape ids"));
    let (replayed_outcome, replayed_replies) = replay
        .drive(async |client| {
            let replies = accepted_calls(client).await;
            client.finish();
            replies
        })
        .await;
    assert!(replayed_outcome.ok, "{replayed_outcome:?}");
    assert_eq!(replayed_replies, recorded_replies);
    assert_eq!(replay.node_frames(), frames);
    assert!(no_live_calls.seen().is_empty());
}

fn assert_recorded_built_in_and_custom_calls(
    run: &Run,
    path: &Path,
    replies: &[Value],
) -> Vec<Value> {
    let entries = tape_entries(path);
    let ids = ["custom/overlap#1", "custom/ok#1", "custom/ok#2"];
    assert_eq!(
        entries
            .iter()
            .map(|line| line["node_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ids
    );
    assert_ne!(entries[1]["request_hash"], entries[2]["request_hash"]);
    for (entry, reply) in entries.iter().zip(replies) {
        assert_eq!(entry["result"]["resolved"], *reply);
    }
    assert_eq!(
        entries[1]["usage"],
        json!({"total_tokens": 0, "input_tokens": 0, "output_tokens": 0})
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 6);
    let (pairs, _) = frames.as_chunks::<2>();
    for ((pair, id), kind) in pairs.iter().zip(ids).zip(["cmd", "custom/ok", "custom/ok"]) {
        assert_eq!(pair[0]["type"], "node_started");
        assert_eq!(pair[1]["type"], "node_finished");
        for event in pair {
            assert_eq!(event["node_id"], id);
            assert_eq!(event["node_kind"], kind);
        }
        assert_eq!(pair[1]["ok"], true);
    }
    frames
}

#[tokio::test]
async fn a_custom_and_a_command_use_the_same_quota_before_the_next_call_is_refused() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(2),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig::default(),
    );
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(21, ("ok", 1), json!("first"), None);
            assert!(client.reply(21).await.ok);
            client.command(22, "custom/overlap", 1);
            assert!(client.reply(22).await.ok);
            client.custom(23, ("ok", 2), json!("over quota"), None);
            client
                .events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("queue normal finish");
        })
        .await;
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::CmdCalls
            })
        ),
        "{outcome:?}"
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 4);
    assert!(frames.iter().all(|event| event["node_id"] != "custom/ok#2"));
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("first")),
            ("fixture".into(), json!(["value"]))
        ]
    );
}

#[tokio::test]
async fn custom_nodes_share_the_parallel_slot_and_a_duplicate_never_waits_for_it() {
    let fixture = Arc::new(FixtureExecutor::default());
    let run = Run::new(
        plan(3),
        registry(&fixture, &["ok"]),
        Arc::default(),
        RunnerConfig {
            max_parallel_calls: 1,
            ..RunnerConfig::default()
        },
    );
    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(31, ("ok", 1), json!("wait"), None);
            fixture.entered.notified().await;
            client.command(32, "custom/overlap", 1);
            client.custom(33, ("ok", 2), json!("queued"), None);
            client.custom(34, ("ok", 2), json!("duplicate queued"), None);
            typed_rejection(&client.reply(34).await, "custom/ok#2", "duplicate_node_id");
            client.custom(35, ("ok", 1), json!("duplicate running"), None);
            typed_rejection(&client.reply(35).await, "custom/ok#1", "duplicate_node_id");
            let during = run.node_frames();
            assert_eq!(during.len(), 1);
            assert_eq!(during[0]["node_id"], "custom/ok#1");
            fixture.release.notify_one();
            assert_eq!(client.reply(31).await.value, json!({"echo": "wait"}));
            assert_eq!(client.reply(32).await.value["stdout"], "built-in");
            assert_eq!(client.reply(33).await.value, json!({"echo": "queued"}));
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("ok".into(), json!("wait")),
            ("fixture".into(), json!(["value"])),
            ("ok".into(), json!("queued")),
        ]
    );
    let queued: Vec<_> = run
        .node_frames()
        .into_iter()
        .filter(|event| event["node_id"] == "custom/ok#2")
        .map(|event| event["type"].clone())
        .collect();
    assert_eq!(queued, [json!("node_started"), json!("node_finished")]);
}

#[tokio::test]
async fn declared_agent_has_priority_over_a_colliding_custom_call() {
    let fixture = Arc::new(FixtureExecutor::default());
    let mut registry = registry(&fixture, &["overlapAgent", "ok"]);
    registry.register("agent", fixture.clone());
    let run = Run::new(
        plan_with_colliding_agent(),
        registry,
        Arc::default(),
        RunnerConfig::default(),
    );

    let (outcome, ()) = run
        .drive(async |client| {
            client.custom(36, ("overlapAgent", 1), json!("shadow"), None);
            typed_rejection(
                &client.reply(36).await,
                "custom/overlapAgent#1",
                "duplicate_node_id",
            );
            let agent = HostCall::external(
                fixture_id(37),
                CallRequest {
                    kind: HostKind::Agent,
                    name: "custom/overlapAgent".into(),
                    seq: 1,
                    payload: json!({"prompt": "built-in prompt"}),
                    metadata: CallMetadata::default(),
                },
                client.replies.clone(),
            )
            .expect("external agent");
            client
                .events
                .send(ScriptEvent::Call(agent))
                .expect("submit agent");
            let answer = client.reply(37).await;
            assert!(answer.ok, "{:?}", answer.value);
            assert_eq!(answer.value["text"], "built-in agent");

            client.custom(38, ("ok", 1), json!("remaining quota"), None);
            assert_eq!(
                client.reply(38).await.value,
                json!({"echo": "remaining quota"})
            );
            client.finish();
        })
        .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        fixture.seen(),
        [
            ("agent".into(), json!("built-in prompt")),
            ("ok".into(), json!("remaining quota")),
        ]
    );
    let frames = run.node_frames();
    assert_eq!(frames.len(), 4);
    for event in &frames[..2] {
        assert_eq!(event["node_id"], "custom/overlapAgent#1");
        assert_eq!(event["node_kind"], "agent");
    }
}

fn plan_with_colliding_agent() -> Value {
    let mut spec = plan(1);
    spec["agents"] = json!({"custom/overlapAgent": {
        "model": "fixture",
        "provider": "openai",
        "price": { "input_usd_per_mtok": 1.0, "output_usd_per_mtok": 2.0 },
        "allowed_tools": [],
        "policy": {
            "max_iterations": 1,
            "max_total_tokens": 1,
            "max_tool_calls": 0,
            "max_subagent_depth": 0,
            "allow_mutations": false,
            "allow_network": false
        }
    }});
    spec
}
