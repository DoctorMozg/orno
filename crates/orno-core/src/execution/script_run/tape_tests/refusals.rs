//! Privacy refusals of external calls in a replayed queue.

use super::*;

#[rstest::rstest]
#[case::new_secret_at_cutoff(true, false, "privacy-refusal:71", "privacy_blocked")]
#[case::new_secret_at_start(true, true, "privacy-refusal:71", "privacy_blocked")]
#[case::unchanged_at_cutoff(false, false, "privateFirst#1", "cancelled")]
#[tokio::test]
async fn queued_identity_uses_the_current_matcher(
    #[case] refresh: bool,
    #[case] start_normally: bool,
    #[case] expected_id: &str,
    #[case] expected_failure: &str,
) {
    let dir = tmp();
    let tape = dir.path().join("queued.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = tests::test_recorder(&tape, memory.clone()).await;
    let redactor = Arc::new(Redactor::default());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        recorder.clone(),
        ScriptTape {
            recorder: Some(recorder.clone()),
            replay: None,
        },
        &executor,
        redactor.clone(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "unused").request();
    let call = HostCall::external(fixture_id(71), request, reply_to).expect("external agent");
    let expected_hash = driver.env.identity_refusal_hash(&call);
    assert!(driver.admit(call).is_none());
    if refresh {
        redactor.register(PRIVATE_FIRST);
    }
    if start_normally {
        assert!(driver.start_ready().await.is_none());
        let joined = driver
            .tasks
            .join_next_with_id()
            .await
            .expect("refused task");
        assert!(driver.complete(joined).await.is_none());
        assert!(replies.try_recv().is_ok());
    } else {
        let end = End::Interrupted(InterruptStage::DuringScript);
        driver.cancel_in_flight(&end).await;
        assert_eq!(driver.failed, [expected_id]);
        assert!(replies.try_recv().is_err());
    }
    recorder.finish().await.expect("recording");
    let events = admission_events(&memory);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["node_id"], expected_id);
    assert_eq!(events[1]["node_id"], expected_id);
    assert_eq!(events[1]["failure"]["kind"], expected_failure);
    let calls = entries(&tape);
    assert_eq!(calls[1]["node_id"], expected_id);
    if refresh {
        assert_eq!(calls[1]["request_hash"], expected_hash);
        assert!(!calls[1].to_string().contains(PRIVATE_FIRST));
    }
    if !start_normally {
        assert_eq!(calls[1]["result"], "unsettled");
    }
}

#[rstest::rstest]
#[case::ordered(false)]
#[case::call_blocks(true)]
#[tokio::test]
async fn marked_strict_replay_checks_request_before_call_limit(#[case] call_blocks: bool) {
    let dir = tmp();
    let tape = dir.path().join("admission.ndjson");
    let original = script(
        &spec_json(&budget(2, 30)),
        "await ctx.agent.lens('first'); return await ctx.agent.lens('second');",
    );
    let live = record(
        &original,
        FakeTransport::new(|_| Ok(text_reply("ok"))),
        &tape,
    )
    .await;
    assert!(live.outcome.ok);
    let mut recorded = entries(&tape);
    if call_blocks {
        for entry in &mut recorded {
            entry.as_object_mut().unwrap().remove("order");
        }
        assert_no_drain_line(&recorded);
    }
    recorded.push(json!({"type":"interrupted", "stage":"after_script", "run_started":true}));
    let contents = recorded
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&tape, format!("{contents}\n")).unwrap();

    for (prompt, matches) in [("second", true), ("divergent", false)] {
        let limited = script(
            &spec_json(&budget(1, 30)),
            &format!("await ctx.agent.lens('first'); return await ctx.agent.lens('{prompt}');"),
        );
        let transport = FakeTransport::new(|_| panic!("strict replay must stay offline"));
        let replayed = replay(&limited, transport, &tape, OnMiss::Fail).await;
        assert!(
            match replayed.outcome.error {
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::AgentCalls,
                }) => matches,
                Some(RunFailure::ReplayMiss { .. }) => !matches,
                _ => false,
            },
            "{:?}",
            replayed.outcome,
        );
    }
}

/// The ordinary and the privacy-refusal hash of `call` under the admission plan.
fn admission_hashes(call: &HostCall) -> (String, String) {
    let (runner, inputs) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &Arc::default(),
        Arc::default(),
    );
    hashes_for_call(&runner, &inputs, call)
}

type Replies = tokio::sync::mpsc::UnboundedSender<ExternalReply>;

fn ordinary_call(reply_to: Replies) -> HostCall {
    external_cmd_call(7, 1, "ordinary", reply_to)
}

fn queued_ordinary_call(reply_to: Replies) -> HostCall {
    external_cmd_call(9, 2, "queued-ord", reply_to)
}

fn queued_private_call(reply_to: Replies) -> HostCall {
    external_agent_call(73, PRIVATE_FIRST, 2, "queued-priv", reply_to)
}

#[tokio::test]
async fn a_refusal_with_a_reused_call_id_leaves_the_ordinary_call_replayable() {
    let dir = tmp();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let ordinary = ordinary_call(reply_to.clone());
    let refused = external_agent_call(7, PRIVATE_FIRST, 1, "secret-prompt", reply_to.clone());
    let queued = queued_ordinary_call(reply_to);
    let path = write_timeline(
        dir.path(),
        vec![
            synthetic_simple_call(
                "echo#1",
                &admission_hashes(&ordinary).0,
                settled_echo(),
                None,
                None,
            ),
            cut_off_call("privacy-refusal:7", &admission_hashes(&refused).1, None),
            after_script_marker("echo#2", &admission_hashes(&queued).0),
        ],
    );
    let (runner, inputs) = AdmissionReplay::default().runner(&path, &[("max_cmd_calls", 10)]);
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    for call in [ordinary, refused, queued] {
        events.send(ScriptEvent::Call(call)).unwrap();
    }
    events
        .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
        .unwrap();

    let outcome = runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
        .await;

    assert!(outcome.error.is_none(), "{outcome:?}");
    assert!(replies.try_recv().is_ok(), "ordinary echo#1 must settle");
}

#[tokio::test]
async fn one_request_recorded_as_both_ordinary_and_refused_misses() {
    let dir = tmp();
    let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
    let ordinary = ordinary_call(reply_to.clone());
    let (ordinary_hash, refusal_hash) = admission_hashes(&ordinary);
    assert_ne!(ordinary_hash, refusal_hash);
    let queued_hash = admission_hashes(&queued_ordinary_call(reply_to)).0;
    let path = write_timeline(
        dir.path(),
        vec![
            synthetic_simple_call("echo#1", &ordinary_hash, settled_echo(), None, None),
            cut_off_call("privacy-refusal:7", &refusal_hash, None),
            after_script_marker("echo#2", &queued_hash),
        ],
    );
    let (runner, inputs) = AdmissionReplay::default().runner(&path, &[("max_cmd_calls", 10)]);
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(ordinary)).unwrap();

    let outcome = runner
        .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
        .await;

    assert!(
        matches!(&outcome.error, Some(RunFailure::ReplayMiss { node_id, reason })
            if node_id == "<run>" && reason == ReplayTape::AMBIGUOUS_IDENTITY),
        "{outcome:?}"
    );
}

/// A tape where `echo#1` was cut off while a private call waited in the queue.
fn queued_private_tape(
    dir: &Path,
    order: Option<[u64; 2]>,
    queued_id: &str,
    queued_hash: &str,
) -> PathBuf {
    let (reply_to, _) = tokio::sync::mpsc::unbounded_channel();
    let ordinary_hash = admission_hashes(&ordinary_call(reply_to)).0;
    write_timeline(
        dir,
        vec![
            cut_off_call("echo#1", &ordinary_hash, order.map(Vec::from)),
            after_script_marker(queued_id, queued_hash),
        ],
    )
}

#[rstest::rstest]
#[case::registered_before_the_run(false)]
#[case::registered_after_admission(true)]
#[tokio::test]
async fn a_blocked_identity_cannot_consume_an_ordinary_queue_entry(#[case] late: bool) {
    let dir = tmp();
    let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
    let queued = queued_private_call(reply_to.clone());
    let path = queued_private_tape(
        dir.path(),
        None,
        &format!("{PRIVATE_FIRST}#2"),
        &admission_hashes(&queued).0,
    );
    let replay = AdmissionReplay::default();
    if !late {
        replay.redactor.register(PRIVATE_FIRST);
    }
    let (runner, inputs) = replay.runner(&path, &[("max_cmd_calls", 10), ("max_agent_calls", 10)]);
    let mut driver = Driver::new(&runner, &inputs);
    assert!(driver.admit(ordinary_call(reply_to)).is_none());
    assert!(driver.start_ready().await.is_none());
    assert!(driver.admit(queued).is_none());
    if late {
        replay.redactor.register(PRIVATE_FIRST);
    }

    let end = driver.start_ready().await;

    let Some(End::ReplayMiss(miss)) = end else {
        panic!("a blocked identity must not match the ordinary entry");
    };
    assert!(!miss.node_id.contains(PRIVATE_FIRST), "{:?}", miss.node_id);
    assert!(!miss.reason.contains(PRIVATE_FIRST), "{:?}", miss.reason);
    assert!(
        driver.replay.as_ref().unwrap().next_queued_call().is_some(),
        "a failed match must not consume the entry"
    );
}

/// Admits a private call past the agent limit while a recorded refusal waits in the queue.
async fn refusal_at_the_call_limit(
    order: Option<[u64; 2]>,
    call_id: u32,
    prompt: &str,
    register_secret: bool,
) -> End {
    let dir = tmp();
    let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
    let recorded = queued_private_call(reply_to.clone());
    let path = queued_private_tape(
        dir.path(),
        order,
        "privacy-refusal:73",
        &admission_hashes(&recorded).1,
    );
    let replay = AdmissionReplay::default();
    if register_secret {
        replay.redactor.register(PRIVATE_FIRST);
    }
    let (runner, inputs) = replay.runner(&path, &[("max_cmd_calls", 10), ("max_agent_calls", 1)]);
    let mut driver = Driver::new(&runner, &inputs);
    driver.agent_calls = 1;
    assert!(driver.admit(ordinary_call(reply_to.clone())).is_none());
    assert!(driver.start_ready().await.is_none());

    let end = driver
        .admit(external_agent_call(
            call_id,
            PRIVATE_FIRST,
            2,
            prompt,
            reply_to,
        ))
        .expect("the call limit ends the run");

    assert!(
        driver.replay.as_ref().unwrap().next_queued_call().is_some(),
        "the limit check must not consume the entry"
    );
    end
}

#[rstest::rstest]
#[case::identity_not_registered(false)]
#[case::identity_registered(true)]
#[tokio::test]
async fn the_recorded_refusal_at_the_call_limit_is_a_breach(
    #[case] register_secret: bool,
    #[values(None, Some([0, 1]))] order: Option<[u64; 2]>,
) {
    let end = refusal_at_the_call_limit(order, 73, "queued-priv", register_secret).await;

    assert!(matches!(end, End::Breach(BudgetKind::AgentCalls)));
}

#[rstest::rstest]
#[case::same_id(73, "privacy-refusal:73")]
#[case::other_id(99, "<run>")]
#[tokio::test]
async fn a_changed_refusal_at_the_call_limit_misses_without_naming_the_identity(
    #[case] call_id: u32,
    #[case] expected_node: &str,
    #[values(None, Some([0, 1]))] order: Option<[u64; 2]>,
) {
    let end = refusal_at_the_call_limit(order, call_id, "changed-priv", false).await;

    let End::ReplayMiss(miss) = end else {
        panic!("a changed request must miss");
    };
    assert_eq!(miss.node_id, expected_node);
    assert!(!miss.reason.contains(PRIVATE_FIRST), "{:?}", miss.reason);
}

// U20 external identity replay tests begin
#[rstest::rstest]
#[case::low_id(71)]
#[case::wide_id(u64::from(u32::MAX) + 1)]
#[tokio::test]
async fn u20_strict_replay_recognizes_recorded_external_identity_refusals(#[case] id: u64) {
    let dir = tmp();
    let path = dir.path().join("external-refusal.ndjson");
    let live = Arc::new(InMemorySink::new());
    let recorder = tests::test_recorder(&path, live.clone()).await;
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let live_executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        recorder.clone(),
        ScriptTape {
            recorder: Some(recorder.clone()),
            replay: None,
        },
        &live_executor,
        redactor,
    );
    u20_refused_external_call(id, &runner, inputs).await;
    recorder.finish().await.expect("finish refusal recording");
    let tape = std::fs::read_to_string(&path).expect("read refusal recording");
    assert!(tape.contains(&format!("privacy-refusal:{id}")), "{tape}");
    assert!(
        !tape.contains(PRIVATE_FIRST),
        "private identity appeared in the tape"
    );
    assert_eq!(live_executor.shell_calls.load(Ordering::SeqCst), 0);

    let replayed = Arc::new(InMemorySink::new());
    let replay_executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        replayed.clone(),
        ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("load recorded refusal")),
        },
        &replay_executor,
        Arc::default(),
    );
    u20_refused_external_call(id, &runner, inputs).await;
    assert_eq!(replay_executor.shell_calls.load(Ordering::SeqCst), 0);
    let events = replayed.snapshot();
    let terminal: Vec<_> = events
        .iter()
        .filter_map(|envelope| match &envelope.event {
            Event::NodeFinished {
                node_id,
                ok,
                failure,
                ..
            } => Some((node_id, ok, failure)),
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            terminal.as_slice(),
            [(node_id, false, Some(NodeFailure::PrivacyBlocked))]
                if node_id.as_str() == format!("privacy-refusal:{id}")
        ),
        "{terminal:?}"
    );
    assert_eq!(admission_events(&live), admission_events(&replayed));
}

async fn u20_refused_external_call(id: u64, runner: &ScriptRunner, inputs: ScriptRunInputs) {
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "unused").request();
    let external_id = serde_json::from_value(json!(id)).expect("Rust external ID supports u64");
    let call = HostCall::external_with_settlement(external_id, request, settlements.clone())
        .expect("external privacy fixture")
        .with_immediate_replies(reply_to);
    events.send(ScriptEvent::Call(call)).expect("submit call");
    let executing = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(executing);
    tokio::time::timeout(Duration::from_secs(5), async {
        let reply = tokio::select! {
            outcome = &mut executing => panic!("strict external run ended before reply: {outcome:?}"),
            candidate = candidates.recv() => panic!("unexpected provisional settlement: {}", candidate.is_some()),
            reply = replies.recv() => reply.expect("immediate external reply"),
        };
        assert_eq!(json!(reply.id), id);
        assert!(!reply.ok, "{reply:?}");
        assert_eq!(reply.value["kind"], "privacy_blocked");
        assert_eq!(reply.value["node_id"], format!("privacy-refusal:{id}"));
        events.send(ScriptEvent::Finished(Ok(None))).expect("finish callback");
        let outcome = executing.await;
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(outcome.failed_nodes, [format!("privacy-refusal:{id}")]);
        assert!(replies.try_recv().is_err(), "one reply");
        assert!(candidates.try_recv().is_err(), "zero candidates");
    })
    .await
    .expect("external refusal settles");
}

#[test]
fn u20_pre_admission_rejection_yields_one_eventless_candidate_with_wide_id() {
    let id = u64::from(u32::MAX) + 1;
    let external_id = serde_json::from_value(json!(id)).expect("Rust external ID supports u64");
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let request = AdmissionRequest::command(71, 1, "echo#1").request();
    let call = HostCall::external_with_settlement(external_id, request, settlements)
        .expect("external command");
    call.reject(&json!({"kind":"duplicate_node_id", "node_id":"echo#1"}));
    let rejected = candidates
        .try_recv()
        .expect("eventless rejection candidate");
    assert!(!rejected.has_terminal_event());
    assert!(
        rejected
            .terminal_event(SettlementDisposition::Original)
            .is_none()
    );
    assert!(
        rejected
            .terminal_event(SettlementDisposition::PrivacyBlocked)
            .is_none()
    );
    let reply = rejected.into_reply();
    assert_eq!(json!(reply.id), id);
    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "duplicate_node_id");
    assert!(matches!(
        candidates.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
}
