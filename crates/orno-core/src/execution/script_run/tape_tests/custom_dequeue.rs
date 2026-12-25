//! Custom calls refused or timed out as they leave the queue.

use super::*;

#[rstest::rstest]
#[case::external_at_deadline(false, true, true)]
#[case::go_live_at_deadline(true, true, true)]
#[case::before_deadline(false, false, true)]
#[case::go_live_before_deadline(true, false, true)]
#[case::refusal_id_available_at_deadline(false, true, false)]
#[tokio::test]
async fn custom_dequeue_preserves_admission_rejection_at_deadline(
    #[case] go_live: bool,
    #[case] due: bool,
    #[case] duplicate: bool,
) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs, executor) = custom_dequeue_runner(sink.clone());
    let (next_tx, mut next_reply) = mpsc::unbounded_channel();
    let next = external_cmd_call(82, 2, "successor", next_tx);
    if go_live {
        inputs.tape.replay = Some(custom_dequeue_resume(&dir, &runner, &inputs, &next));
    }
    let mut driver = Driver::new(&runner, &inputs);
    let (first_tx, mut first_rx) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    assert!(
        driver
            .admit(HostCall::external(fixture_id(71), first.request(), first_tx.clone()).unwrap())
            .is_none()
    );
    finish_admission_call(&mut driver).await;
    first.assert_reply(&first_rx.try_recv().unwrap(), false);

    let hold = executor.shell_hold.as_ref().unwrap();
    assert!(
        driver
            .admit(external_cmd_call(81, 1, "held", first_tx))
            .is_none()
    );
    assert!(driver.start_ready().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), hold.entered.notified())
        .await
        .unwrap();

    let id = if duplicate { 71 } else { 72 };
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    let call = custom_dequeue_call(id, reply_tx);
    let requested = call.node_id();
    assert!(driver.admit(call).is_none());
    if duplicate {
        assert!(driver.admit(next).is_none());
    }
    assert_eq!(
        driver.admissions.pending.by_id.len(),
        1 + usize::from(duplicate)
    );
    assert_eq!(
        driver.admissions.claims.claimed.get(&requested),
        Some(&false)
    );
    assert_eq!(driver.limits.cmd_calls, 2 + u32::from(duplicate));
    runner.redactor.register(PRIVATE_SECOND);
    hold.release.notify_one();
    let complete = tokio::time::timeout(
        Duration::from_secs(2),
        driver.running.tasks.join_next_with_id(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(driver.complete(complete).await.is_none());
    assert!(first_rx.try_recv().unwrap().ok);

    let before = admission_events(&sink);
    let (events, incoming) = mpsc::unbounded_channel();
    if due {
        driver.deadline_at = Instant::now();
    }
    let finish = async {
        if !due {
            hold.entered.notified().await;
            hold.release.notify_one();
            assert!(next_reply.recv().await.unwrap().ok);
            events.send(ScriptEvent::Finished(Ok(None))).unwrap();
        }
    };
    let end = tokio::time::timeout(Duration::from_secs(2), async {
        let (end, ()) = tokio::join!(
            driver.drive(|_| Ok(ScriptRun::external(incoming)), &inputs, None),
            finish,
        );
        end
    })
    .await
    .unwrap();
    if duplicate {
        assert_custom_dequeue_duplicate(&mut replies);
        assert_eq!(
            driver.limits.cmd_calls, 2,
            "refund the pending admission once"
        );
        assert!(!driver.admissions.claims.claimed.contains_key(&requested));
        assert!(
            driver
                .admissions
                .claims
                .claimed
                .contains_key("privacy-refusal:71")
        );
    } else {
        assert_eq!(driver.limits.cmd_calls, 2);
    }
    assert!(matches!(
        replies.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    let after = admission_events(&sink);
    if due {
        assert!(matches!(end, End::Breach(BudgetKind::WallClock)));
        assert_eq!(
            after, before,
            "neither queued call may start at the deadline"
        );
        assert_eq!(
            driver.admissions.pending.by_id.len(),
            usize::from(duplicate)
        );
        assert!(next_reply.try_recv().is_err());
    } else {
        assert!(matches!(end, End::Script(Ok(None), _)));
        assert!(driver.admissions.pending.is_empty());
        let [started, finished] = &after[before.len()..] else {
            panic!("expected one successor lifecycle pair: {after:?}");
        };
        assert_eq!(started["type"], "node_started");
        assert_eq!(started["node_id"], "echo#2");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(finished["node_id"], "echo#2");
        assert_eq!(finished["ok"], true);
    }
    assert!(driver.running.tasks.is_empty() && driver.running.active.is_empty());
    assert_eq!(
        executor.shell_calls.load(Ordering::SeqCst),
        if due { 1 } else { 2 }
    );
    assert_eq!(run_usage(&driver.budget, false).total_tokens, 0);
    if let Some(replay) = &driver.replay {
        assert_eq!(replay.unused(), 1, "the recorded successor stays unused");
    }
}

fn custom_dequeue_runner(
    sink: Arc<dyn EventSink>,
) -> (ScriptRunner, ScriptRunInputs, Arc<AdmissionExecutor>) {
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let executor = Arc::new(AdmissionExecutor {
        shell_hold: Some(ShellHold::default()),
        ..AdmissionExecutor::default()
    });
    let (mut runner, mut inputs) =
        admission_runner(sink, ScriptTape::default(), &executor, redactor);
    Arc::get_mut(&mut runner.registry)
        .unwrap()
        .register_custom(PRIVATE_SECOND, executor.clone())
        .unwrap();
    inputs.plan_value["budget"]["max_cmd_calls"] = json!(3);
    inputs.spec = Arc::new(PipelineSpec::from_plan_value(inputs.plan_value.clone(), &[]).unwrap());
    (runner, inputs, executor)
}

fn custom_dequeue_call(
    id: u32,
    reply_tx: tokio::sync::mpsc::UnboundedSender<ExternalReply>,
) -> HostCall {
    HostCall::external_custom(
        fixture_id(id),
        crate::node::CustomNodeRequest {
            name: PRIVATE_SECOND.into(),
            payload: json!("input"),
        },
        1,
        None,
        reply_tx,
    )
    .unwrap()
}

fn custom_dequeue_resume(
    dir: &tempfile::TempDir,
    runner: &ScriptRunner,
    inputs: &ScriptRunInputs,
    next: &HostCall,
) -> ReplayTape {
    let (hash, _) = hashes_for_call(runner, inputs, next);
    let successor = synthetic_call_line(SyntheticCallSpec {
        node_id: "echo#2",
        request_hash: &hash,
        result: json!({"resolved": "recorded successor"}),
        failure: None,
        usage: CallUsage {
            input_tokens: 7,
            total_tokens: 7,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order: None,
    });
    let path = dir.path().join("go-live.ndjson");
    write_tape_entries(&[synthetic_header(), successor], &path);
    ReplayTape::load(&path, OnMiss::GoLive).unwrap()
}

fn assert_custom_dequeue_duplicate(
    replies: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
) {
    let reply = replies
        .try_recv()
        .expect("dequeue sends a direct duplicate rejection");
    assert_eq!(reply.id, fixture_id(71));
    assert!(!reply.ok);
    assert_eq!(reply.value["kind"], "duplicate_node_id");
    assert_eq!(reply.value["node_id"], "privacy-refusal:71");
}

#[rstest::rstest]
#[case::external(false)]
#[case::go_live(true)]
#[tokio::test(start_paused = true)]
async fn custom_dequeue_deadline_emits_one_wall_clock_terminal(#[case] go_live: bool) {
    use tokio::sync::mpsc;

    let sink = Arc::new(HoldingSink::before(
        |event| matches!(event, Event::NodeFinished { node_id, .. } if node_id == "echo#1"),
    ));
    let (runner, mut inputs, executor) = custom_dequeue_runner(sink.clone());
    let (send, incoming) = mpsc::unbounded_channel();
    let (tx, mut replies) = mpsc::unbounded_channel();
    let (duplicate_tx, mut duplicate_replies) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let next = external_cmd_call(82, 2, "successor", tx.clone());
    if go_live {
        inputs.tape.replay = Some(custom_dequeue_resume(&tmp(), &runner, &inputs, &next));
    }
    let deadline = inputs.started_at + Duration::from_secs(inputs.spec.budget.timeout_secs);
    let hold = executor.shell_hold.as_ref().unwrap();
    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let caller = async {
        let submit = |call| send.send(ScriptEvent::Call(call)).unwrap();
        submit(HostCall::external(fixture_id(71), first.request(), tx.clone()).unwrap());
        first.assert_reply(&replies.recv().await.unwrap(), false);
        submit(external_cmd_call(81, 1, "held", tx.clone()));
        hold.entered.notified().await;
        submit(custom_dequeue_call(71, duplicate_tx));
        submit(next);
        // This later rejection proves both queued calls reached admission.
        submit(external_cmd_call(83, 1, "barrier", tx.clone()));
        let barrier = replies.recv().await.unwrap();
        assert_eq!(barrier.id, fixture_id(83));
        assert_eq!(barrier.value["kind"], "duplicate_node_id");
        runner.redactor.register(PRIVATE_SECOND);
        hold.release.notify_one();
        sink.entered.notified().await;
        assert!(Instant::now() < deadline);
        tokio::time::advance(deadline - Instant::now()).await;
        sink.release.notify_one();
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(25), async { tokio::join!(run, caller) })
            .await
            .expect("callback and deadline both settle");
    assert_custom_dequeue_duplicate(&mut duplicate_replies);
    assert!(duplicate_replies.try_recv().is_err());
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    let frames = sink.events.snapshot();
    let terminals: Vec<_> = frames
        .iter()
        .filter(|frame| matches!(frame.event, Event::RunFinished { .. }))
        .collect();
    let [terminal] = terminals.as_slice() else {
        panic!("expected one run terminal: {frames:?}");
    };
    assert!(matches!(&terminal.event, Event::RunFinished {
        ok: false, error: Some(RunFailure::BudgetExceeded { budget_kind: BudgetKind::WallClock }),
        usage, ..
    } if usage.total_tokens == 0));
    assert_eq!(
        frames.len(),
        6,
        "neither queued call may start at the deadline: {frames:?}"
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 1);
    assert!(replies.try_recv().unwrap().ok, "held shell completed");
    assert!(replies.try_recv().is_err(), "successor did not reply");
}
