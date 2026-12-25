//! Managed replay against the deadlines of a real VM.

use super::*;

fn managed_deadline_inputs(
    path: &Path,
    runner: &ScriptRunner,
    inputs: &mut ScriptRunInputs,
    run: DeadlineRun,
) {
    let (replies, _) = tokio::sync::mpsc::unbounded_channel();
    let prefix = external_cmd_call(1, 1, "prefix", replies.clone());
    let cutoff = external_agent_call(2, PRIVATE_FIRST, 1, "cutoff", replies.clone());
    let mut probe = external_cmd_call(3, 1, "", replies.clone());
    probe.name = "probe".into();
    probe.payload = json!({"args": []});
    let never_sent = external_cmd_call(4, 2, "unsent", replies.clone());
    let queue_seq = if run.blocks_recorded_reply() { 3 } else { 2 };
    let queued = external_cmd_call(5, queue_seq, "queue", replies);
    let hash = |call| hashes_for_call(runner, inputs, call).0;
    let command_result = |value| {
        json!({"resolved": {
            "stdout": value, "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true
        }})
    };
    let mut tape = vec![
        synthetic_header(),
        managed_deadline_prefix(&hash(&prefix), command_result("prefix")),
    ];
    let (probe_finish, cutoff_event) = if run.blocks_recorded_reply() {
        (5, 7)
    } else {
        (4, 5)
    };
    tape.push(synthetic_simple_call(
        "probe#1",
        &hash(&probe),
        command_result("probe"),
        None,
        Some(vec![3, probe_finish]),
    ));
    if run.blocks_recorded_reply() {
        tape.push(synthetic_simple_call(
            "echo#2",
            &hash(&never_sent),
            command_result("unsent"),
            None,
            Some(vec![4, 6]),
        ));
    }
    tape.push(managed_deadline_cutoff(
        &cutoff.node_id(),
        &hash(&cutoff),
        cutoff_event,
    ));
    tape.push(json!({
        "type": "interrupted", "stage": "after_script",
        "run_started": run != DeadlineRun::Insufficient,
        "queued": [QueuedCall::new(&queued.node_id(), hash(&queued))],
    }));
    write_tape_entries(&tape, path);
    inputs.tape.replay = Some(ReplayTape::load(path, OnMiss::Fail).unwrap());
}

fn managed_deadline_prefix(request_hash: &str, result: Value) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id: "echo#1",
        request_hash,
        result,
        failure: None,
        usage: CallUsage {
            total_tokens: 3,
            input_tokens: 2,
            output_tokens: 1,
            ..CallUsage::default()
        },
        events: Vec::new(),
        order: Some(vec![0, 1]),
    })
}

fn managed_deadline_cutoff(cutoff_id: &str, cutoff_hash: &str, cutoff_event: u64) -> Value {
    synthetic_call_line(SyntheticCallSpec {
        node_id: cutoff_id,
        request_hash: cutoff_hash,
        result: json!("unsettled"),
        failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
        usage: CallUsage {
            total_tokens: 5,
            input_tokens: 3,
            output_tokens: 2,
            ..CallUsage::default()
        },
        events: vec![Event::LlmRequestStarted {
            run_id: ADMISSION_RUN.into(),
            node_id: cutoff_id.into(),
            provider: "fixture".into(),
            model: "fixture".into(),
            prompt_excerpt: "cutoff".into(),
            system_excerpt: None,
            effort: None,
        }],
        order: Some(vec![2, cutoff_event, cutoff_event + 1]),
    })
}

#[rstest::rstest]
#[case::host_timer(DeadlineRun::AwaitProbe, DeadlineWinner::Driver, false)]
#[case::separate_timer(DeadlineRun::AwaitSeparate, DeadlineWinner::Driver, false)]
#[case::host_watchdog(DeadlineRun::AwaitProbe, DeadlineWinner::Watchdog, false)]
#[case::separate_watchdog(DeadlineRun::AwaitSeparate, DeadlineWinner::Watchdog, false)]
#[case::spin_timer(DeadlineRun::Spin, DeadlineWinner::Driver, false)]
#[case::spin_watchdog(DeadlineRun::Spin, DeadlineWinner::Watchdog, false)]
#[case::call_in_transit(DeadlineRun::CallInTransit, DeadlineWinner::Driver, false)]
#[case::reply_in_transit(DeadlineRun::ReplyInTransit, DeadlineWinner::Watchdog, false)]
#[case::reply_to_run_to_wait(DeadlineRun::ReplyThenWait, DeadlineWinner::Watchdog, false)]
#[case::cancel_timer(DeadlineRun::AwaitProbe, DeadlineWinner::Driver, true)]
#[case::cancel_watchdog(DeadlineRun::AwaitProbe, DeadlineWinner::Watchdog, true)]
#[case::before_deadline(DeadlineRun::Exact, DeadlineWinner::Driver, false)]
#[case::omitted_fifo(DeadlineRun::Omitted, DeadlineWinner::Driver, false)]
#[case::definite_mismatch(DeadlineRun::Mismatch, DeadlineWinner::Driver, false)]
#[case::insufficient_timeline(DeadlineRun::Insufficient, DeadlineWinner::Driver, false)]
#[tokio::test]
async fn managed_replay_arbitrates_real_vm_deadlines(
    #[case] run: DeadlineRun,
    #[case] source: DeadlineWinner,
    #[case] cancel_on_deadline: bool,
) {
    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (mut runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let plan = &mut inputs.plan_value;
    plan["budget"]["timeout_secs"] = json!(2);
    plan["budget"]["max_cmd_calls"] = json!(6);
    plan["commands"]["probe"] = plan["commands"]["echo"].clone();
    let body = format!(
        "await ctx.cmd.echo(['prefix']); void ctx.agent.{PRIVATE_FIRST}('cutoff'); {}",
        run.body()
    );
    let fixture = script(plan, &body);
    inputs.spec = Arc::new(fixture.spec.clone());
    managed_deadline_inputs(
        &dir.path().join("deadline.ndjson"),
        &runner,
        &mut inputs,
        run,
    );

    let (cancel_handle, cancel_signal) = crate::agent::cancel_pair();
    let probe = Arc::new(DeadlineProbe {
        run,
        source,
        cancel_at_deadline: cancel_on_deadline.then_some(cancel_handle),
        trace: std::sync::Mutex::new(DeadlineTrace::default()),
    });
    runner.observer = probe.clone();
    inputs.started_at = Instant::now();
    let (outcome, cancelled) = tokio::time::timeout(
        Duration::from_secs(5),
        runner.run_replay(&fixture.vm, inputs, &cancel_signal),
    )
    .await
    .expect("managed VM replay did not reach a terminal under the fixture bound");

    let control = matches!(
        run,
        DeadlineRun::Exact
            | DeadlineRun::Omitted
            | DeadlineRun::Mismatch
            | DeadlineRun::Insufficient
    );
    let insufficient = run == DeadlineRun::Insufficient;
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let queue_seen = matches!(
        run,
        DeadlineRun::ReplyThenWait | DeadlineRun::Exact | DeadlineRun::Mismatch
    );
    let reply_delivered = queue_seen || run == DeadlineRun::Omitted;
    let trace = probe.trace.lock().unwrap();
    let mut calls = Vec::new();
    let mut sent = Vec::new();
    if !insufficient {
        calls.extend(["echo#1", &cutoff_id, "probe#1"]);
        sent.push("echo#1");
        if queue_seen {
            calls.push("echo#2");
        }
        if reply_delivered {
            sent.push("probe#1");
        }
        assert_eq!(
            trace.probe_args,
            [json!([])],
            "same original native probe request"
        );
    }
    assert_eq!(
        trace.calls, calls,
        "observed VM requests through the cutoff"
    );
    assert_eq!(
        trace.sent_replies, sent,
        "only the proved replies reached delivery"
    );
    assert_eq!(trace.staged_call, run == DeadlineRun::CallInTransit);
    if run == DeadlineRun::ReplyInTransit {
        let (call, value) = trace
            .held_reply
            .as_ref()
            .expect("outgoing reply retained before VM send");
        assert_eq!(call.node_id(), "probe#1");
        assert_eq!(value["stdout"], "probe");
    } else {
        assert!(trace.held_reply.is_none());
    }
    assert_eq!(
        trace.candidates,
        if control { vec![] } else { vec![source] },
        "actual ready deadline source"
    );
    let selected = if cancel_on_deadline {
        DeadlineWinner::Cancel
    } else {
        source
    };
    assert_eq!(
        trace.selected,
        if control { vec![] } else { vec![selected] },
        "accepted deadline or cancellation"
    );
    assert_eq!(cancelled, cancel_on_deadline);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);

    match run {
        DeadlineRun::Exact => assert!(outcome.error.is_none(), "{outcome:?}"),
        DeadlineRun::Omitted | DeadlineRun::Mismatch | DeadlineRun::Insufficient => {
            let expected = match run {
                DeadlineRun::Omitted => (
                    "<run>",
                    "run() finished before consuming the recorded calls",
                ),
                DeadlineRun::Mismatch => ("echo#2", ReplayTape::REQUEST_DIFFERS),
                DeadlineRun::Insufficient => ("<run>", ReplayTape::INSUFFICIENT_TIMELINE),
                _ => unreachable!(),
            };
            let Some(RunFailure::ReplayMiss { node_id, reason }) = &outcome.error else {
                panic!("definite replay miss was overwritten: {outcome:?}");
            };
            assert_eq!((node_id.as_str(), reason.as_str()), expected);
        },
        _ if cancel_on_deadline => assert!(outcome.error.is_none(), "{outcome:?}"),
        _ => assert!(
            matches!(
                outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "a real VM replay deadline must keep its wall-clock terminal: {outcome:?}"
        ),
    }
    drop(trace);
    assert_managed_deadline_events(&sink, run, cancel_on_deadline, &outcome);
}

fn assert_managed_deadline_events(
    sink: &InMemorySink,
    run: DeadlineRun,
    cancelled: bool,
    outcome: &ScriptRunOutcome,
) {
    let exact = run == DeadlineRun::Exact;
    let expected_reason = if exact {
        "recorded cutoff".to_owned()
    } else if cancelled {
        End::Interrupted(InterruptStage::DuringScript).reason()
    } else if matches!(outcome.error, Some(RunFailure::ReplayMiss { .. })) {
        "the recording could not answer a call".to_owned()
    } else {
        End::Breach(BudgetKind::WallClock).reason()
    };
    let events = sink.snapshot();
    let order: Vec<_> = events
        .iter()
        .map(|entry| match &entry.event {
            Event::RunStarted { .. } => "run started".into(),
            Event::NodeStarted { node_id, .. } => format!("start {node_id}"),
            Event::NodeFinished {
                node_id,
                ok: true,
                failure: None,
                ..
            } => format!("ok {node_id}"),
            Event::NodeFinished {
                node_id,
                ok: false,
                failure: Some(NodeFailure::Cancelled { reason }),
                ..
            } => {
                assert_eq!(
                    reason, &expected_reason,
                    "cleanup disposition for {node_id}"
                );
                format!("cancel {node_id}")
            },
            Event::LlmRequestStarted {
                node_id,
                prompt_excerpt,
                ..
            } if prompt_excerpt == "cutoff" => {
                format!("event {node_id}")
            },
            event @ Event::RunFinished { .. } => {
                assert_managed_deadline_terminal(event, run, cancelled, outcome);
                "run finished".into()
            },
            event => panic!("unexpected VM replay publication {event:?}"),
        })
        .collect();
    assert_eq!(
        order,
        expected_managed_deadline_events(run),
        "exact committed prefix and paired cleanup"
    );
}

fn expected_managed_deadline_events(run: DeadlineRun) -> Vec<String> {
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let mut expected = vec!["run started".to_owned()];
    if run != DeadlineRun::Insufficient {
        expected.extend([
            "start echo#1".into(),
            "ok echo#1".into(),
            format!("start {cutoff_id}"),
        ]);
        if run != DeadlineRun::CallInTransit {
            expected.push("start probe#1".into());
            let probe_finish = if run.blocks_recorded_reply() {
                "cancel probe#1"
            } else {
                "ok probe#1"
            };
            expected.push(probe_finish.into());
        }
        if run == DeadlineRun::Exact {
            expected.push(format!("event {cutoff_id}"));
        }
        expected.push(format!("cancel {cutoff_id}"));
    }
    expected.push("run finished".into());
    expected
}

fn assert_managed_deadline_terminal(
    event: &Event,
    run: DeadlineRun,
    cancelled: bool,
    outcome: &ScriptRunOutcome,
) {
    let Event::RunFinished {
        usage,
        failed_nodes,
        error,
        ..
    } = event
    else {
        panic!("expected the run terminal");
    };
    let expected_usage = match run {
        DeadlineRun::Insufficient => (0, 0, 0),
        DeadlineRun::Exact => (5, 3, 8),
        _ => (2, 1, 3),
    };
    assert_eq!(
        (usage.input_tokens, usage.output_tokens, usage.total_tokens),
        expected_usage
    );
    let mut failed = Vec::new();
    if run.blocks_recorded_reply() && run != DeadlineRun::CallInTransit {
        failed.push("probe#1".to_owned());
    }
    if run != DeadlineRun::Insufficient {
        failed.push(format!("{PRIVATE_FIRST}#1"));
    }
    if run == DeadlineRun::Exact || cancelled {
        failed.push("<interrupted>".into());
    }
    assert_eq!(failed_nodes, &failed);
    assert_eq!(json!(error), json!(outcome.error));
}
