//! Where an ordered replay stops at a recorded cutoff.

use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "verifies complete-order counterpart and early-mismatch suffix suppression"
)]
async fn ordered_replay_early_mismatch_skips_outstanding_unsettled_cutoff_suffix() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let (probe_runner, probe_inputs) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (dummy_tx, _) = mpsc::unbounded_channel();
    let cutoff_call = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff-agent", dummy_tx.clone());
    let probe_call = external_cmd_call(2, 1, "expected-probe", dummy_tx.clone());
    let q_call = external_cmd_call(3, 2, "queued-tail", dummy_tx.clone());
    let (h_cutoff, _) = hashes_for_call(&probe_runner, &probe_inputs, &cutoff_call);
    let (h_probe, _) = hashes_for_call(&probe_runner, &probe_inputs, &probe_call);
    let (h_queued, _) = hashes_for_call(&probe_runner, &probe_inputs, &q_call);

    let cutoff_usage = CallUsage {
        total_tokens: 5,
        input_tokens: 3,
        output_tokens: 2,
        ..CallUsage::default()
    };
    let cutoff_event = Event::LlmRequestStarted {
        run_id: ADMISSION_RUN.into(),
        node_id: format!("{PRIVATE_FIRST}#1"),
        provider: "fixture".into(),
        model: "fixture".into(),
        prompt_excerpt: "cutoff-agent".into(),
        system_excerpt: None,
        effort: None,
    };
    let resolved = json!({"resolved": {"stdout": "ok\n", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}});
    let cancelled =
        Some(json!({"kind": "cancelled", "reason": "run() returned while the call was in flight"}));
    // Schedule: 0=Start(cutoff), 1=Start(probe), 2=Finish(probe, Resolved), 3=Event(cutoff), 4=Finish(cutoff, Unsettled)
    let path = dir.path().join("ordered-cleanup.ndjson");
    write_tape_entries(
        &[
            synthetic_header(),
            synthetic_simple_call("echo#1", &h_probe, resolved, None, Some(vec![1, 2])),
            synthetic_call_line(SyntheticCallSpec {
                node_id: &format!("{PRIVATE_FIRST}#1"),
                request_hash: &h_cutoff,
                result: json!("unsettled"),
                failure: cancelled,
                usage: cutoff_usage,
                events: vec![cutoff_event],
                order: Some(vec![0, 3, 4]),
            }),
            json!({
                "type": "interrupted",
                "stage": "after_script",
                "run_started": true,
                "queued": [QueuedCall::new("echo#2", h_queued)],
            }),
        ],
        &path,
    );

    // 1. Unchanged complete-order counterpart publishes cutoff event and charges 5 tokens.
    {
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_agent_call(
                1,
                PRIVATE_FIRST,
                1,
                "cutoff-agent",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                2,
                1,
                "expected-probe",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                3,
                2,
                "queued-tail",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert_eq!(
            outcome.failed_nodes,
            [format!("{PRIVATE_FIRST}#1"), "<interrupted>".into()]
        );
        assert!(replies.try_recv().is_ok());
        assert!(
            sink.snapshot()
                .iter()
                .any(|e| matches!(e.event, Event::LlmRequestStarted { .. }))
        );
        let terminal = sink.snapshot().pop().unwrap().event;
        let Event::RunFinished { usage, .. } = terminal else {
            panic!("expected RunFinished");
        };
        assert_eq!(usage.total_tokens, 5);
    }

    // 2. Early mismatch on probe#1 while cutoff's Event+Finish(Unsettled, 5 tokens) remain in suffix.
    {
        let sink = Arc::new(InMemorySink::new());
        let (runner, mut inputs) = admission_runner(
            sink.clone(),
            ScriptTape {
                recorder: None,
                replay: Some(ReplayTape::load(&path, OnMiss::Fail).unwrap()),
            },
            &executor,
            Arc::default(),
        );
        let mut plan = inputs.plan_value.clone();
        plan["budget"]["max_cmd_calls"] = json!(10);
        inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
        inputs.plan_value = plan;
        let (events_tx, incoming) = mpsc::unbounded_channel();
        let (reply_tx, mut replies) = mpsc::unbounded_channel();
        events_tx
            .send(ScriptEvent::Call(external_agent_call(
                1,
                PRIVATE_FIRST,
                1,
                "cutoff-agent",
                reply_tx.clone(),
            )))
            .unwrap();
        events_tx
            .send(ScriptEvent::Call(external_cmd_call(
                2,
                1,
                "divergent-probe",
                reply_tx.clone(),
            )))
            .unwrap();
        let outcome = runner
            .run_with(inputs, |_| Ok(ScriptRun::external(incoming)))
            .await;
        assert!(
            matches!(
                &outcome.error,
                Some(RunFailure::ReplayMiss { node_id, reason })
                    if node_id == "echo#1" && reason == ReplayTape::REQUEST_DIFFERS
            ),
            "{outcome:?}"
        );
        assert!(!outcome.failed_nodes.contains(&"<interrupted>".to_owned()));
        assert!(
            replies.try_recv().is_err(),
            "no speculative reply on mismatch"
        );
        assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
        let events = sink.snapshot();
        assert!(
            !events
                .iter()
                .any(|e| matches!(e.event, Event::LlmRequestStarted { .. })),
            "must not publish outstanding cutoff suffix events on ReplayMiss: {events:?}"
        );
        let Event::RunFinished { usage, .. } = &events.last().unwrap().event else {
            panic!("expected RunFinished");
        };
        assert_eq!(
            usage.total_tokens, 0,
            "must not charge outstanding cutoff suffix usage on ReplayMiss"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CutoffReplay {
    ProbeMismatch,
    QueueMismatch,
    QueueOmitted,
    QueueExact,
    InterleavedPrefix,
    ChannelClosure { ordered: bool },
    Deadline { ordered: bool },
}

#[rstest::rstest]
#[case::during_script(CutoffReplay::ProbeMismatch, Some("during_script"), false, false)]
#[case::after_script_without_fifo(CutoffReplay::ProbeMismatch, Some("after_script"), false, false)]
#[case::unmarked(CutoffReplay::ProbeMismatch, None, false, false)]
#[case::strict_probe(CutoffReplay::ProbeMismatch, Some("after_script"), true, false)]
#[case::strict_queue(CutoffReplay::QueueMismatch, Some("after_script"), true, false)]
#[case::strict_omission(CutoffReplay::QueueOmitted, Some("after_script"), true, false)]
#[case::strict_exact(CutoffReplay::QueueExact, Some("after_script"), true, false)]
#[case::strict_interleaved(CutoffReplay::InterleavedPrefix, Some("after_script"), true, false)]
#[case::ordered_closure(CutoffReplay::ChannelClosure { ordered: true }, Some("after_script"), true, false)]
#[case::ordered_deadline(CutoffReplay::Deadline { ordered: true }, Some("after_script"), true, false)]
#[case::orderless_closure(CutoffReplay::ChannelClosure { ordered: false }, Some("after_script"), true, false)]
#[case::orderless_deadline(CutoffReplay::Deadline { ordered: false }, Some("after_script"), true, false)]
#[case::strict_exact_run_event(CutoffReplay::QueueExact, Some("after_script"), true, true)]
#[case::ordered_deadline_run_event(CutoffReplay::Deadline { ordered: true }, Some("after_script"), true, true)]
#[case::ordered_closure_run_event(CutoffReplay::ChannelClosure { ordered: true }, Some("after_script"), true, true)]
#[case::during_script_run_event(CutoffReplay::ProbeMismatch, Some("during_script"), false, true)]
#[tokio::test]
async fn replay_accounts_for_cutoff_at_the_proved_boundary(
    #[case] scenario: CutoffReplay,
    #[case] stage: Option<&str>,
    #[case] fifo: bool,
    #[case] run_event: bool,
) {
    let dir = tmp();
    let path = dir.path().join("cutoff-boundary.ndjson");
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (reply_tx, mut replies) = tokio::sync::mpsc::unbounded_channel();
    let cutoff = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff", reply_tx.clone());
    let probe = external_cmd_call(2, 1, "probe", reply_tx.clone());
    let external_terminal = matches!(
        scenario,
        CutoffReplay::ChannelClosure { .. } | CutoffReplay::Deadline { .. }
    );
    let ordered = !matches!(
        scenario,
        CutoffReplay::ChannelClosure { ordered: false } | CutoffReplay::Deadline { ordered: false }
    );
    let (queue_tx, mut queue_replies) = tokio::sync::mpsc::unbounded_channel();
    let queued = external_cmd_call(
        3,
        2,
        "queue",
        if external_terminal {
            queue_tx
        } else {
            reply_tx.clone()
        },
    );
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (probe_hash, _) = hashes_for_call(&runner, &inputs, &probe);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let cutoff_id = cutoff.node_id();
    let interleaved = scenario == CutoffReplay::InterleavedPrefix;
    let cutoff_pos = if interleaved { 2 } else { 3 };
    let probe_pos = if interleaved { 3 } else { 2 };
    let mut tape = vec![
        synthetic_header(),
        synthetic_call_line(SyntheticCallSpec {
            node_id: "echo#1",
            request_hash: &probe_hash,
            result: json!({"resolved": {"stdout": "probe", "stderr": "", "exit_code": 0, "signal": null, "timed_out": false, "ok": true}}),
            failure: None,
            usage: CallUsage {
                total_tokens: 2,
                input_tokens: 2,
                ..CallUsage::default()
            },
            events: vec![],
            order: ordered.then_some(vec![1, probe_pos]),
        }),
        synthetic_call_line(SyntheticCallSpec {
            node_id: &cutoff_id,
            request_hash: &cutoff_hash,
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
                node_id: cutoff_id.clone(),
                provider: "fixture".into(),
                model: "fixture".into(),
                prompt_excerpt: "cutoff".into(),
                system_excerpt: None,
                effort: None,
            }],
            // A shutdown event at 3 moves the cutoff's recorded event and finish one later.
            order: ordered.then_some(if run_event {
                vec![0, 4, 5]
            } else {
                vec![0, cutoff_pos, 4]
            }),
        }),
    ];
    if run_event {
        tape.push(json!({
            "type": "run_event", "phase": "drain", "position": 3,
            "event": {"type": "mcp_server_starting", "run_id": ADMISSION_RUN,
                "server": "probe", "transport": "stdio"},
        }));
    }
    if let Some(stage) = stage {
        let queue = fifo.then(|| QueuedCall::new("echo#2", queued_hash));
        tape.push(json!({
            "type": "interrupted", "stage": stage, "run_started": true,
            "queued": queue.into_iter().collect::<Vec<_>>(),
        }));
    }
    write_tape_entries(&tape, &path);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

    if matches!(scenario, CutoffReplay::Deadline { .. }) {
        inputs.plan_value["budget"]["timeout_secs"] = json!(1);
        inputs.spec =
            Arc::new(PipelineSpec::from_plan_value(inputs.plan_value.clone(), &[]).unwrap());
        inputs.started_at = Instant::now();
    }
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(cutoff)).unwrap();
    let probe_miss = scenario == CutoffReplay::ProbeMismatch;
    let probe = if probe_miss {
        external_cmd_call(2, 1, "changed probe", reply_tx.clone())
    } else {
        probe
    };
    events.send(ScriptEvent::Call(probe)).unwrap();
    match scenario {
        CutoffReplay::QueueMismatch => events
            .send(ScriptEvent::Call(external_cmd_call(
                3,
                2,
                "changed queue",
                reply_tx,
            )))
            .unwrap(),
        CutoffReplay::QueueExact
        | CutoffReplay::InterleavedPrefix
        | CutoffReplay::ChannelClosure { .. }
        | CutoffReplay::Deadline { .. } => {
            events.send(ScriptEvent::Call(queued)).unwrap();
        },
        CutoffReplay::ProbeMismatch | CutoffReplay::QueueOmitted => {},
    }
    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(3), async {
        if external_terminal {
            tokio::select! {
                reply = queue_replies.recv() => assert!(reply.is_none(), "FIFO witness must not reply"),
                outcome = &mut run => panic!("run ended before consuming the FIFO: {outcome:?}"),
            }
            assert_eq!(admission_events(&sink).len(), 4, "only the started prefix is public");
        }
        match scenario {
            CutoffReplay::ChannelClosure { .. } => drop(events),
            CutoffReplay::Deadline { .. } => {
                let outcome = run.await;
                drop(events);
                return outcome;
            },
            _ => events.send(ScriptEvent::Finished(Ok(None))).unwrap(),
        }
        run.await
    })
    .await
    .expect("replay must settle at the selected terminal");

    let (interrupted, miss) = match scenario {
        CutoffReplay::ProbeMismatch => (false, Some(("echo#1", ReplayTape::REQUEST_DIFFERS))),
        CutoffReplay::QueueMismatch => (false, Some(("echo#2", ReplayTape::REQUEST_DIFFERS))),
        CutoffReplay::QueueOmitted => (
            false,
            Some((
                "<run>",
                "run() finished before consuming the recorded calls",
            )),
        ),
        CutoffReplay::QueueExact | CutoffReplay::InterleavedPrefix => (true, None),
        CutoffReplay::ChannelClosure { .. } | CutoffReplay::Deadline { .. } => (false, None),
    };
    match (&outcome.error, miss) {
        (
            Some(RunFailure::ReplayMiss { node_id, reason }),
            Some((expected_id, expected_reason)),
        ) => {
            assert_eq!(
                (node_id.as_str(), reason.as_str()),
                (expected_id, expected_reason)
            );
        },
        (Some(RunFailure::Internal { .. }), None)
            if matches!(scenario, CutoffReplay::ChannelClosure { .. }) => {},
        (
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            }),
            None,
        ) if matches!(scenario, CutoffReplay::Deadline { .. }) => {},
        (None, None) if !external_terminal => {},
        _ => panic!("unexpected replay disposition: {outcome:?}"),
    }
    if !probe_miss {
        let reply = replies.try_recv().expect("the settled probe must reply");
        assert_eq!(reply.id, fixture_id(2));
        assert!(reply.ok);
        assert_eq!(reply.value["stdout"], "probe");
    }
    assert!(
        replies.try_recv().is_err(),
        "cutoff, queue and mismatch must not reply"
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);

    let recorded_cutoff = (probe_miss && !fifo) || interrupted;
    let prefix_charge = if probe_miss { 0 } else { 2 };
    let expected_charge = if recorded_cutoff {
        (3 + prefix_charge, 2, 5 + prefix_charge)
    } else {
        (prefix_charge, 0, prefix_charge)
    };
    let observed = sink.snapshot();
    let order: Vec<_> = observed
        .iter()
        .map(|entry| match &entry.event {
            Event::RunStarted { .. } => "run started",
            Event::NodeStarted { node_id, .. } if node_id == &cutoff_id => "cutoff started",
            Event::NodeStarted { node_id, .. } if node_id == "echo#1" => "probe started",
            Event::NodeFinished {
                node_id,
                ok: true,
                failure: None,
                ..
            } if node_id == "echo#1" => "probe finished",
            Event::LlmRequestStarted {
                node_id,
                prompt_excerpt,
                ..
            } if node_id == &cutoff_id && prompt_excerpt == "cutoff" => "cutoff event",
            Event::McpServerStarting { .. } => "run event",
            Event::NodeFinished {
                node_id,
                ok: false,
                failure: Some(NodeFailure::Cancelled { reason }),
                ..
            } if node_id == &cutoff_id => {
                let expected = match scenario {
                    CutoffReplay::ChannelClosure { .. } => "the run failed internally",
                    CutoffReplay::Deadline { .. } => "the run's wall_clock budget was exceeded",
                    _ if recorded_cutoff => "recorded cutoff",
                    _ => "the recording could not answer a call",
                };
                assert_eq!(reason, expected, "cutoff finish provenance");
                "cutoff finished"
            },
            Event::RunFinished {
                usage,
                failed_nodes,
                error,
                ..
            } => {
                assert_eq!(
                    (usage.input_tokens, usage.output_tokens, usage.total_tokens),
                    expected_charge,
                    "terminal usage"
                );
                let mut failed = vec![cutoff_id.clone()];
                if interrupted {
                    failed.push("<interrupted>".into());
                }
                assert_eq!(failed_nodes, &failed);
                assert_eq!(
                    serde_json::to_value(error).unwrap(),
                    serde_json::to_value(&outcome.error).unwrap()
                );
                "run finished"
            },
            event => panic!("unexpected replay publication {event:?}"),
        })
        .collect();
    let mut expected = vec!["run started", "cutoff started"];
    if !probe_miss {
        expected.push("probe started");
        if interleaved {
            expected.push("cutoff event");
        }
        expected.push("probe finished");
    }
    // Only a replay that proved the FIFO cutoff reaches the shutdown event before it.
    if run_event && scenario == CutoffReplay::QueueExact {
        expected.push("run event");
    }
    if recorded_cutoff && !interleaved {
        expected.push("cutoff event");
    }
    expected.extend(["cutoff finished", "run finished"]);
    assert_eq!(order, expected, "exact replay publication order");
}
