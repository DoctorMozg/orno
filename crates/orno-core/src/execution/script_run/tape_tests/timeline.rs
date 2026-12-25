//! Classification of the recorded order of calls cut off after the script.

use super::*;

#[rstest::rstest]
#[case::ordered_not_started(true, false)]
#[case::orderless_not_started(false, false)]
#[case::ordered_started(true, true)]
#[case::orderless_started(false, true)]
#[tokio::test]
async fn after_script_fifo_requires_run_started(#[case] ordered: bool, #[case] run_started: bool) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (incoming_tx, incoming) = mpsc::unbounded_channel();
    let (reply_tx, mut replies) = mpsc::unbounded_channel();
    let probe = external_cmd_call(1, 1, "probe", reply_tx.clone());
    let cutoff = external_agent_call(2, PRIVATE_FIRST, 1, "cutoff", reply_tx.clone());
    let queued = external_cmd_call(3, 2, "queued", reply_tx);
    let (probe_hash, _) = hashes_for_call(&runner, &inputs, &probe);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let cutoff_id = format!("{PRIVATE_FIRST}#1");
    let path = dir.path().join("after-script.ndjson");
    write_tape_entries(
        &[
            synthetic_header(),
            synthetic_simple_call(
                "echo#1",
                &probe_hash,
                json!({"resolved": {"stdout": "ok", "stderr": "", "exit_code": 0,
                    "signal": null, "timed_out": false, "ok": true}}),
                None,
                ordered.then(|| vec![0, 2]),
            ),
            synthetic_call_line(SyntheticCallSpec {
                node_id: &cutoff_id,
                request_hash: &cutoff_hash,
                result: json!("unsettled"),
                failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                usage: CallUsage {
                    total_tokens: 5,
                    input_tokens: 3,
                    ..CallUsage::default()
                },
                events: vec![],
                order: ordered.then(|| vec![1, 3]),
            }),
            json!({
                "type": "interrupted",
                "stage": "after_script",
                "run_started": run_started,
                "queued": [QueuedCall::new("echo#2", queued_hash)],
            }),
        ],
        &path,
    );
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).expect("both flags decode"));
    for call in [probe, cutoff, queued] {
        incoming_tx.send(ScriptEvent::Call(call)).unwrap();
    }
    incoming_tx
        .send(ScriptEvent::Finished(Ok(Some(json!("done")))))
        .unwrap();

    let dispatches = AtomicUsize::new(0);
    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with(inputs, |_| {
            dispatches.fetch_add(1, Ordering::SeqCst);
            Ok(ScriptRun::external(incoming))
        }),
    )
    .await
    .expect("classification and recorded settlement finish before the 20s run deadline");
    let observed = sink.snapshot();
    let terminal = &observed.last().unwrap().event;
    let Event::RunFinished { usage, .. } = terminal else {
        panic!("expected RunFinished, got {terminal:?}");
    };
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
    if run_started {
        assert_eq!(dispatches.load(Ordering::SeqCst), 1);
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert_eq!(outcome.failed_nodes, [cutoff_id, "<interrupted>".into()]);
        assert_eq!(usage.total_tokens, 5);
        assert!(replies.try_recv().expect("recorded probe reply").ok);
    } else {
        assert_eq!(
            dispatches.load(Ordering::SeqCst),
            0,
            "an AfterScript FIFO without a recorded run start must fail before dispatch"
        );
        assert!(
            matches!(
                &outcome.error,
                Some(RunFailure::ReplayMiss { node_id, reason })
                    if node_id == "<run>" && reason == ReplayTape::INSUFFICIENT_TIMELINE
            ),
            "{outcome:?}"
        );
        assert_eq!(usage.total_tokens, 0);
        assert!(matches!(
            observed
                .iter()
                .map(|entry| &entry.event)
                .collect::<Vec<_>>()
                .as_slice(),
            [
                Event::RunStarted { .. },
                Event::RunFinished {
                    error: Some(RunFailure::ReplayMiss { .. }),
                    ..
                }
            ]
        ));
    }
    assert!(
        replies.try_recv().is_err(),
        "replay sent an unexpected reply"
    );
}

/// Four `echo` calls, `echo#1` to `echo#4`, and the tape lines that record them.
struct EchoTimeline {
    hashes: [String; 4],
}

impl EchoTimeline {
    fn new() -> Self {
        let (runner, inputs) = admission_runner(
            Arc::new(InMemorySink::new()),
            ScriptTape::default(),
            &Arc::default(),
            Arc::default(),
        );
        let (reply_to, _) = tokio::sync::mpsc::unbounded_channel();
        Self {
            hashes: [1, 2, 3, 4]
                .map(|n| hashes_for_call(&runner, &inputs, &Self::call(n, reply_to.clone())).0),
        }
    }

    fn call(n: u32, reply_to: tokio::sync::mpsc::UnboundedSender<ExternalReply>) -> HostCall {
        external_cmd_call(n, n, &format!("call {n}"), reply_to)
    }

    fn hash(&self, n: usize) -> &str {
        &self.hashes[n - 1]
    }

    fn settled(&self, n: usize, order: Option<[u64; 2]>) -> Value {
        let order = order.map(Vec::from);
        synthetic_simple_call(
            &format!("echo#{n}"),
            self.hash(n),
            settled_echo(),
            None,
            order,
        )
    }

    fn cut_off(&self, n: usize, order: Option<[u64; 2]>) -> Value {
        cut_off_call(&format!("echo#{n}"), self.hash(n), order.map(Vec::from))
    }

    fn over_budget(&self, n: usize) -> Value {
        synthetic_simple_call(
            &format!("echo#{n}"),
            self.hash(n),
            json!({"budget_exceeded": {"budget_kind": "tokens"}}),
            None,
            None,
        )
    }

    fn queued(&self, n: usize) -> Value {
        after_script_marker(&format!("echo#{n}"), self.hash(n))
    }
}

#[test]
fn a_missing_timeline_position_is_refused_at_load() {
    let dir = tmp();
    let echo = EchoTimeline::new();
    let path = write_timeline(
        dir.path(),
        vec![
            echo.settled(1, Some([0, 1])),
            echo.cut_off(2, Some([3, 4])),
            echo.queued(4),
        ],
    );

    let err = ReplayTape::load(&path, OnMiss::Fail).expect_err("a gap is refused");

    assert!(err.to_string().contains("position 2 is missing"), "{err}");
}

#[rstest::rstest]
#[case::order_on_some_calls_only(|echo: &EchoTimeline| vec![
    echo.settled(1, Some([0, 1])),
    echo.cut_off(2, None),
    echo.queued(4),
])]
#[case::position_repeated_within_a_call(|echo: &EchoTimeline| vec![
    echo.cut_off(1, Some([0, 0])),
    echo.queued(2),
])]
#[case::position_shared_by_two_calls(|echo: &EchoTimeline| vec![
    echo.settled(1, Some([0, 1])),
    echo.cut_off(2, Some([0, 2])),
    echo.queued(4),
])]
#[case::lines_disagree_with_finish_positions(|echo: &EchoTimeline| vec![
    echo.cut_off(1, Some([0, 3])),
    echo.cut_off(2, Some([1, 2])),
    echo.queued(4),
])]
#[case::marker_before_a_call(|echo: &EchoTimeline| vec![
    echo.queued(2),
    echo.cut_off(1, Some([0, 1])),
])]
#[case::queue_without_a_cut_off_call(|echo: &EchoTimeline| vec![
    echo.settled(1, Some([0, 1])),
    echo.queued(2),
])]
#[case::orderless_budget_breach(|echo: &EchoTimeline| vec![
    echo.over_budget(1),
    echo.cut_off(2, None),
    echo.queued(4),
])]
#[case::orderless_reply_after_a_cut_off_call(|echo: &EchoTimeline| vec![
    echo.cut_off(1, None),
    echo.settled(2, None),
    echo.queued(4),
])]
#[case::start_after_a_cut_off_finish(|echo: &EchoTimeline| vec![
    echo.cut_off(1, Some([0, 1])),
    echo.cut_off(2, Some([2, 3])),
    echo.queued(4),
])]
#[tokio::test]
async fn an_invalid_after_script_timeline_misses_before_any_call(
    #[case] lines: fn(&EchoTimeline) -> Vec<Value>,
) {
    let dir = tmp();
    let path = write_timeline(dir.path(), lines(&EchoTimeline::new()));
    let replay = AdmissionReplay::default();
    let (runner, inputs) = replay.runner(&path, &[("timeout_secs", 30), ("max_cmd_calls", 10)]);
    // The host stays connected and silent, so only the classification can end the run this soon.
    let (_events, incoming) = tokio::sync::mpsc::unbounded_channel();

    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("the tape is refused without waiting for the run deadline");

    assert!(
        matches!(
            &outcome.error,
            Some(RunFailure::ReplayMiss { node_id, reason })
                if node_id == "<run>" && reason == ReplayTape::INSUFFICIENT_TIMELINE
        ),
        "{outcome:?}"
    );
    assert_eq!(replay.executor.shell_calls.load(Ordering::SeqCst), 0);
    let events = replay.sink.snapshot();
    assert!(
        !events
            .iter()
            .any(|e| matches!(e.event, Event::NodeStarted { .. })),
        "{events:?}"
    );
}

#[tokio::test]
async fn an_orderless_tape_with_one_reply_keeps_the_recorded_cutoff_order() {
    let dir = tmp();
    let echo = EchoTimeline::new();
    let path = write_timeline(
        dir.path(),
        vec![
            echo.settled(1, None),
            echo.cut_off(3, None),
            echo.cut_off(2, None),
            echo.queued(4),
        ],
    );
    let (runner, inputs) = AdmissionReplay::default().runner(&path, &[("max_cmd_calls", 10)]);
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, mut replies) = tokio::sync::mpsc::unbounded_channel();
    for n in 1..=4 {
        let call = EchoTimeline::call(n, reply_to.clone());
        events.send(ScriptEvent::Call(call)).unwrap();
    }
    events
        .send(ScriptEvent::Finished(Ok(Some(json!("done")))))
        .unwrap();

    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("replay finishes");

    let reply = replies.try_recv().expect("the settled call replies");
    assert!(reply.ok);
    assert!(!outcome.ok && outcome.error.is_none(), "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["echo#3", "echo#2", "<interrupted>"]);
    assert!(
        replies.try_recv().is_err(),
        "cut-off and queued calls must not reply"
    );
}

/// How the host stops after sending one of the two calls the tape needs.
#[derive(Clone, Copy, PartialEq)]
enum HostStop {
    Disconnects,
    RunDeadline,
    ReportsTimeout,
    Completes,
    Cancelled,
}

/// Replays two overlapping cut-off calls for a host that sends only the first, then stops
/// once that call has started. Needs a paused clock.
async fn replay_with_a_missing_call(stop: HostStop) -> ScriptRunOutcome {
    let dir = tmp();
    let echo = EchoTimeline::new();
    let path = write_timeline(
        dir.path(),
        vec![
            echo.cut_off(1, Some([0, 2])),
            echo.cut_off(2, Some([1, 3])),
            echo.queued(4),
        ],
    );
    let replay = AdmissionReplay::default();
    let (runner, inputs) = replay.runner(&path, &[("max_cmd_calls", 10), ("timeout_secs", 30)]);
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
    let (cancel_handle, cancel_signal) = crate::agent::cancel_pair();
    let host =
        async {
            events
                .send(ScriptEvent::Call(EchoTimeline::call(1, reply_to)))
                .unwrap();
            while !replay.sink.snapshot().iter().any(
                |e| matches!(&e.event, Event::NodeStarted { node_id, .. } if node_id == "echo#1"),
            ) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            match stop {
                HostStop::Disconnects => return None,
                HostStop::RunDeadline => {},
                HostStop::ReportsTimeout => {
                    let timeout = ScriptError::Timeout {
                        phase: "run()",
                        limit: Duration::from_secs(1),
                    };
                    events.send(ScriptEvent::Finished(Err(timeout))).unwrap();
                },
                HostStop::Completes => events.send(ScriptEvent::Finished(Ok(None))).unwrap(),
                HostStop::Cancelled => cancel_handle.cancel(),
            }
            Some(events)
        };
    let run = runner.run_standalone(
        inputs,
        |_| Ok(ScriptRun::external(incoming)),
        Some(&cancel_signal),
    );
    // Only the deadline case may take the whole 30 s budget.
    let limit = Duration::from_secs(if stop == HostStop::RunDeadline { 40 } else { 3 });
    let (_connected, outcome) = tokio::time::timeout(limit, async { tokio::join!(host, run) })
        .await
        .expect("replay finishes");
    outcome
}

#[rstest::rstest]
#[case::disconnects(HostStop::Disconnects, ReplayTape::UNRESOLVED_FRONTIER)]
#[case::run_deadline(HostStop::RunDeadline, ReplayTape::UNRESOLVED_FRONTIER)]
#[case::reports_timeout(
    HostStop::ReportsTimeout,
    "run() finished before consuming the recorded calls"
)]
#[case::completes(
    HostStop::Completes,
    "run() finished before consuming the recorded calls"
)]
#[tokio::test(start_paused = true)]
async fn a_host_that_stops_before_the_recorded_cutoffs_misses(
    #[case] stop: HostStop,
    #[case] expected: &str,
) {
    let outcome = replay_with_a_missing_call(stop).await;

    assert!(
        matches!(&outcome.error, Some(RunFailure::ReplayMiss { node_id, reason })
            if node_id == "<run>" && reason == expected),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn cancelling_before_the_recorded_cutoffs_is_an_interruption_not_a_miss() {
    let outcome = replay_with_a_missing_call(HostStop::Cancelled).await;

    assert!(outcome.error.is_none(), "{outcome:?}");
    assert!(
        outcome.failed_nodes.contains(&"<interrupted>".to_owned()),
        "{outcome:?}"
    );
}
