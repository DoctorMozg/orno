//! Budget and wall-clock breaches in external recordings.

use super::*;

struct BudgetAgentExecutor {
    redactor: Arc<Redactor>,
    secret: Option<&'static str>,
}

#[async_trait::async_trait]
impl NodeExecutor for BudgetAgentExecutor {
    async fn execute(
        &self,
        _: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(request) = req else {
            panic!("expected agent request");
        };
        let (input, output) = if node_id == "b#1" {
            (3, 4)
        } else {
            if let Some(secret) = self.secret {
                self.redactor.register(secret);
            }
            (15, 5)
        };
        let budget = request.parent_budget.expect("parent budget");
        budget.record_split(input, output);
        let _ = budget.charge_tokens(input + output);
        Ok(NodeResponse {
            node_id: node_id.to_owned(),
            output: json!({
                "output": format!("ok-{node_id}"),
                "finish_reason": "stop",
            }),
        })
    }
}

struct BlockingFinishSink {
    inner: Arc<InMemorySink>,
    recorder: Arc<TapeRecorder>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait::async_trait]
impl EventSink for BlockingFinishSink {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { .. }) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.recorder.capture_event(&event);
        self.inner.record(event).await;
    }
}

async fn run_deferred_and_finish_recorder(
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    incoming: tokio::sync::mpsc::UnboundedReceiver<ScriptEvent>,
    cancel: Option<CancelSignal>,
) -> ScriptRunOutcome {
    let recorder = inputs.tape.recorder.clone().expect("recorder set");
    let run = runner
        .run_deferred(
            &inputs,
            |_| Ok(ScriptRun::external(incoming)),
            cancel.as_ref(),
            None::<fn()>,
        )
        .await;
    recorder.record_terminal(TerminalRecord {
        interruption: run.stage,
        queued: run.queued,
        budget_breach: None,
    });
    recorder.finish().await.unwrap();
    run.outcome
}

fn labeled_settlement_agent(
    id: u32,
    name: &str,
    label: Option<&str>,
    candidates: tokio::sync::mpsc::UnboundedSender<ExternalSettlement>,
) -> HostCall {
    let request = crate::script::CallRequest {
        kind: HostKind::Agent,
        name: name.to_owned(),
        seq: 1,
        payload: json!({ "prompt": format!("prompt-{name}") }),
        metadata: CallMetadata {
            phase: None,
            label: label.map(str::to_owned),
        },
    };
    HostCall::external_with_settlement(fixture_id(id), request, candidates).unwrap()
}

async fn record_two_pending_token_breach(tape_path: &Path) -> Vec<Value> {
    let redactor = Arc::new(Redactor::default());
    let recorder = TapeRecorder::create_external(tape_path, ext_header(None))
        .await
        .unwrap();
    let sink = Arc::new(CapturingSink {
        inner: Arc::new(InMemorySink::new()),
        recorder: recorder.clone(),
    });
    let executor = Arc::new(BudgetAgentExecutor {
        redactor: redactor.clone(),
        secret: Some("LATE_SECRET_TOKEN"),
    });
    let (runner, mut inputs) =
        two_agent_runner(two_agent_budget_plan(10, 30), sink, executor, redactor);
    inputs.tape.recorder = Some(recorder);

    let (cand_tx, mut cand_rx) = tokio::sync::mpsc::unbounded_channel();
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let call_b = labeled_settlement_agent(2, "b", Some("LATE_SECRET_TOKEN"), cand_tx.clone());
    let call_a = labeled_settlement_agent(1, "a", Some("LATE_SECRET_TOKEN"), cand_tx);
    events.send(ScriptEvent::Call(call_b)).unwrap();
    let driver_task = tokio::spawn(run_deferred_and_finish_recorder(
        runner, inputs, incoming, None,
    ));

    let held_b = tokio::time::timeout(SETTLE, cand_rx.recv())
        .await
        .expect("b#1 candidate arrives")
        .expect("b#1 candidate");
    events.send(ScriptEvent::Call(call_a)).unwrap();
    let outcome = tokio::time::timeout(SETTLE, driver_task)
        .await
        .expect("live token breach finishes")
        .unwrap();
    drop(held_b);
    drop(events);
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens
        })
    ));
    entries(tape_path)
}

async fn replay_token_breach_fixture(tape_path: &Path) {
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(10, 30),
        sink.clone(),
        executor,
        Arc::default(),
    );
    inputs.tape.replay = Some(ReplayTape::load(tape_path, OnMiss::Fail).unwrap());
    let (reply_b_tx, mut reply_b_rx) = tokio::sync::mpsc::unbounded_channel();
    let (reply_a_tx, mut reply_a_rx) = tokio::sync::mpsc::unbounded_channel();
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(external_agent_call(
            2, "b", 1, "prompt-b", reply_b_tx,
        )))
        .unwrap();
    events
        .send(ScriptEvent::Call(external_agent_call(
            1, "a", 1, "prompt-a", reply_a_tx,
        )))
        .unwrap();
    let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
    drop(events);
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::Tokens
        })
    ));
    assert!(reply_b_rx.try_recv().is_err());
    assert!(reply_a_rx.try_recv().is_err());
    assert_eq!(run_finished_usage(&sink).total_tokens, 27);
    assert_eq!(count_probe_drain_events(&sink), 1);
}

#[tokio::test]
async fn two_pending_token_breach_keeps_sibling_usage_live_and_in_replay() {
    let dir = tmp();
    let live_path = dir.path().join("live-token-breach.ndjson");
    let rows = record_two_pending_token_breach(&live_path).await;
    let calls: Vec<&Value> = rows.iter().filter(|r| r["type"] == "call").collect();
    assert_eq!(calls.len(), 2, "{rows:?}");
    for call in &calls {
        assert!(!call.to_string().contains("LATE_SECRET_TOKEN"), "{call}");
    }
    let by_id = |id: &str| calls.iter().find(|c| c["node_id"] == id).unwrap();
    let a_call = by_id("a#1");
    let b_call = by_id("b#1");
    assert_eq!(
        a_call["result"],
        json!({ "budget_exceeded": { "budget_kind": "tokens" } }),
        "{calls:?}"
    );
    assert_eq!(a_call["usage"]["total_tokens"], 20, "{a_call}");
    assert_eq!(b_call["result"], json!("unsettled"), "{calls:?}");
    assert_eq!(b_call["usage"]["total_tokens"], 7, "{b_call}");

    let mut ordered_rows = rows.clone();
    ordered_rows.push(drain_line(4));
    let ordered_path = dir.path().join("ordered-token-breach.ndjson");
    write_tape_entries(&ordered_rows, &ordered_path);
    replay_token_breach_fixture(&ordered_path).await;

    let mut block_rows = vec![rows[0].clone()];
    let mut b_entry = (*b_call).clone();
    b_entry.as_object_mut().unwrap().remove("order");
    let mut a_entry = (*a_call).clone();
    a_entry.as_object_mut().unwrap().remove("order");
    block_rows.push(b_entry);
    block_rows.push(a_entry);
    block_rows.push(drain_line(0));
    let block_path = dir.path().join("block-token-breach.ndjson");
    write_tape_entries(&block_rows, &block_path);
    replay_token_breach_fixture(&block_path).await;
}

#[tokio::test]
async fn cancel_during_a_parked_publication_records_unsettled() {
    let dir = tmp();
    let path = dir.path().join("parked-cancel.ndjson");
    let redactor = Arc::new(Redactor::default());
    let recorder = TapeRecorder::create_external(&path, ext_header(None))
        .await
        .unwrap();
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let sink = Arc::new(BlockingFinishSink {
        inner: Arc::new(InMemorySink::new()),
        recorder: recorder.clone(),
        entered: entered.clone(),
        release: release.clone(),
    });
    let exec = Arc::new(BudgetAgentExecutor {
        redactor: redactor.clone(),
        secret: None,
    });
    let (runner, mut inputs) =
        two_agent_runner(two_agent_budget_plan(10, 30), sink, exec, redactor);
    inputs.tape.recorder = Some(recorder);

    let (cancel_handle, cancel_signal) = cancel_pair();
    let (cand_tx, _cand_rx) = tokio::sync::mpsc::unbounded_channel();
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(labeled_settlement_agent(
            1, "a", None, cand_tx,
        )))
        .unwrap();
    let task = tokio::spawn(run_deferred_and_finish_recorder(
        runner,
        inputs,
        incoming,
        Some(cancel_signal),
    ));

    tokio::time::timeout(SETTLE, entered.notified())
        .await
        .expect("abandoned publication parked");
    cancel_handle.cancel();
    release.notify_one();
    tokio::time::timeout(SETTLE, task).await.unwrap().unwrap();
    drop(events);

    let rows = entries(&path);
    let call = rows.iter().find(|r| r["type"] == "call").unwrap();
    assert_eq!(call["node_id"], "a#1");
    assert_eq!(call["result"], json!("unsettled"));
}

async fn assert_wall_clock_zero_call_replays_immediately(limit: Duration) {
    let dir = tmp();
    let path = write_json_tape(
        dir.path(),
        "wall-clock-zero.ndjson",
        &[
            drain_line(0),
            json!({ "type": "budget_breached", "kind": "wall_clock" }),
        ],
    );
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 60),
        sink.clone(),
        executor,
        Arc::default(),
    );
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());
    let (_events, incoming) = tokio::sync::mpsc::unbounded_channel();
    let outcome = run_external_replay(&runner, inputs, incoming, limit).await;
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    assert_eq!(count_probe_drain_events(&sink), 1);
}

fn wall_clock_two_call_tape(dir: &Path, hashes: (&str, &str), ordered: bool) -> PathBuf {
    let resolved = json!({
        "resolved": {
            "stdout": "fast\n", "stderr": "", "exit_code": 0,
            "signal": null, "timed_out": false, "ok": true,
        }
    });
    let mut lines = vec![
        synthetic_call_line(SyntheticCallSpec {
            node_id: "echo#1",
            request_hash: hashes.0,
            result: resolved,
            failure: None,
            usage: CallUsage {
                total_tokens: 5,
                input_tokens: 3,
                output_tokens: 2,
                ..CallUsage::default()
            },
            events: Vec::new(),
            order: ordered.then(|| vec![0, 1]),
        }),
        synthetic_call_line(SyntheticCallSpec {
            node_id: "echo#2",
            request_hash: hashes.1,
            result: json!("unsettled"),
            failure: Some(json!({ "kind": "cancelled", "reason": "wall clock" })),
            usage: CallUsage {
                total_tokens: 9,
                input_tokens: 4,
                output_tokens: 5,
                ..CallUsage::default()
            },
            events: Vec::new(),
            order: ordered.then(|| vec![2, 3]),
        }),
    ];
    lines.push(drain_line(if ordered { 4 } else { 0 }));
    lines.push(json!({ "type": "budget_breached", "kind": "wall_clock" }));
    write_json_tape(dir, "wall-clock-two.ndjson", &lines)
}

async fn assert_wall_clock_two_call_mode(ordered: bool, limit: Duration) {
    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 60),
        sink.clone(),
        executor,
        Arc::default(),
    );
    let (r1_tx, mut r1_rx) = tokio::sync::mpsc::unbounded_channel();
    let (r2_tx, mut r2_rx) = tokio::sync::mpsc::unbounded_channel();
    let c1 = external_cmd_call(1, 1, "fast", r1_tx);
    let c2 = external_cmd_call(2, 2, "slow", r2_tx);
    let (h1, _) = hashes_for_call(&runner, &inputs, &c1);
    let (h2, _) = hashes_for_call(&runner, &inputs, &c2);
    let path = wall_clock_two_call_tape(dir.path(), (&h1, &h2), ordered);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(c1)).unwrap();
    let feeder = tokio::spawn(async move {
        let first = r1_rx.recv().await.expect("echo#1 reply");
        events.send(ScriptEvent::Call(c2)).unwrap();
        (first, events)
    });
    let outcome = run_external_replay(&runner, inputs, incoming, limit).await;
    let (first_reply, _events) = feeder.await.unwrap();
    assert!(first_reply.ok);
    assert!(r2_rx.try_recv().is_err());
    assert!(matches!(
        outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    assert_eq!(run_finished_usage(&sink).total_tokens, 14);
    assert_eq!(count_probe_drain_events(&sink), 1);
}

#[rstest::rstest]
#[case::ordered(true)]
#[case::orderless(false)]
#[tokio::test]
async fn wall_clock_early_finish_returns_replay_miss(#[case] ordered: bool) {
    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = two_agent_runner(
        two_agent_budget_plan(100, 60),
        sink,
        executor,
        Arc::default(),
    );
    let (r1_tx, mut r1_rx) = tokio::sync::mpsc::unbounded_channel();
    let (r2_tx, _r2_rx) = tokio::sync::mpsc::unbounded_channel();
    let c1 = external_cmd_call(1, 1, "fast", r1_tx);
    let c2 = external_cmd_call(2, 2, "slow", r2_tx);
    let (h1, _) = hashes_for_call(&runner, &inputs, &c1);
    let (h2, _) = hashes_for_call(&runner, &inputs, &c2);
    let path = wall_clock_two_call_tape(dir.path(), (&h1, &h2), ordered);
    inputs.tape.replay = Some(ReplayTape::load(&path, OnMiss::Fail).unwrap());

    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events.send(ScriptEvent::Call(c1)).unwrap();
    let feeder = tokio::spawn(async move {
        let first = r1_rx.recv().await.expect("echo#1 reply");
        events.send(ScriptEvent::Finished(Ok(None))).unwrap();
        (first, events)
    });
    let outcome = run_external_replay(&runner, inputs, incoming, SETTLE).await;
    let (first_reply, _events) = feeder.await.unwrap();
    assert!(first_reply.ok);
    assert!(
        matches!(outcome.error, Some(RunFailure::ReplayMiss { .. })),
        "early finish with unused call must fail with ReplayMiss, got {outcome:?}"
    );
}

#[tokio::test]
async fn wall_clock_breach_with_no_calls_replays_immediately() {
    assert_wall_clock_zero_call_replays_immediately(Duration::from_secs(2)).await;
}

#[rstest::rstest]
#[case::ordered(true)]
#[case::orderless(false)]
#[tokio::test]
async fn wall_clock_breach_with_two_calls_replays(#[case] ordered: bool) {
    assert_wall_clock_two_call_mode(ordered, Duration::from_secs(2)).await;
}

#[tokio::test(start_paused = true)]
async fn wall_clock_budget_breach_replays_without_waiting_on_live_timeout() {
    let limit = Duration::from_secs(120);
    let start = Instant::now();
    assert_wall_clock_zero_call_replays_immediately(limit).await;
    assert_wall_clock_two_call_mode(true, limit).await;
    assert_wall_clock_two_call_mode(false, limit).await;
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "wall-clock replay waited on live timeout: elapsed {:?}",
        start.elapsed()
    );
}
