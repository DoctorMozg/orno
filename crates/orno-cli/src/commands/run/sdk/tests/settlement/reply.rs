//! What a settled call reports, and the secrets it hides.

use super::*;

#[tokio::test]
async fn sdk_settlement_uses_registration_at_fifo_admission() {
    for (stream, after_admission) in [(false, false), (true, false), (true, true)] {
        assert_settlement_registration(stream, after_admission).await;
    }
}

const SDK_TIMEOUT_LIMIT_SECS: u64 = 3;
const SDK_TIMEOUT_STDOUT: &str = "partial-out";
const SDK_TIMEOUT_STDERR: &str = "partial-err";

struct TimeoutSettlementFixture;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for TimeoutSettlementFixture {
    async fn execute(
        &self,
        _run_id: &str,
        _id: &str,
        _request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        panic!("expected a typed SDK command");
    }

    async fn run_shell(
        &self,
        _run_id: &str,
        _id: &str,
        request: orno_core::node::ShellNodeRequest,
    ) -> Result<orno_core::node::ShellOutput, orno_core::error::NodeError> {
        assert_eq!(
            request.timeout,
            Some(Duration::from_secs(SDK_TIMEOUT_LIMIT_SECS))
        );
        Ok(orno_core::node::ShellOutput {
            stdout: SDK_TIMEOUT_STDOUT.into(),
            stderr: SDK_TIMEOUT_STDERR.into(),
            exit_code: None,
            signal: None,
            timed_out: true,
        })
    }
}

#[tokio::test]
async fn sdk_settlement_preserves_captured_timeout_output() {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let (runner, inputs) = budgeted_settlement_runner(
        sink.clone(),
        redactor.clone(),
        &json!({"max_agent_calls": 1, "timeout_secs": 10}),
        Arc::new(TimeoutSettlementFixture),
    );
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (mut call, mut in_flight) = prepare_failed_command(41, 1, settlement);
    call.payload["timeout_secs"] = json!(SDK_TIMEOUT_LIMIT_SECS);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut run =
        std::pin::pin!(runner.run_with(inputs, |_| { Ok(ScriptRun::external(incoming)) }));

    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("timeout completed");
    let slot = settlement_slot(&sink).await;
    in_flight
        .commit_reply(slot, &redactor, candidate)
        .expect("admit timed-out command");
    wait_for_settlement_reply(&mut in_flight).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish after reply");
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("finish run");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["failed#1"]);
    assert_timeout_settlement_frames(&drain_captured_frames(&out, &captured));
}

fn assert_timeout_settlement_frames(frames: &[Value]) {
    let ordered: Vec<_> = frames
        .iter()
        .filter(|frame| {
            frame["type"] == "reply"
                || matches!(
                    frame["event"]["event"]["type"].as_str(),
                    Some("node_timed_out" | "node_finished" | "run_finished")
                )
        })
        .collect();
    let [timeout, terminal, reply, summary] = ordered.as_slice() else {
        panic!("expected one timeout, terminal event, reply and run summary: {ordered:?}");
    };
    let timeout = &timeout["event"]["event"];
    assert_eq!(timeout["type"], "node_timed_out");
    assert_eq!(timeout["node_id"], "failed#1");
    assert_eq!(timeout["limit_secs"], SDK_TIMEOUT_LIMIT_SECS);
    let terminal = &terminal["event"]["event"];
    assert_eq!(terminal["type"], "node_finished");
    assert_eq!(terminal["node_id"], "failed#1");
    assert_eq!(terminal["node_kind"], "cmd");
    assert_eq!(terminal["ok"], false);
    assert_eq!(
        terminal["failure"],
        json!({
            "kind": "timed_out",
            "limit_secs": SDK_TIMEOUT_LIMIT_SECS,
            "stderr_tail": SDK_TIMEOUT_STDERR,
        })
    );
    assert_eq!(
        **reply,
        json!({
            "type": "reply",
            "id": 41,
            "ok": true,
            "value": {
                "ok": false,
                "exit_code": null,
                "signal": null,
                "timed_out": true,
                "stdout": SDK_TIMEOUT_STDOUT,
                "stderr": SDK_TIMEOUT_STDERR,
            },
        })
    );
    let summary = &summary["event"]["event"];
    assert_eq!(summary["type"], "run_finished");
    assert_eq!(summary["failed_nodes"], json!(["failed#1"]));
}

#[tokio::test]
async fn sdk_settlement_redacts_failed_command_diagnostics_at_admission() {
    let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let (runner, inputs) = budgeted_settlement_runner(
        sink.clone(),
        redactor.clone(),
        &json!({"max_agent_calls": 1, "timeout_secs": 10}),
        Arc::new(SettlementShellFixture),
    );
    out.set_deadline(inputs.started_at + Duration::from_secs(10));
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call, mut in_flight) = prepare_failed_command(41, 1, settlement);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut run =
        std::pin::pin!(runner.run_with(inputs, |_| { Ok(ScriptRun::external(incoming)) }));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("command completed");
    assert_eq!(candidate.reply().value["stderr"], SETTLEMENT_STDERR);
    tokio::time::timeout(STEP_BOUND, first_flush)
        .await
        .expect("writer starts")
        .expect("first flush held");
    let slot = reserve_after_checkpoint(&sink, async {
        redactor.register(LATE_SETTLEMENT_TOKEN);
    })
    .await;
    in_flight
        .commit_reply(slot, &redactor, candidate)
        .expect("admit failed command");
    resume.send(()).expect("resume writer");
    wait_for_settlement_reply(&mut in_flight).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish after reply");
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("finish run");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["failed#1"]);

    let frames = drain_captured_frames(&out, &captured);
    assert_late_diagnostic_frames(&frames);
    let bytes = captured.0.lock().unwrap();
    assert!(
        !std::str::from_utf8(&bytes)
            .unwrap()
            .contains(LATE_SETTLEMENT_TOKEN)
    );
}

fn assert_late_diagnostic_frames(frames: &[Value]) {
    let terminal = terminal_frames(frames);
    let [node, reply, summary] = terminal.as_slice() else {
        panic!("expected only the command finish, reply and run summary: {terminal:?}");
    };
    let node = &node["event"]["event"];
    assert_eq!(node["node_id"], "failed#1");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"]["kind"], "node_payload_failure");
    assert_eq!(node["failure"]["exit_code"], 3);
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["ok"], false);
    assert_eq!(reply["value"]["exit_code"], 3);
    assert_eq!(reply["value"]["stderr"], "command failed: ***");
    assert_eq!(node["failure"]["stderr_tail"], reply["value"]["stderr"]);
    assert_eq!(
        summary["event"]["event"]["failed_nodes"],
        json!(["failed#1"])
    );
}

#[tokio::test]
async fn duplicate_sequence_flushes_only_a_redacted_reply_and_retires_the_sdk_call() {
    let (out, captured, duplicate_flush, release_duplicate) =
        PausedSettlementWriter::start_holding(Some(42));
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let (runner, inputs) = budgeted_settlement_runner(
        sink.clone(),
        redactor.clone(),
        &json!({"max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 10}),
        Arc::new(SettlementShellFixture),
    );
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlements, mut candidates) = mpsc::unbounded_channel();
    let (first, mut in_flight) = prepare_failed_command(41, 1, settlements.clone());
    let (duplicate, mut duplicate_flight) = prepare_failed_command(42, 1, settlements);
    in_flight.calls.extend(duplicate_flight.calls.drain());
    events
        .send(ScriptEvent::Call(first))
        .expect("first SDK call");

    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let first = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("first candidate");
    let slot = settlement_slot(&sink).await;
    in_flight
        .commit_reply(slot, &redactor, first)
        .expect("commit the first reply");
    wait_for_settlement_reply(&mut in_flight).await;
    let seq_before = *sink.seq.lock().await;
    let failed_before = sink.failed_nodes();
    assert_eq!(failed_before, ["failed#1"]);

    events
        .send(ScriptEvent::Call(duplicate))
        .expect("duplicate SDK call");
    let duplicate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("eventless rejection");
    let raw_message = receive_duplicate_sdk_reply(&mut in_flight, &sink, &redactor, duplicate);
    assert_duplicate_sdk_flush_is_held(&mut in_flight, &sink, &redactor, duplicate_flush).await;
    assert_eq!(*sink.seq.lock().await, seq_before);
    assert_eq!(sink.failed_nodes(), failed_before);
    complete_duplicate_sdk_flush(&mut in_flight, &sink, &redactor, release_duplicate).await;
    assert!(!in_flight.calls.contains_key(&fixture_id(42)));
    assert_eq!(*sink.seq.lock().await, seq_before);
    assert_eq!(sink.failed_nodes(), failed_before);

    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish after replies");
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("finish run");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, failed_before);
    assert_duplicate_sdk_fifo_frames(&drain_captured_frames(&out, &captured), &raw_message);
}

fn receive_duplicate_sdk_reply(
    in_flight: &mut InFlight,
    sink: &SdkEventSink,
    redactor: &Redactor,
    duplicate: ExternalSettlement,
) -> String {
    assert_eq!(duplicate.reply().id, fixture_id(42));
    assert!(!duplicate.reply().ok);
    assert_eq!(duplicate.reply().value["kind"], "duplicate_node_id");
    assert_eq!(duplicate.reply().value["node_id"], "failed#1");
    let raw_message = duplicate.reply().value["message"]
        .as_str()
        .expect("typed message")
        .to_owned();
    redactor.register(&raw_message);
    in_flight
        .receive_reply(&sink.out, redactor, BridgeReply::Settlement(duplicate))
        .expect("receive duplicate reply");
    raw_message
}

async fn assert_duplicate_sdk_flush_is_held(
    in_flight: &mut InFlight,
    sink: &SdkEventSink,
    redactor: &Redactor,
    duplicate_flush: oneshot::Receiver<()>,
) {
    {
        let mut flush = std::pin::pin!(in_flight.flush_reply(sink, redactor));
        beside(flush.as_mut(), "duplicate reply flush", duplicate_flush)
            .await
            .expect("duplicate reply flush is held");
        assert!(
            poll_once(&mut flush).await.is_pending(),
            "flush_reply must wait for the writer's receipt"
        );
    }
    assert!(
        in_flight.calls.contains_key(&fixture_id(42)),
        "ID stays live during flush"
    );
}

async fn complete_duplicate_sdk_flush(
    in_flight: &mut InFlight,
    sink: &SdkEventSink,
    redactor: &Redactor,
    release_duplicate: std::sync::mpsc::Sender<()>,
) {
    let mut flush = std::pin::pin!(in_flight.flush_reply(sink, redactor));
    assert!(poll_once(&mut flush).await.is_pending());
    release_duplicate.send(()).expect("release duplicate flush");
    assert!(
        tokio::time::timeout(STEP_BOUND, flush)
            .await
            .expect("duplicate reply flush completes")
            .expect("duplicate reply is written")
    );
}

fn assert_duplicate_sdk_fifo_frames(frames: &[Value], raw_message: &str) {
    let nodes: Vec<_> = frames
        .iter()
        .filter(|frame| {
            matches!(
                frame["event"]["event"]["type"].as_str(),
                Some("node_started" | "node_finished")
            )
        })
        .collect();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0]["event"]["event"]["type"], "node_started");
    assert_eq!(nodes[1]["event"]["event"]["type"], "node_finished");
    assert!(
        nodes
            .iter()
            .all(|frame| frame["event"]["event"]["node_id"] == "failed#1")
    );
    let terminal = terminal_frames(frames);
    let [_, accepted, duplicate, summary] = terminal.as_slice() else {
        panic!("expected finish, accepted reply, duplicate reply and run summary: {terminal:?}");
    };
    assert_eq!(accepted["id"], 41);
    assert_eq!(accepted["ok"], true);
    assert_eq!(accepted["value"]["exit_code"], 3);
    assert_eq!(duplicate["id"], 42);
    assert_eq!(duplicate["type"], "reply");
    assert_eq!(duplicate["ok"], false);
    assert_eq!(duplicate["value"]["message"], "***");
    assert_eq!(duplicate["value"]["node_id"], "failed#1");
    assert_eq!(duplicate["value"]["kind"], "duplicate_node_id");
    assert!(
        !serde_json::to_string(frames)
            .expect("SDK frame JSON")
            .contains(raw_message)
    );
    assert_eq!(
        summary["event"]["seq"],
        nodes[1]["event"]["seq"].as_u64().unwrap() + 1
    );
    assert_eq!(
        summary["event"]["event"]["failed_nodes"],
        json!(["failed#1"])
    );
}

async fn assert_settlement_registration(stream: bool, after_admission: bool) {
    let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    // Hold the whole model delta until the terminal batch, even before the late registration.
    redactor.register("separate-longer-opaque-seed-for-the-stream-fixture");
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call, mut in_flight) = prepare_settlement_call(&out, &redactor, stream, settlement);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let (runner, inputs) = settlement_runner(sink.clone(), redactor.clone());
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let candidate = tokio::select! {
        result = &mut run => panic!("run ended before settlement: {result:?}"),
        candidate = candidates.recv() => candidate.expect("settlement candidate"),
    };
    assert!(candidate.reply().ok);
    assert_eq!(
        candidate.reply().value["finish_reason"],
        LATE_SETTLEMENT_TOKEN
    );
    tokio::time::timeout(STEP_BOUND, first_flush)
        .await
        .expect("first flush starts")
        .expect("writer signal");

    commit_with_registration(&mut in_flight, &sink, &redactor, candidate, after_admission).await;
    resume.send(()).expect("resume flushing");
    assert!(
        tokio::time::timeout(STEP_BOUND, in_flight.wait_written())
            .await
            .expect("reply flushes")
            .expect("write receipt")
    );
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("host finishes after reply");
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("run finishes");
    assert!(outcome.ok, "{outcome:?}");
    assert_settlement_frames(
        &drain_captured_frames(&out, &captured),
        stream,
        after_admission,
    );
    let bytes = captured.0.lock().unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert_eq!(
        wire.contains(LATE_SETTLEMENT_TOKEN),
        after_admission,
        "{wire}"
    );
}

async fn commit_with_registration(
    in_flight: &mut InFlight,
    sink: &SdkEventSink,
    redactor: &Redactor,
    candidate: ExternalSettlement,
    after_admission: bool,
) {
    if !after_admission {
        redactor.register(LATE_SETTLEMENT_TOKEN);
    }
    let slot = reserve_settlement(sink)
        .await
        .expect("reserve event capacity");
    in_flight
        .commit_reply(slot, redactor, candidate)
        .expect("commit SDK settlement");
    if after_admission {
        redactor.register(LATE_SETTLEMENT_TOKEN);
    }
}

fn assert_settlement_frames(frames: &[Value], stream: bool, after_admission: bool) {
    let terminal: Vec<_> = frames
        .iter()
        .filter(|frame| {
            matches!(frame["type"].as_str(), Some("delta" | "reply"))
                || matches!(
                    frame["event"]["event"]["type"].as_str(),
                    Some("node_finished" | "run_finished")
                )
        })
        .collect();
    let (node, reply, run) = match terminal.as_slice() {
        [node, tail, reply, run] if stream => {
            assert_eq!(tail["type"], "delta");
            assert_eq!(tail["id"], 41);
            assert_eq!(tail["node_id"], "helper#1");
            assert_eq!(
                tail["text"],
                if after_admission {
                    LATE_SETTLEMENT_TOKEN
                } else {
                    "***"
                }
            );
            (node, reply, run)
        },
        [node, reply, run] if !stream => (node, reply, run),
        _ => panic!("expected one terminal event and reply per call: {terminal:?}"),
    };
    let node = &node["event"]["event"];
    let run = &run["event"]["event"];
    assert_eq!(node["type"], "node_finished");
    assert_eq!(node["node_id"], "helper#1");
    assert_eq!(node["ok"], after_admission);
    assert_eq!(reply["type"], "reply");
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], after_admission);
    assert_eq!(run["type"], "run_finished");
    assert_eq!(run["ok"], true);
    if after_admission {
        assert!(node["failure"].is_null(), "{node}");
        assert_eq!(reply["value"]["finish_reason"], LATE_SETTLEMENT_TOKEN);
        assert_eq!(reply["value"]["text"], "fixture reply");
        assert_eq!(run["failed_nodes"], json!([]));
    } else {
        assert_eq!(node["failure"], json!({"kind": "privacy_blocked"}));
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
        assert_eq!(reply["value"]["node_id"], "helper#1");
        assert!(reply["value"].get("text").is_none());
        assert_eq!(run["failed_nodes"], json!(["helper#1"]));
    }
}
