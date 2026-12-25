//! One commit point for a reply and its tape entry.

use super::*;

fn settlement_probe_admission(
    permit: tokio::sync::OwnedSemaphorePermit,
) -> sdk_out::SettlementAdmission {
    sdk_out::SettlementAdmission {
        permit,
        frames: sdk_out::SettlementFrames {
            event: StdoutFrame::new(b"{\"type\":\"event\"}\n".to_vec(), FrameGate::None),
            tail: None,
            reply: Some(StdoutFrame::new(
                b"{\"type\":\"reply\",\"id\":41}\n".to_vec(),
                FrameGate::None,
            )),
        },
    }
}

struct SettlementWriteProbe {
    captured: CapturedFrames,
    probe_flushed: Option<std::sync::mpsc::Sender<()>>,
    settlement_write: Option<std::sync::mpsc::Sender<()>>,
    after_probe: bool,
    hook_active: Arc<std::sync::atomic::AtomicBool>,
    wrote_while_in_hook: Arc<std::sync::atomic::AtomicBool>,
    settlement_bytes: Arc<std::sync::atomic::AtomicUsize>,
}

impl Write for SettlementWriteProbe {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        use std::sync::atomic::Ordering;
        if self.after_probe {
            self.settlement_bytes
                .fetch_add(bytes.len(), Ordering::SeqCst);
            if self.hook_active.load(Ordering::SeqCst) {
                self.wrote_while_in_hook.store(true, Ordering::SeqCst);
            }
            if let Some(tx) = self.settlement_write.take() {
                let _ = tx.send(());
            }
        }
        self.captured.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(tx) = self.probe_flushed.take() {
            self.after_probe = true;
            let _ = tx.send(());
        }
        Ok(())
    }
}

struct SettlementProbeHandles {
    out: SdkOut,
    captured: CapturedFrames,
    write_started_rx: std::sync::mpsc::Receiver<()>,
    hook_active: Arc<std::sync::atomic::AtomicBool>,
    wrote_while_in_hook: Arc<std::sync::atomic::AtomicBool>,
    settlement_bytes: Arc<std::sync::atomic::AtomicUsize>,
}

async fn flush_probe_line(out: &SdkOut, probe_flushed_rx: std::sync::mpsc::Receiver<()>) {
    let probe = StdoutFrame::new(b"{\"type\":\"probe\"}\n".to_vec(), FrameGate::None);
    let receipt = out.enqueue_frame(probe).expect("enqueue probe");
    probe_flushed_rx
        .recv_timeout(STEP_BOUND)
        .expect("writer flushed probe line");
    let written = tokio::time::timeout(STEP_BOUND, receipt)
        .await
        .expect("probe receipt timed out")
        .expect("probe receipt channel")
        .expect("probe write succeeded");
    assert!(written);
}

fn spawn_settlement_contender(
    out: &SdkOut,
) -> (
    Arc<std::sync::atomic::AtomicBool>,
    std::sync::mpsc::Receiver<()>,
    std::thread::JoinHandle<()>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let admitted = Arc::new(AtomicBool::new(false));
    let admitted_flag = Arc::clone(&admitted);
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let after_out = out.clone();
    let thread = std::thread::spawn(move || {
        started_tx.send(()).expect("contender started");
        after_out
            .enqueue_line(StdoutFrame::new(
                b"{\"type\":\"after\"}\n".to_vec(),
                FrameGate::None,
            ))
            .expect("post-hook admission");
        admitted_flag.store(true, Ordering::SeqCst);
        done_tx.send(()).expect("contender finished");
    });
    started_rx
        .recv_timeout(STEP_BOUND)
        .expect("contender queued behind admission lock");
    (admitted, done_rx, thread)
}

async fn start_settlement_probe_writer() -> SettlementProbeHandles {
    let captured = CapturedFrames::default();
    let (probe_flushed_tx, probe_flushed_rx) = std::sync::mpsc::channel();
    let (write_started_tx, write_started_rx) = std::sync::mpsc::channel();
    let hook_active = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let wrote_while_in_hook = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let settlement_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let out = SdkOut::new(
        SettlementWriteProbe {
            captured: captured.clone(),
            probe_flushed: Some(probe_flushed_tx),
            settlement_write: Some(write_started_tx),
            after_probe: false,
            hook_active: Arc::clone(&hook_active),
            wrote_while_in_hook: Arc::clone(&wrote_while_in_hook),
            settlement_bytes: Arc::clone(&settlement_bytes),
        },
        16 * 1024,
    )
    .expect("start active writer");
    flush_probe_line(&out, probe_flushed_rx).await;
    SettlementProbeHandles {
        out,
        captured,
        write_started_rx,
        hook_active,
        wrote_while_in_hook,
        settlement_bytes,
    }
}

async fn assert_settlement_completed_before_contender(
    probe: &SettlementProbeHandles,
    receipt: Option<oneshot::Receiver<io::Result<bool>>>,
    contender_admitted: &Arc<std::sync::atomic::AtomicBool>,
    contender_done: std::sync::mpsc::Receiver<()>,
    contender: std::thread::JoinHandle<()>,
) {
    use std::sync::atomic::Ordering;

    contender_done
        .recv_timeout(STEP_BOUND)
        .expect("contender admitted after hook");
    contender.join().expect("contender thread");
    assert!(contender_admitted.load(Ordering::SeqCst));
    probe
        .write_started_rx
        .recv_timeout(STEP_BOUND)
        .expect("writer wrote settlement after on_admitted exited");
    let written = tokio::time::timeout(STEP_BOUND, receipt.expect("reply receipt"))
        .await
        .expect("reply flushed")
        .expect("receipt channel")
        .expect("write succeeded");
    assert!(written && probe.settlement_bytes.load(Ordering::SeqCst) > 0);
    assert!(!probe.wrote_while_in_hook.load(Ordering::SeqCst));
    let frames = drain_captured_frames(&probe.out, &probe.captured);
    let reply_pos = frames
        .iter()
        .position(|f| f["type"] == "reply" && f["id"] == 41)
        .expect("settlement reply written");
    let after_pos = frames
        .iter()
        .position(|f| f["type"] == "after")
        .expect("contender frame written");
    assert!(reply_pos < after_pos, "{frames:?}");
}

async fn assert_settlement_hook_runs_before_active_writer_pops_reply() {
    use std::sync::atomic::Ordering;
    use std::sync::mpsc::RecvTimeoutError;

    let probe = start_settlement_probe_writer().await;
    let permit = probe.out.reserve_event().await.expect("reserve permit");
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let racer = probe.out.clone();
    let hook_active = Arc::clone(&probe.hook_active);
    let handle = std::thread::spawn(move || {
        racer.enqueue_settlement_with_hook(
            settlement_probe_admission(permit),
            |push| push().map(|()| true),
            || {
                hook_active.store(true, Ordering::SeqCst);
                entered_tx.send(()).expect("signal on_admitted entry");
                release_rx.recv_timeout(STEP_BOUND).expect("release hook");
                hook_active.store(false, Ordering::SeqCst);
            },
        )
    });
    entered_rx.recv_timeout(STEP_BOUND).expect("entered hook");
    let (contender_admitted, contender_done, contender) = spawn_settlement_contender(&probe.out);
    assert_eq!(
        contender_done.recv_timeout(Duration::from_millis(50)),
        Err(RecvTimeoutError::Timeout),
        "contender must block on SdkOut.lines while on_admitted is parked"
    );
    assert!(!contender_admitted.load(Ordering::SeqCst));
    assert_eq!(
        probe
            .write_started_rx
            .recv_timeout(Duration::from_millis(25)),
        Err(RecvTimeoutError::Timeout),
        "active writer must not pop settlement while on_admitted holds SdkOut.lines"
    );
    assert_eq!(probe.settlement_bytes.load(Ordering::SeqCst), 0);
    assert!(!probe.wrote_while_in_hook.load(Ordering::SeqCst));

    release_tx.send(()).expect("release on_admitted");
    let (admitted, receipt) = handle.join().expect("thread").expect("admit settlement");
    assert!(admitted);
    assert_settlement_completed_before_contender(
        &probe,
        receipt,
        &contender_admitted,
        contender_done,
        contender,
    )
    .await;
}

async fn assert_single_commit_point_captures_before_pop_and_survives_grace() {
    assert_settlement_hook_runs_before_active_writer_pops_reply().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("single-commit.ndjson");
    let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
    let redactor = Arc::new(Redactor::default());
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (runner, mut inputs) = settlement_runner(sink.clone(), Arc::clone(&redactor));
    let header = external_tape_header("run_test", None, &inputs.spec);
    let recorder = orno_core::execution::TapeRecorder::create_external(&tape_path, header)
        .await
        .expect("create external recorder");
    sink.attach_recorder(Arc::clone(&recorder));
    inputs.tape.recorder = Some(Arc::clone(&recorder));

    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call, mut in_flight) = prepare_settlement_call(&out, &redactor, false, settlement);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("settlement candidate");
    tokio::time::timeout(STEP_BOUND, first_flush)
        .await
        .expect("writer paused")
        .expect("first flush signal");

    let slot = settlement_slot(&sink).await;
    in_flight
        .commit_reply(slot, &redactor, candidate)
        .expect("admit settlement");
    let captured_call = wait_for_tape_call_line(&tape_path);
    assert_eq!(captured_call["node_id"], "helper#1");
    assert!(
        !String::from_utf8_lossy(&captured.0.lock().unwrap()).contains(r#""type":"reply""#),
        "call must be captured before writer pops reply"
    );
    in_flight
        .reply_window
        .begin_grace(tokio::time::Instant::now());
    in_flight.reply_window.retire_grace();
    resume.send(()).expect("resume writer");
    wait_for_settlement_reply(&mut in_flight).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish run");
    assert!(tokio::time::timeout(STEP_BOUND, run).await.expect("run").ok);
    recorder.finish().await.expect("durable tape");
    assert_admitted_reply_matches_durable_tape(&out, &captured, &tape_path);
}

fn assert_admitted_reply_matches_durable_tape(
    out: &SdkOut,
    captured: &CapturedFrames,
    tape_path: &std::path::Path,
) {
    let frames = drain_captured_frames(out, captured);
    let reply_pos = frames
        .iter()
        .position(|f| f["type"] == "reply" && f["id"] == 41)
        .expect("admitted reply delivered");
    let finish_pos = frames
        .iter()
        .position(|f| f["event"]["event"]["type"] == "run_finished")
        .expect("run_finished delivered");
    assert!(reply_pos < finish_pos, "{frames:?}");
    assert_eq!(frames[reply_pos]["ok"], true);
    let tape =
        orno_core::execution::ReplayTape::load(tape_path, orno_core::execution::OnMiss::Fail)
            .expect("load durable tape");
    assert_eq!(tape.unused(), 1);
    let call_line = wait_for_tape_call_line(tape_path);
    assert_eq!(call_line["result"]["resolved"], frames[reply_pos]["value"]);
}

async fn assert_late_redaction_matches_tape_for_resolved() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("resolved-late.ndjson");
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let redactor = Arc::new(Redactor::default());
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (runner, mut inputs) = budgeted_settlement_runner(
        sink.clone(),
        Arc::clone(&redactor),
        &json!({"max_agent_calls": 1, "timeout_secs": 10}),
        Arc::new(SettlementShellFixture),
    );
    let header = external_tape_header("run_test", None, &inputs.spec);
    let recorder = orno_core::execution::TapeRecorder::create_external(&tape_path, header)
        .await
        .expect("create tape");
    sink.attach_recorder(Arc::clone(&recorder));
    inputs.tape.recorder = Some(Arc::clone(&recorder));
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call, mut in_flight) = prepare_failed_command(41, 1, settlement);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("candidate");
    assert_eq!(candidate.reply().value["stderr"], SETTLEMENT_STDERR);
    redactor.register(LATE_SETTLEMENT_TOKEN);
    let slot = settlement_slot(&sink).await;
    in_flight
        .commit_reply(slot, &redactor, candidate)
        .expect("commit");
    wait_for_settlement_reply(&mut in_flight).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish");
    assert!(tokio::time::timeout(STEP_BOUND, run).await.expect("run").ok);
    recorder.finish().await.expect("finish tape");

    let frames = drain_captured_frames(&out, &captured);
    let reply = frames
        .iter()
        .find(|f| f["type"] == "reply")
        .expect("stdout reply");
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["stderr"], "command failed: ***");
    let call_line = wait_for_tape_call_line(&tape_path);
    assert_eq!(call_line["result"]["resolved"], reply["value"]);
    let tape_text = std::fs::read_to_string(&tape_path).expect("read tape");
    assert!(!tape_text.contains(LATE_SETTLEMENT_TOKEN));
}

const LATE_REJECT_SECRET: &str = "late-reject-secret-value";

struct PairExecutor;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for PairExecutor {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        let orno_core::node::NodeRequest::Agent(agent) = request else {
            panic!("expected agent call");
        };
        if agent.initial_prompt == "reject" {
            return Err(orno_core::error::NodeError::Execution {
                id: id.to_owned(),
                source: io::Error::other(format!("boom {LATE_REJECT_SECRET}")).into(),
            });
        }
        Ok(orno_core::node::NodeResponse {
            node_id: id.into(),
            output: json!({"output": "clean answer", "finish_reason": "stop"}),
        })
    }
}

async fn record_rejected_and_resolved_pair(tape_path: &std::path::Path) -> (Value, Value) {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 16 * 1024).expect("writer");
    let redactor = Arc::new(Redactor::default());
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (runner, mut inputs) = budgeted_settlement_runner(
        sink.clone(),
        Arc::clone(&redactor),
        &json!({"max_agent_calls": 2, "timeout_secs": 10}),
        Arc::new(PairExecutor),
    );
    let header = external_tape_header("run_pair", None, &inputs.spec);
    let recorder = orno_core::execution::TapeRecorder::create_external(tape_path, header)
        .await
        .expect("create tape");
    sink.attach_recorder(Arc::clone(&recorder));
    inputs.tape.recorder = Some(Arc::clone(&recorder));
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    let (call1, mut in_flight) =
        prepare_pair_agent_call(&out, &redactor, 1, "reject", settlement.clone());
    let (call2, mut second) = prepare_pair_agent_call(&out, &redactor, 2, "ok", settlement);
    in_flight.calls.extend(second.calls.drain());
    let plan_value = inputs.plan_value.clone();
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    events.send(ScriptEvent::Call(call1)).expect("call 1");
    let c1 = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("rejected candidate");
    assert!(!c1.reply().ok);
    redactor.register(LATE_REJECT_SECRET);
    commit_and_wait(&mut in_flight, &sink, &redactor, c1).await;
    events.send(ScriptEvent::Call(call2)).expect("call 2");
    let c2 = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("resolved candidate");
    commit_and_wait(&mut in_flight, &sink, &redactor, c2).await;
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish");
    assert!(tokio::time::timeout(STEP_BOUND, run).await.expect("run").ok);
    recorder.finish().await.expect("finish tape");
    let frames = drain_captured_frames(&out, &captured);
    let reply1 = frames
        .iter()
        .find(|f| f["type"] == "reply" && f["id"] == 1)
        .expect("reply 1")
        .clone();
    (plan_value, reply1)
}

async fn commit_and_wait(
    in_flight: &mut InFlight,
    sink: &SdkEventSink,
    redactor: &Redactor,
    candidate: ExternalSettlement,
) {
    let slot = settlement_slot(sink).await;
    in_flight
        .commit_reply(slot, redactor, candidate)
        .expect("commit settlement");
    wait_for_settlement_reply(in_flight).await;
}

fn prepare_pair_agent_call(
    out: &SdkOut,
    redactor: &Arc<Redactor>,
    seq: u32,
    prompt: &str,
    settlement: mpsc::UnboundedSender<ExternalSettlement>,
) -> (HostCall, InFlight) {
    let id = fixture_id(u64::from(seq));
    let call: Call = serde_json::from_value(json!({
        "id": seq, "kind": "agent", "name": "helper",
        "payload": {"prompt": prompt},
    }))
    .expect("call");
    let (session, _requests) = session_with_output(out.clone());
    let mut seq_map = HashMap::from([("helper".to_owned(), seq - 1)]);
    let (host_call, pending) = prepare_call(
        call,
        &mut seq_map,
        ReplySender {
            candidates: settlement,
            immediate: mpsc::unbounded_channel().0,
        },
        &session,
        redactor,
    )
    .expect("prepare call");
    let mut in_flight = InFlight::default();
    in_flight.calls.insert(id, pending);
    (host_call, in_flight)
}

fn assert_rejected_tape_strips_node_id(tape_path: &std::path::Path, reply1: &Value) {
    assert_eq!(reply1["ok"], false);
    assert_eq!(reply1["value"]["node_id"], "helper#1");
    let raw = std::fs::read_to_string(tape_path).expect("read pair tape");
    assert!(!raw.contains(LATE_REJECT_SECRET), "{raw}");
    let calls: Vec<Value> = raw
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|v| v["type"] == "call")
        .collect();
    let rejected = &calls[0]["result"]["rejected"];
    assert!(rejected.is_object(), "{calls:?}");
    assert!(rejected.get("node_id").is_none(), "{rejected}");
    assert_eq!(rejected["message"], reply1["value"]["message"]);
}

async fn assert_swapped_resume_displaces_node_id(tape_path: &std::path::Path, plan_value: Value) {
    let resume_tape =
        orno_core::execution::ReplayTape::load(tape_path, orno_core::execution::OnMiss::GoLive)
            .expect("load resume tape");
    let frames = NotifyingFrames::default();
    let out = SdkOut::new(frames.clone(), 16 * 1024).expect("writer");
    let redactor = Arc::new(Redactor::default());
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (mut session, requests) = session_with_output(out.clone());
    let spec: PipelineSpec = serde_json::from_value(plan_value.clone()).expect("spec");
    session.set_structured_replies(&spec, RunnerConfig::default().max_output_bytes);
    let (script, bridge) = session
        .start_managed(Arc::clone(&redactor), Arc::clone(&sink))
        .expect("start managed");
    for frame in [
        json!({"type": "call", "id": 1, "kind": "agent", "name": "helper", "payload": {"prompt": "ok"}}),
        json!({"type": "call", "id": 2, "kind": "agent", "name": "helper", "payload": {"prompt": "reject"}}),
    ] {
        requests.try_send(frame_from_value(frame)).expect("send");
    }
    let runner = ScriptRunner::new(
        sink,
        Arc::new(NodeRegistry::new()),
        redactor,
        RunnerConfig::default(),
    );
    let inputs = replay_inputs("run_pair", &spec, plan_value, resume_tape);
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(script)));
    beside(
        run.as_mut(),
        "resumed run",
        frames.wait_for_reply_ids(&[1, 2]),
    )
    .await;
    requests
        .try_send(frame_from_value(json!({"type": "finish", "output": null})))
        .expect("send finish");
    assert!(
        tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("resumed run")
            .ok
    );
    bridge.drain().await;
    assert_swapped_pair_replies(&drain_captured_frames(&out, &frames.captured));
}

fn assert_swapped_pair_replies(frames: &[Value]) {
    let r1 = frames
        .iter()
        .find(|f| f["type"] == "reply" && f["id"] == 1)
        .unwrap();
    let r2 = frames
        .iter()
        .find(|f| f["type"] == "reply" && f["id"] == 2)
        .unwrap();
    assert_eq!(r1["ok"], true);
    assert_eq!(r2["ok"], false);
    assert_eq!(r2["value"]["node_id"], "helper#2");
}

async fn assert_late_redaction_rejected_strips_node_id_and_swaps_on_resume() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("pair.ndjson");
    let (plan_value, reply1) = record_rejected_and_resolved_pair(&tape_path).await;
    assert_rejected_tape_strips_node_id(&tape_path, &reply1);
    assert_swapped_resume_displaces_node_id(&tape_path, plan_value).await;
}

#[tokio::test]
async fn sdk_settlement_single_commit_point_survives_finish_grace_and_captures_post_redaction_reply()
 {
    assert_single_commit_point_captures_before_pop_and_survives_grace().await;
    assert_late_redaction_matches_tape_for_resolved().await;
    assert_late_redaction_rejected_strips_node_id_and_swaps_on_resume().await;
}
