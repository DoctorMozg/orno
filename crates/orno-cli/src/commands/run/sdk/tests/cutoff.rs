//! Replies already admitted when the run is cut off.

use super::*;

fn parse_captured_frames(captured: &CapturedFrames) -> Vec<Value> {
    let bytes = captured.0.lock().unwrap();
    std::str::from_utf8(&bytes)
        .expect("UTF-8 captured frames")
        .lines()
        .map(|line| serde_json::from_str(line).expect("SDK frame"))
        .collect()
}

struct TwoReplyShell;

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for TwoReplyShell {
    async fn execute(
        &self,
        _run_id: &str,
        _id: &str,
        _request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        panic!("two-reply fixture expects shell calls");
    }

    async fn run_shell(
        &self,
        _run_id: &str,
        id: &str,
        _request: orno_core::node::ShellNodeRequest,
    ) -> Result<orno_core::node::ShellOutput, orno_core::error::NodeError> {
        let stdout = if id == "spy#1" {
            "first reply\n".to_owned()
        } else {
            "second secret-immediate-canary\n".to_owned()
        };
        Ok(orno_core::node::ShellOutput {
            stdout,
            stderr: String::new(),
            exit_code: Some(0),
            signal: None,
            timed_out: false,
        })
    }
}

fn assert_seed_tape_calls(tape_path: &std::path::Path, expected_nodes: &[&str]) {
    let raw = std::fs::read_to_string(tape_path).expect("read seed tape");
    let calls: Vec<String> = raw
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("tape JSON"))
        .filter(|entry| entry["type"] == "call")
        .map(|entry| entry["node_id"].as_str().expect("call node_id").to_owned())
        .collect();
    let expected: Vec<String> = expected_nodes.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(calls, expected, "seed tape call entries mismatch: {raw}");
}

fn two_shell_inputs(
    spec: PipelineSpec,
    plan_value: Value,
    recorder: Arc<orno_core::execution::TapeRecorder>,
) -> ScriptRunInputs {
    ScriptRunInputs {
        run_id: "run_two".to_owned(),
        spec: Arc::new(spec),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: None,
        },
        started_at: tokio::time::Instant::now(),
    }
}

async fn record_two_shell_calls(tape_path: &std::path::Path) -> Value {
    let plan_value = json!({
        "budget": {"max_agent_calls": 1, "max_cmd_calls": 2, "timeout_secs": 30},
        "commands": {"spy": {"argv": ["echo", "unused"]}}
    });
    let spec: PipelineSpec = serde_json::from_value(plan_value.clone()).expect("spec");
    let redactor = Arc::new(Redactor::default());
    let header = external_tape_header("run_two", None, &spec);
    let recorder = orno_core::execution::TapeRecorder::create_external(tape_path, header)
        .await
        .expect("create tape");
    let frames = NotifyingFrames::default();
    let out = SdkOut::new(frames.clone(), 16 * 1024).expect("writer");
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    sink.attach_recorder(Arc::clone(&recorder));
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(&spec, RunnerConfig::default().max_output_bytes);
    let (script, bridge) = session
        .start_managed(Arc::clone(&redactor), Arc::clone(&sink))
        .expect("start managed");
    let mut registry = NodeRegistry::new();
    registry.register("shell", Arc::new(TwoReplyShell));
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
    let inputs = two_shell_inputs(spec, plan_value.clone(), Arc::clone(&recorder));
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(script)));
    for (id, arg) in [(1_u64, "1"), (2_u64, "2")] {
        requests
            .try_send(frame_from_value(json!({
                "type": "call", "id": id, "kind": "cmd", "name": "spy", "payload": {"args": [arg]}
            })))
            .expect("send call");
        beside(run.as_mut(), "record", frames.wait_for_reply_ids(&[id])).await;
    }
    requests
        .try_send(frame_from_value(json!({"type": "finish", "output": null})))
        .expect("send finish");
    assert!(
        tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("record")
            .ok
    );
    bridge.drain().await;
    recorder.finish().await.expect("finish tape");
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
    assert_seed_tape_calls(tape_path, &["spy#1", "spy#2"]);
    plan_value
}

struct StalledTwoCallGates {
    requests: mpsc::Sender<anyhow::Result<Incoming>>,
    reply1_flush: oneshot::Receiver<()>,
    spy2_queued: oneshot::Receiver<()>,
    use_eof: bool,
}

fn stalled_replay_inputs(
    tape_path: &std::path::Path,
    plan_value: &Value,
) -> (PipelineSpec, ScriptRunInputs) {
    let tape =
        orno_core::execution::ReplayTape::load(tape_path, orno_core::execution::OnMiss::Fail)
            .expect("load tape");
    let spec: PipelineSpec = serde_json::from_value(plan_value.clone()).expect("spec");
    let inputs = ScriptRunInputs {
        run_id: "run_two".to_owned(),
        spec: Arc::new(spec.clone()),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan_value.clone(),
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at: tokio::time::Instant::now(),
    };
    (spec, inputs)
}

/// Reports when the reply to `id` has entered the session's immediate channel.
fn observe_immediate_reply(session: &mut Session, id: NonZeroU64, seen: oneshot::Sender<()>) {
    let (observed, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let immediate = std::mem::replace(&mut session.replies.sender.immediate, observed);
    tokio::spawn(async move {
        let mut seen = Some(seen);
        while let Some(reply) = replies.recv().await {
            let observed = reply.id == id;
            if immediate.send(reply).is_err() {
                break;
            }
            if observed && let Some(seen) = seen.take() {
                let _ = seen.send(());
            }
        }
    });
}

async fn assert_stalled_reply_1_drains_reply_2_on_cutoff(
    tape_path: &std::path::Path,
    plan_value: &Value,
    use_eof: bool,
) {
    let (spec, inputs) = stalled_replay_inputs(tape_path, plan_value);
    let (out, captured, reply1_flush, resume) = PausedSettlementWriter::start_holding(Some(1));
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "CANARY".to_owned(),
        "secret-immediate-canary".to_owned(),
    )])));
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(&spec, RunnerConfig::default().max_output_bytes);
    // Fires right after reply 2's ExternalReply is pushed into `immediate`.
    let (spy2_queued_tx, spy2_queued) = oneshot::channel();
    observe_immediate_reply(&mut session, fixture_id(2), spy2_queued_tx);
    let (drained_tx, mut drained_rx) = oneshot::channel();
    let runner = ScriptRunner::new(
        sink.clone(),
        Arc::new(NodeRegistry::new()),
        Arc::clone(&redactor),
        RunnerConfig::default(),
    );
    let (_cancel_handle, cancel_signal) = cancel_pair();
    let hooks = stalled_replay_hooks(session, redactor, sink, drained_tx);
    let mut run = Box::pin(runner.run_replay_with(inputs, &cancel_signal, hooks));
    let gates = StalledTwoCallGates {
        requests,
        reply1_flush,
        spy2_queued,
        use_eof,
    };
    drive_stalled_two_calls(run.as_mut(), gates).await;
    // Completing `run` while stdout is still paused proves `bridge.drain()` finished
    // without waiting on reply 1's blocked flush.
    let (outcome, cancelled) = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("replay completes while reply 1 is still stalled");
    assert!(
        drained_rx.try_recv().is_ok(),
        "before_terminal must run bridge.drain() before replay completes"
    );
    resume.send(()).expect("release stdout");
    assert!(!cancelled && outcome.ok != use_eof, "{outcome:?}");
    assert_protected_two_replies_before_terminal(&out, &captured);
}

type DrainFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type BeforeStartHook = Box<dyn FnOnce() -> Result<(), ScriptError>>;
type StartRunHook = Box<dyn FnOnce(orno_core::script::RunParams) -> Result<ScriptRun, ScriptError>>;
type BeforeTerminalHook = Box<dyn FnOnce() -> DrainFuture>;

fn stalled_replay_hooks(
    session: Session,
    redactor: Arc<Redactor>,
    sink: Arc<SdkEventSink>,
    drained_tx: oneshot::Sender<()>,
) -> orno_core::execution::ReplayHooks<BeforeStartHook, StartRunHook, BeforeTerminalHook> {
    let (script_slot, bridge_slot) = (
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(None)),
    );
    let (s_in, b_in) = (Arc::clone(&script_slot), Arc::clone(&bridge_slot));
    orno_core::execution::ReplayHooks {
        before_run_started: Box::new(move || {
            let (script, bridge) = session
                .start_managed(redactor, sink)
                .map_err(|err| ScriptError::Engine(err.to_string()))?;
            *s_in.lock().unwrap() = Some(script);
            *b_in.lock().unwrap() = Some(bridge);
            Ok(())
        }),
        start: Box::new(move |_| Ok(script_slot.lock().unwrap().take().unwrap())),
        before_terminal: Box::new(move || {
            Box::pin(async move {
                let bridge = bridge_slot.lock().unwrap().take();
                if let Some(bridge) = bridge {
                    bridge.drain().await;
                }
                let _ = drained_tx.send(());
            }) as DrainFuture
        }),
    }
}

async fn drive_stalled_two_calls<F: Future>(mut run: Pin<&mut F>, gates: StalledTwoCallGates)
where
    F::Output: std::fmt::Debug,
{
    for (id, arg) in [(1, "1"), (2, "2")] {
        gates
            .requests
            .try_send(frame_from_value(json!({
                "type": "call", "id": id, "kind": "cmd", "name": "spy", "payload": {"args": [arg]}
            })))
            .expect("send spy call");
    }
    beside(run.as_mut(), "replay", async {
        let (flushed, queued) = tokio::join!(gates.reply1_flush, gates.spy2_queued);
        flushed.expect("reply 1 paused in stdout");
        queued.expect("reply 2 entered immediate channel");
    })
    .await;
    if gates.use_eof {
        drop(gates.requests);
    } else {
        gates
            .requests
            .try_send(frame_from_value(json!({"type": "finish", "output": null})))
            .expect("finish");
    }
}

fn assert_protected_two_replies_before_terminal(out: &SdkOut, captured: &CapturedFrames) {
    let frames = drain_captured_frames(out, captured);
    let wire = serde_json::to_string(&frames).expect("frames JSON");
    assert!(!wire.contains("secret-immediate-canary"), "{wire}");
    let r1 = frames
        .iter()
        .position(|f| f["type"] == "reply" && f["id"] == 1)
        .expect("reply 1");
    let r2 = frames
        .iter()
        .position(|f| f["type"] == "reply" && f["id"] == 2)
        .expect("reply 2");
    let fin = frames
        .iter()
        .position(|f| f["event"]["event"]["type"] == "run_finished")
        .expect("run_finished");
    assert!(r1 < fin && r2 < fin, "{frames:?}");
    assert_eq!(frames[r1]["value"]["stdout"], "first reply\n");
    assert_eq!(frames[r2]["value"]["stdout"], "second ***\n");
}

async fn hold_cutoff_publication(
    handler: &CallbackToolHandler,
    bash_env: &BashEnv,
) -> Result<String, ToolError> {
    let poll_limit = Instant::now() + STEP_BOUND;
    loop {
        let mut inv = handler.invoke(invocation(bash_env), json!({"q": "hold"}));
        match poll_once(&mut inv).await {
            Poll::Ready(err) => {
                assert_run_ended(&err);
                return err;
            },
            Poll::Pending => {
                drop(inv);
                assert!(
                    Instant::now() < poll_limit,
                    "settle never entered close_dispatch"
                );
                tokio::task::yield_now().await;
            },
        }
    }
}

async fn assert_cutoff_immediate_reply_written(frames: &NotifyingFrames, cutoff_bound: Duration) {
    tokio::time::timeout(cutoff_bound, frames.wait_for_reply_ids(&[1]))
        .await
        .expect("queued immediate reply written before shutdown");
    let reply = parse_captured_frames(&frames.captured)
        .into_iter()
        .find(|f| f["type"] == "reply" && f["id"] == 1)
        .expect("immediate reply in CapturedFrames");
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["output"], "drained on cutoff");
}

async fn assert_bridge_cutoff_cancels_callback_release() {
    let (hub, mut calls) = CallbackHub::new();
    let handler = lookup(&hub);
    let bash_env = BashEnv::default();
    let (sent, waiting) = queued_call(&handler, &bash_env, &mut calls).await;
    hub.mark_sent(sent.id);
    let frames = NotifyingFrames::default();
    let out = SdkOut::new(frames.clone(), 16 * 1024).expect("writer");
    out.set_deadline(tokio::time::Instant::now() + Duration::from_secs(30));
    let (mut session, requests) = session_with_output(out.clone());
    session.callbacks = Arc::clone(&hub);
    session.callback_calls = calls;
    let redactor = Arc::new(Redactor::default());
    let sink = SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let (mut script, bridge) = session
        .start_managed(Arc::clone(&redactor), Arc::clone(&sink))
        .expect("start managed");
    for frame in [
        frame_from_value(json!({
            "type": "call", "id": 1, "kind": "agent", "name": "other", "payload": {"prompt": "hi"}
        })),
        Ok(Incoming::Cancel { id: fixture_id(1) }),
        Ok(Incoming::Finish { output: None }),
    ] {
        requests.try_send(frame).expect("send frame");
    }
    let Some(ScriptEvent::Call(call)) = tokio::time::timeout(STEP_BOUND, script.next())
        .await
        .expect("receive call from managed script")
    else {
        panic!("expected ScriptEvent::Call");
    };
    let accepted = hold_cutoff_publication(&handler, &bash_env).await;
    // Waiting resolves strictly after finish_dispatch(), right as settle awaits cutoff.release().
    let sent_res = tokio::time::timeout(CANCEL_SETTLE_GRACE + STEP_BOUND, waiting)
        .await
        .expect("finish_dispatch released sent callback");
    assert_run_ended(&sent_res);
    call.resolve(&json!({"output": "drained on cutoff"}));
    let started = Instant::now();
    let cutoff_bound = Duration::from_millis(500);
    tokio::time::timeout(cutoff_bound, bridge.drain())
        .await
        .expect("bridge_cutoff must cancel cutoff.release() immediately");
    assert!(started.elapsed() < cutoff_bound);
    assert_cutoff_immediate_reply_written(&frames, cutoff_bound).await;
    drop(accepted);
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
}

#[tokio::test]
async fn sdk_bridge_cutoff_drains_protected_immediate_replies_and_cancels_callback_release() {
    let dir = tempfile::tempdir().expect("tempdir");
    let tape_path = dir.path().join("two-replies.ndjson");
    let plan_value = record_two_shell_calls(&tape_path).await;
    assert_stalled_reply_1_drains_reply_2_on_cutoff(&tape_path, &plan_value, false).await;
    assert_stalled_reply_1_drains_reply_2_on_cutoff(&tape_path, &plan_value, true).await;
    assert_bridge_cutoff_cancels_callback_release().await;
}
