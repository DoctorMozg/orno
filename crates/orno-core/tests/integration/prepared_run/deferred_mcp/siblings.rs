//! One call cancelled or timed out while another waits for the server.

use super::*;

async fn wait_for_event(sink: &InMemorySink, pred: impl Fn(&Event) -> bool, bound: Duration) {
    let deadline = Instant::now() + bound;
    while Instant::now() < deadline {
        if sink.snapshot().iter().any(|e| pred(&e.event)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("expected event did not arrive within {bound:?}");
}

fn gated_mcp_plan(script: &Path, spawns: &Path, pid: &Path, gates: (&Path, &Path)) -> Value {
    let (ready, gate) = gates;
    json!({
        "budget": {"max_agent_calls": 4, "timeout_secs": 30},
        "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
        "mcp_servers": {
            "fixture": mcp_server_cfg(
                script,
                &[
                    ("FAKE_SPAWN_LOG", spawns),
                    ("FAKE_PID_FILE", pid),
                    ("FAKE_TOOLS_LIST_READY", ready),
                    ("FAKE_TOOLS_LIST_GATE", gate),
                ],
                &[],
            ),
        },
    })
}

struct GatedFixture {
    spawns: PathBuf,
    pid_file: PathBuf,
    ready: PathBuf,
    gate: PathBuf,
    run: PreparedRun,
    sink: Arc<InMemorySink>,
    pids: PidCleanup,
    _dir: tempfile::TempDir,
}

async fn setup_gated_resume(transport: Arc<dyn LlmTransport>) -> GatedFixture {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let spawns = dir.path().join("spawns.log");
    let pid_file = pids.watch(dir.path().join("server.pid"));
    let ready = dir.path().join("tools_list.ready");
    let gate = dir.path().join("gate.flag");
    let declaration = gated_mcp_plan(pids.script(), &spawns, &pid_file, (&ready, &gate));
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let seed_tape = dir.path().join("seed.ndjson");
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;
    let sink = Arc::new(InMemorySink::new());
    let run = start_prepared(StartParams {
        declaration,
        sink: sink.clone(),
        redactor: Arc::default(),
        transport,
        run_id,
        tape: ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    GatedFixture {
        spawns,
        pid_file,
        ready,
        gate,
        run,
        sink,
        pids,
        _dir: dir,
    }
}

async fn finish_gated_sibling_check(
    gate: &Path,
    spawns: &Path,
    calls_tx: &mpsc::UnboundedSender<ScriptEvent>,
    reply_rx: &mut mpsc::UnboundedReceiver<ExternalReply>,
) {
    std::fs::write(gate, "open").unwrap();
    let reply2 = timeout(WAIT, reply_rx.recv()).await.unwrap().unwrap();
    assert_eq!((reply2.id.get(), reply2.ok), (2, true));
    assert_eq!(reply2.value["text"], "prepared reply");
    calls_tx
        .send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
        .unwrap();
    assert_eq!(count_lines(spawns), 1);
}

fn is_node_started(event: &Event, target: &str) -> bool {
    matches!(event, Event::NodeStarted { node_id, .. } if node_id == target)
}

fn is_timed_out_node(event: &Event, target: &str) -> bool {
    matches!(
        event,
        Event::NodeFinished { node_id, failure: Some(NodeFailure::TimedOut { .. }), .. }
        if node_id == target
    )
}

fn has_node_finished(events: &[EventEnvelope], target: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(&e.event, Event::NodeFinished { node_id, .. } if node_id == target))
}

#[tokio::test]
async fn deferred_mcp_per_call_cancel_does_not_abort_sibling_or_orphan_server() {
    let mut fx = setup_gated_resume(Arc::new(ScriptedTransport::new(vec![paid_reply()]))).await;
    let (calls_tx, calls_rx) = mpsc::unbounded_channel();
    let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
    let (call1_cancel, call1_signal) = cancel_pair();
    let (_, run_signal) = cancel_pair();
    let mut completion = std::pin::pin!(fx.run.run_with(
        |_| Ok(ScriptRun::external(calls_rx)),
        &run_signal,
        || {},
    ));
    send_agent_call(
        &calls_tx,
        1,
        json!({"prompt": "call-1"}),
        &reply_tx,
        CallControls {
            cancel: Some(call1_signal),
            stream: None,
        },
    );
    tokio::select! {
        res = &mut completion => panic!("run exited before call 1 reached discovery: {res:?}"),
        () = wait_for_file(&fx.ready, WAIT) => {},
    }
    let _ = wait_for_pid(&fx.pid_file, WAIT).await;
    send_agent_call(
        &calls_tx,
        2,
        json!({"prompt": "call-2"}),
        &reply_tx,
        CallControls::default(),
    );
    tokio::select! {
        res = &mut completion => panic!("run exited before call 2 started: {res:?}"),
        () = wait_for_event(&fx.sink, |e| is_node_started(e, "worker#2"), WAIT) => {},
    }
    call1_cancel.cancel();
    let reply1 = tokio::select! {
        res = &mut completion => panic!("run exited before call 1 settled: {res:?}"),
        r = timeout(WAIT, reply_rx.recv()) => r.unwrap().unwrap(),
    };
    assert_eq!((reply1.id.get(), reply1.ok), (1, false));
    tokio::select! {
        res = &mut completion => panic!("run exited before sibling settled: {res:?}"),
        () = finish_gated_sibling_check(&fx.gate, &fx.spawns, &calls_tx, &mut reply_rx) => {},
    }
    assert!(timeout(WAIT, completion).await.unwrap().outcome.ok);
    wait_all_pids_dead(&fx.pid_file, fx.pids.script(), true, GRACE_BOUND).await;
    fx.pids.disarm();
    assert_eq!(
        mcp_lifecycle(&fx.sink.snapshot()),
        full_lifecycle("fixture")
    );
    assert!(fx.sink.snapshot().iter().any(|e| matches!(
        &e.event,
        Event::NodeFinished { node_id, failure: Some(NodeFailure::Cancelled { .. }), .. }
        if node_id == "worker#1"
    )));
}

#[tokio::test]
async fn deferred_mcp_per_call_timeout_secs_does_not_abort_sibling_or_orphan_server() {
    let mut fx = setup_gated_resume(Arc::new(ScriptedTransport::new(vec![paid_reply()]))).await;
    let (calls_tx, calls_rx) = mpsc::unbounded_channel();
    let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
    let (_, run_signal) = cancel_pair();
    let mut completion = std::pin::pin!(fx.run.run_with(
        |_| Ok(ScriptRun::external(calls_rx)),
        &run_signal,
        || {},
    ));
    let p1 = json!({"prompt": "call-1", "timeout_secs": 3});
    send_agent_call(&calls_tx, 1, p1, &reply_tx, CallControls::default());
    tokio::select! {
        res = &mut completion => panic!("run exited before call 1 reached discovery: {res:?}"),
        () = wait_for_file(&fx.ready, WAIT) => {},
    }
    let _ = wait_for_pid(&fx.pid_file, WAIT).await;
    assert!(
        reply_rx.try_recv().is_err(),
        "call 1 timed out before reaching deferred MCP discovery"
    );
    assert!(
        !has_node_finished(&fx.sink.snapshot(), "worker#1"),
        "call 1 finished before discovery checkpoint"
    );
    let p2 = json!({"prompt": "call-2"});
    send_agent_call(&calls_tx, 2, p2, &reply_tx, CallControls::default());
    tokio::select! {
        res = &mut completion => panic!("run exited before call 2 started: {res:?}"),
        () = wait_for_event(&fx.sink, |e| is_node_started(e, "worker#2"), WAIT) => {},
    }
    let reply1 = tokio::select! {
        res = &mut completion => panic!("run exited before call 1 timed out: {res:?}"),
        r = timeout(WAIT, reply_rx.recv()) => r.unwrap().unwrap(),
    };
    assert_eq!((reply1.id.get(), reply1.ok), (1, false));
    tokio::select! {
        res = &mut completion => panic!("run exited before TimedOut event: {res:?}"),
        () = wait_for_event(&fx.sink, |e| is_timed_out_node(e, "worker#1"), WAIT) => {},
    }
    tokio::select! {
        res = &mut completion => panic!("run exited before sibling settled: {res:?}"),
        () = finish_gated_sibling_check(&fx.gate, &fx.spawns, &calls_tx, &mut reply_rx) => {},
    }
    assert!(timeout(WAIT, completion).await.unwrap().outcome.ok);
    wait_all_pids_dead(&fx.pid_file, fx.pids.script(), true, GRACE_BOUND).await;
    fx.pids.disarm();
    assert_eq!(
        mcp_lifecycle(&fx.sink.snapshot()),
        full_lifecycle("fixture")
    );
}
