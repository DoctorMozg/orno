//! Runs that end while a server starts.

use super::*;

fn assert_trailing_shutdown_after_cutoff(tape_path: &Path) -> Vec<String> {
    let lines: Vec<Value> = std::fs::read_to_string(tape_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let call = lines
        .iter()
        .find(|l| l["type"] == "call" && l["node_id"] == "worker#1")
        .expect("unsettled worker#1 call");
    assert_eq!(call["result"], "unsettled");
    let cutoff = call["order"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_u64)
        .max()
        .unwrap();
    let alpha_drain_pos = |event_type: &str| {
        lines
            .iter()
            .find(|l| {
                l["type"] == "run_event"
                    && l["phase"] == "drain"
                    && l["event"]["type"] == event_type
                    && l["event"]["server"] == "alpha"
            })
            .and_then(|l| l["position"].as_u64())
            .unwrap_or_else(|| panic!("missing drain {event_type} for alpha"))
    };
    let shutdown_pos = alpha_drain_pos("mcp_server_shutting_down");
    let exited_pos = alpha_drain_pos("mcp_server_exited");
    assert!(
        shutdown_pos < exited_pos,
        "mcp_server_shutting_down ({shutdown_pos}) must precede mcp_server_exited ({exited_pos})"
    );
    let trailing: Vec<String> = lines
        .iter()
        .filter(|l| l["type"] == "run_event" && l["phase"] == "drain")
        .filter(|l| l["position"].as_u64().is_some_and(|p| p > cutoff))
        .filter_map(|l| l["event"]["type"].as_str().map(str::to_owned))
        .collect();
    assert!(
        !trailing.is_empty()
            && (trailing == ["mcp_server_shutting_down", "mcp_server_exited"]
                || trailing == ["mcp_server_exited"]),
        "unexpected trailing drain events after cutoff {cutoff}: {trailing:?}"
    );
    trailing
}

async fn start_recorded_resume(
    declaration: &Value,
    seed_tape: &Path,
    dest_tape: &Path,
    sink: Arc<dyn EventSink>,
) -> PreparedRun {
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let run_id = new_run_id();
    write_empty_seed(seed_tape, &spec, &run_id).await;
    let recorder = create_recorder_with_hooks(
        dest_tape,
        &spec,
        &run_id,
        sink.clone(),
        TapeIoHooks::default(),
    )
    .await;
    start_prepared(StartParams {
        declaration: declaration.clone(),
        sink,
        redactor: Arc::default(),
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: Some(ReplayTape::load(seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await
}

fn expected_cutoff_lifecycle() -> Vec<(&'static str, String)> {
    vec![
        ("starting", "alpha".to_owned()),
        ("handshaked", "alpha".to_owned()),
        ("starting", "beta".to_owned()),
        ("shutdown", "alpha".to_owned()),
        ("exit", "alpha".to_owned()),
    ]
}

#[tokio::test]
async fn deferred_mcp_run_cancel_mid_startup_drains_cleanly_and_replays_cutoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let files = TwoServerFiles::new(dir.path(), "cutoff", &mut pids);
    let declaration = files.plan(
        pids.script(),
        &[("FAKE_IGNORE_SIGTERM", "1")],
        &[("FAKE_IGNORE_SIGTERM", "1"), ("FAKE_HANG_TOOLS_LIST", "1")],
    );
    let script = vm(
        dir.path(),
        &declaration,
        "return (await ctx.agent.worker('go')).text;",
    )
    .await;
    let sink = Arc::new(InMemorySink::new());
    let interrupted = dir.path().join("interrupted.ndjson");
    let run = start_recorded_resume(
        &declaration,
        &dir.path().join("seed.ndjson"),
        &interrupted,
        sink.clone(),
    )
    .await;
    let (cancel, signal) = cancel_pair();
    let mut fut = std::pin::pin!(run.run(&script, &signal));
    tokio::select! {
        res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
        () = wait_for_file(&files.beta_ready, WAIT) => {},
    }
    let _ = (
        wait_for_pid(&files.alpha_pid, WAIT).await,
        wait_for_pid(&files.beta_pid, WAIT).await,
    );
    let cancelled_at = Instant::now();
    cancel.cancel();
    let done = timeout(GRACE_BOUND, fut).await.expect("run cancel bounded");
    assert!(cancelled_at.elapsed() <= GRACE_BOUND);
    assert_eq!(done.interrupt_stage, Some(InterruptStage::DuringScript));
    let (alpha_live, beta_live) = files
        .wait_all_dead(pids.script(), Duration::from_secs(2))
        .await;
    let live_lc = mcp_lifecycle(&sink.snapshot());
    assert_eq!(live_lc, expected_cutoff_lifecycle());
    let trailing = assert_trailing_shutdown_after_cutoff(&interrupted);
    assert_interrupted_replay_parity_and_local_cancel_withholding(
        &declaration,
        &script,
        &interrupted,
        (&live_lc, &trailing),
        (&files.alpha_spawns, &files.beta_spawns),
    )
    .await;
    assert_eq!(read_all_pids(&files.alpha_pid), alpha_live);
    assert_eq!(read_all_pids(&files.beta_pid), beta_live);
    pids.disarm();
}

async fn assert_interrupted_replay_parity_and_local_cancel_withholding(
    declaration: &Value,
    script: &ScriptVm,
    interrupted: &Path,
    expected: (&[(&'static str, String)], &[String]),
    spawns: (&Path, &Path),
) {
    let (live_lc, trailing) = expected;
    let (alpha_spawns, beta_spawns) = spawns;
    clear_file(alpha_spawns);
    clear_file(beta_spawns);
    let (_, no_cancel) = cancel_pair();
    let intact_sink = Arc::new(InMemorySink::new());
    let (intact_out, intact_cancelled) = replay_vm(
        declaration,
        script,
        interrupted,
        intact_sink.clone(),
        &no_cancel,
    )
    .await;
    assert!(!intact_out.ok && !intact_cancelled);
    assert_eq!(mcp_lifecycle(&intact_sink.snapshot()), live_lc);
    assert_eq!(count_lines(alpha_spawns), 0);
    assert_eq!(count_lines(beta_spawns), 0);

    let (local_cancel, local_signal) = cancel_pair();
    let cancel_sink = Arc::new(DispatchSink {
        on_node: Some(Box::new(move || local_cancel.cancel())),
        ..DispatchSink::default()
    });
    let (_, was_cancelled) = replay_vm(
        declaration,
        script,
        interrupted,
        cancel_sink.clone(),
        &local_signal,
    )
    .await;
    assert!(was_cancelled);
    let withheld = mcp_lifecycle(&cancel_sink.events.snapshot());
    for event_type in trailing {
        let kind = match event_type.as_str() {
            "mcp_server_shutting_down" => "shutdown",
            "mcp_server_exited" => "exit",
            other => panic!("unexpected trailing drain event: {other}"),
        };
        assert!(
            !withheld.iter().any(|(k, _)| *k == kind),
            "trailing event {event_type} was not withheld on local cancel: {withheld:?}"
        );
    }
}

fn hanging_mcp_plan(script: &Path, spawns: &Path, pid_file: &Path, ready: &Path) -> Value {
    json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 30},
        "agents": {"worker": mcp_agent(&["mcp.fixture.*"], 0)},
        "mcp_servers": {
            "fixture": mcp_server_cfg(
                script,
                &[
                    ("FAKE_SPAWN_LOG", spawns),
                    ("FAKE_PID_FILE", pid_file),
                    ("FAKE_TOOLS_LIST_READY", ready),
                ],
                &[("FAKE_HANG_TOOLS_LIST", "1")],
            ),
        },
    })
}

async fn setup_hanging_resume(
    dir: &Path,
    pids: &mut PidCleanup,
) -> (PreparedRun, Value, PathBuf, PathBuf) {
    let spawns = dir.join("spawns.log");
    let pid_file = pids.watch(dir.join("server.pid"));
    let ready = dir.join("tools_list.ready");
    let declaration = hanging_mcp_plan(pids.script(), &spawns, &pid_file, &ready);
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let seed_tape = dir.join("seed.ndjson");
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;
    let run = start_prepared(StartParams {
        declaration: declaration.clone(),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::default(),
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: None,
            replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    (run, declaration, pid_file, ready)
}

#[tokio::test]
async fn deferred_mcp_cancels_startup_before_before_terminal_hook() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let (run, _, pid_file, ready) = setup_hanging_resume(dir.path(), &mut pids).await;
    let (calls_tx, calls_rx) = mpsc::unbounded_channel();
    let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
    let (_, run_signal) = cancel_pair();
    let bt_entered = Arc::new(Notify::new());
    let bt_release = Arc::new(Notify::new());
    let bt_entered_hook = Arc::clone(&bt_entered);
    let bt_release_hook = Arc::clone(&bt_release);

    let mut fut = std::pin::pin!(run.run_with_drain(
        &run_signal,
        ManagedHooks {
            before_run_started: || Ok(()),
            start: |_| Ok(ScriptRun::external(calls_rx)),
            stop: || {},
            before_terminal: move || async move {
                bt_entered_hook.notify_one();
                bt_release_hook.notified().await;
            },
        },
    ));
    calls_tx
        .send(ScriptEvent::Call(external_agent_call(
            1,
            1,
            json!({"prompt": "hi"}),
            &reply_tx,
            CallControls::default(),
        )))
        .unwrap();
    tokio::select! {
        res = &mut fut => panic!("run exited before handshake blocked: {res:?}"),
        () = wait_for_file(&ready, WAIT) => {},
    }
    let _ = wait_for_pid(&pid_file, WAIT).await;
    calls_tx
        .send(ScriptEvent::Finished(Err(ScriptError::Cancelled)))
        .unwrap();
    tokio::select! {
        res = &mut fut => panic!("run exited before before_terminal parked: {res:?}"),
        entered = timeout(WAIT, bt_entered.notified()) => entered.unwrap(),
    }
    // Server must be cancelled and exit WHILE before_terminal is still blocked!
    wait_all_pids_dead(&pid_file, pids.script(), true, GRACE_BOUND).await;
    bt_release.notify_one();
    let done = timeout(WAIT, fut).await.unwrap();
    assert_eq!(done.interrupt_stage, Some(InterruptStage::DuringScript));
    wait_all_pids_dead(&pid_file, pids.script(), true, Duration::from_secs(2)).await;
    pids.disarm();
}

#[tokio::test]
async fn deferred_mcp_dropping_run_future_mid_handshake_terminates_child_within_grace() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    let (run, declaration, pid_file, ready) = setup_hanging_resume(dir.path(), &mut pids).await;
    let script = vm(
        dir.path(),
        &declaration,
        "return (await ctx.agent.worker('go')).text;",
    )
    .await;
    let (_, signal) = cancel_pair();
    let mut fut = Box::pin(run.run(&script, &signal));
    tokio::select! {
        res = &mut fut => panic!("run exited before handshake blocked: {res:?}"),
        () = wait_for_file(&ready, WAIT) => {},
    }
    let _ = wait_for_pid(&pid_file, WAIT).await;
    let dropped_at = Instant::now();
    drop(fut);
    wait_all_pids_dead(&pid_file, pids.script(), true, GRACE_BOUND).await;
    pids.disarm();
    assert!(dropped_at.elapsed() <= GRACE_BOUND);
}
