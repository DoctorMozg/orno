//! Shutting servers down within one deadline.

use super::*;

const SINGLE_DEADLINE_BOUND: Duration = Duration::from_millis(6500);

struct StalledDrainSink {
    events: InMemorySink,
    shutdown_delay: Duration,
    shutdown_entered: Notify,
    shutdown_seen: Arc<AtomicBool>,
    park_exited: bool,
    exited_entered: Notify,
    exited_seen: Arc<AtomicBool>,
    exited_release: Notify,
    exited_dropped: Arc<AtomicBool>,
    late_after_finalize: Arc<AtomicUsize>,
    finalized: Arc<AtomicBool>,
}

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn is_mcp_event(event: &Event) -> bool {
    matches!(
        event,
        Event::McpServerStarting { .. }
            | Event::McpServerHandshaked { .. }
            | Event::McpServerCrashed { .. }
            | Event::McpServerShuttingDown { .. }
            | Event::McpServerExited { .. }
    )
}

#[async_trait]
impl EventSink for StalledDrainSink {
    async fn record(&self, event: Event) {
        if is_mcp_event(&event) && self.finalized.load(Ordering::SeqCst) {
            self.late_after_finalize.fetch_add(1, Ordering::SeqCst);
        }
        match &event {
            Event::McpServerShuttingDown { .. } if !self.shutdown_delay.is_zero() => {
                self.shutdown_seen.store(true, Ordering::SeqCst);
                self.shutdown_entered.notify_one();
                tokio::time::sleep(self.shutdown_delay).await;
            },
            Event::McpServerExited { .. } if self.park_exited => {
                let _guard = DropFlag(Arc::clone(&self.exited_dropped));
                self.exited_seen.store(true, Ordering::SeqCst);
                self.exited_entered.notify_one();
                self.exited_release.notified().await;
                if self.finalized.load(Ordering::SeqCst) {
                    self.late_after_finalize.fetch_add(1, Ordering::SeqCst);
                }
            },
            _ => {},
        }
        self.events.record(event).await;
    }
}

impl StalledDrainSink {
    fn new(shutdown_delay: Duration, park_exited: bool) -> Arc<Self> {
        Arc::new(Self {
            events: InMemorySink::new(),
            shutdown_delay,
            shutdown_entered: Notify::new(),
            shutdown_seen: Arc::new(AtomicBool::new(false)),
            park_exited,
            exited_entered: Notify::new(),
            exited_seen: Arc::new(AtomicBool::new(false)),
            exited_release: Notify::new(),
            exited_dropped: Arc::new(AtomicBool::new(false)),
            late_after_finalize: Arc::new(AtomicUsize::new(0)),
            finalized: Arc::new(AtomicBool::new(false)),
        })
    }
}

struct CaseASetup {
    files: TwoServerFiles,
    sink: Arc<StalledDrainSink>,
    run: PreparedRun,
}

async fn setup_drain_case_a(dir: &Path, pids: &mut PidCleanup) -> CaseASetup {
    let files = TwoServerFiles::new(dir, "case_a", pids);
    let declaration = files.plan(pids.script(), &[], &[("FAKE_HANG_TOOLS_LIST", "1")]);
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let seed_tape = dir.join("case_a_seed.ndjson");
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;
    let sink = StalledDrainSink::new(Duration::from_secs(10), false);
    let run = start_prepared(StartParams {
        declaration,
        sink: sink.clone(),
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
    CaseASetup { files, sink, run }
}

fn assert_case_a_bounds(
    sink: &StalledDrainSink,
    t_shutdown_entered: &std::sync::OnceLock<Instant>,
    t_before_drain: &std::sync::OnceLock<Instant>,
) {
    assert!(
        sink.shutdown_seen.load(Ordering::SeqCst),
        "McpServerShuttingDown was never entered"
    );
    let t_shutdown = *t_shutdown_entered
        .get()
        .expect("before_terminal did not observe McpServerShuttingDown");
    let t_before = *t_before_drain
        .get()
        .expect("before_terminal did not finish before drain");
    assert!(
        t_shutdown.elapsed() <= SINGLE_DEADLINE_BOUND,
        "single SHUTDOWN_GRACE exceeded from cancellation: {:?}",
        t_shutdown.elapsed()
    );
    assert!(
        t_before.elapsed() <= Duration::from_millis(3800),
        "drain started fresh 5s window after before_terminal: {:?}",
        t_before.elapsed()
    );
}

async fn run_drain_case_a(dir: &Path, pids: &mut PidCleanup) {
    let setup = setup_drain_case_a(dir, pids).await;
    let (calls_tx, calls_rx) = mpsc::unbounded_channel();
    let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
    let (_, run_signal) = cancel_pair();
    let t_shutdown_entered = Arc::new(std::sync::OnceLock::new());
    let t_before_drain = Arc::new(std::sync::OnceLock::new());
    let sink_bt = setup.sink.clone();
    let t_shutdown_bt = Arc::clone(&t_shutdown_entered);
    let t_before_bt = Arc::clone(&t_before_drain);
    let mut fut = std::pin::pin!(setup.run.run_with_drain(
        &run_signal,
        ManagedHooks {
            before_run_started: || Ok(()),
            start: |_| Ok(ScriptRun::external(calls_rx)),
            stop: || {},
            before_terminal: move || async move {
                timeout(WAIT, sink_bt.shutdown_entered.notified())
                    .await
                    .expect("McpServerShuttingDown did not start before before_terminal");
                let _ = t_shutdown_bt.set(Instant::now());
                tokio::time::sleep(Duration::from_millis(2500)).await;
                let _ = t_before_bt.set(Instant::now());
            },
        },
    ));
    send_agent_call(
        &calls_tx,
        1,
        json!({"prompt": "hi"}),
        &reply_tx,
        CallControls::default(),
    );
    tokio::select! {
        res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
        () = wait_for_file(&setup.files.beta_ready, WAIT) => {},
    }
    let _ = (
        wait_for_pid(&setup.files.alpha_pid, WAIT).await,
        wait_for_pid(&setup.files.beta_pid, WAIT).await,
    );
    calls_tx.send(ScriptEvent::Finished(Ok(None))).unwrap();
    timeout(WAIT, fut)
        .await
        .expect("single SHUTDOWN_GRACE exceeded in case (a)");
    assert_case_a_bounds(&setup.sink, &t_shutdown_entered, &t_before_drain);
    setup
        .files
        .wait_all_dead(pids.script(), Duration::from_secs(2))
        .await;
}

fn before_sync_finalize_probe(
    exited_dropped: &Arc<AtomicBool>,
    finalized: &Arc<AtomicBool>,
) -> (Arc<AtomicBool>, Arc<AtomicBool>, TapeIoHooks) {
    let before_sync_ran = Arc::new(AtomicBool::new(false));
    let dropped_before_sync = Arc::new(AtomicBool::new(false));
    let check = Arc::clone(exited_dropped);
    let mark_finalized = Arc::clone(finalized);
    let ran = Arc::clone(&before_sync_ran);
    let seen = Arc::clone(&dropped_before_sync);
    let hooks = TapeIoHooks {
        before_sync: Some(Arc::new(move || {
            mark_finalized.store(true, Ordering::SeqCst);
            ran.store(true, Ordering::SeqCst);
            seen.store(check.load(Ordering::SeqCst), Ordering::SeqCst);
            Ok(())
        })),
        ..TapeIoHooks::default()
    };
    (before_sync_ran, dropped_before_sync, hooks)
}

struct CaseBSetup {
    files: TwoServerFiles,
    sink: Arc<StalledDrainSink>,
    before_sync_ran: Arc<AtomicBool>,
    dropped_before_sync: Arc<AtomicBool>,
    run: PreparedRun,
}

async fn setup_drain_case_b(dir: &Path, pids: &mut PidCleanup) -> CaseBSetup {
    let files = TwoServerFiles::new(dir, "case_b", pids);
    let declaration = files.plan(
        pids.script(),
        &[("FAKE_IGNORE_SIGTERM", "1")],
        &[("FAKE_HANG_TOOLS_LIST", "1")],
    );
    let spec = PipelineSpec::from_plan_value(declaration.clone(), &[]).unwrap();
    let seed_tape = dir.join("case_b_seed.ndjson");
    let rec_tape = dir.join("case_b_rec.ndjson");
    let run_id = new_run_id();
    write_empty_seed(&seed_tape, &spec, &run_id).await;
    let sink = StalledDrainSink::new(Duration::ZERO, true);
    let (before_sync_ran, dropped_before_sync, hooks) =
        before_sync_finalize_probe(&sink.exited_dropped, &sink.finalized);
    let recorder = create_recorder_with_hooks(&rec_tape, &spec, &run_id, sink.clone(), hooks).await;
    let run = start_prepared(StartParams {
        declaration,
        sink: sink.clone(),
        redactor: Arc::default(),
        transport: Arc::new(ScriptedTransport::new(vec![])),
        run_id,
        tape: ScriptTape {
            recorder: Some(recorder),
            replay: Some(ReplayTape::load(&seed_tape, OnMiss::GoLive).unwrap()),
        },
        max_parallel: 2,
    })
    .await;
    CaseBSetup {
        files,
        sink,
        before_sync_ran,
        dropped_before_sync,
        run,
    }
}

// End-to-end check at the PreparedRun boundary; WU-1's unit test inside
// `deferred_mcp.rs` additionally tests `handle.abort()` directly against a
// `pending::<()>()` init task.
async fn run_drain_case_b(dir: &Path, pids: &mut PidCleanup) {
    let setup = setup_drain_case_b(dir, pids).await;
    let (calls_tx, calls_rx) = mpsc::unbounded_channel();
    let (reply_tx, _reply_rx) = mpsc::unbounded_channel();
    let (_, signal) = cancel_pair();
    let mut fut = std::pin::pin!(setup.run.run_with(
        |_| Ok(ScriptRun::external(calls_rx)),
        &signal,
        || {},
    ));
    send_agent_call(
        &calls_tx,
        1,
        json!({"prompt": "hi"}),
        &reply_tx,
        CallControls::default(),
    );
    tokio::select! {
        res = &mut fut => panic!("run exited before beta blocked: {res:?}"),
        () = wait_for_file(&setup.files.beta_ready, WAIT) => {},
    }
    let _ = (
        wait_for_pid(&setup.files.alpha_pid, WAIT).await,
        wait_for_pid(&setup.files.beta_pid, WAIT).await,
    );
    let drain_started = Instant::now();
    calls_tx.send(ScriptEvent::Finished(Ok(None))).unwrap();
    tokio::select! {
        res = &mut fut => panic!("run exited before McpServerExited parked: {res:?}"),
        entered = timeout(WAIT, setup.sink.exited_entered.notified()) => entered.unwrap(),
    }
    let done = timeout(GRACE_BOUND, fut)
        .await
        .expect("drain cut parked McpServerExited within SHUTDOWN_GRACE");
    assert!(drain_started.elapsed() <= SINGLE_DEADLINE_BOUND);
    assert!(done.recording_error.is_none());
    setup.sink.exited_release.notify_waiters();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(setup.sink.exited_seen.load(Ordering::SeqCst));
    assert!(setup.before_sync_ran.load(Ordering::SeqCst));
    assert!(
        setup.dropped_before_sync.load(Ordering::SeqCst),
        "parked McpServerExited future was not unwound before finish_recording"
    );
    assert_eq!(setup.sink.late_after_finalize.load(Ordering::SeqCst), 0);
    setup
        .files
        .wait_all_dead(pids.script(), Duration::from_secs(2))
        .await;
}

#[tokio::test]
async fn deferred_mcp_drain_single_deadline_and_abort_before_tape_finalization() {
    let dir = tempfile::tempdir().unwrap();
    let mut pids = PidCleanup::new(dir.path());
    Box::pin(run_drain_case_a(dir.path(), &mut pids)).await;
    Box::pin(run_drain_case_b(dir.path(), &mut pids)).await;
    pids.disarm();
}
