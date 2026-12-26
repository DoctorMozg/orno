//! The recording committed before cleanup and the terminal event.

use super::*;

const CANARY: &str = "fixture-only-sync-canary";
const SERVER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif msg["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"result":result}), flush=True)
"#;

#[derive(Default)]
struct DrainGate {
    events: InMemorySink,
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl EventSink for DrainGate {
    async fn record(&self, event: Event) {
        let hold = matches!(event, Event::McpServerShuttingDown { .. });
        self.events.record(event).await;
        if hold {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

fn worktree_before_terminal(sink: &InMemorySink) -> PathBuf {
    let events = sink.snapshot();
    let mut path = None;
    for envelope in events {
        match envelope.event {
            Event::WorktreeCreated { path: created, .. } => path = Some(PathBuf::from(created)),
            Event::RunFinished { .. } => panic!("terminal event overtook the managed drain"),
            _ => {},
        }
    }
    let path = path.expect("worktree was created");
    assert!(
        path.is_dir(),
        "worktree disappeared early: {}",
        path.display()
    );
    path
}

#[derive(Clone, Copy)]
enum Interruption {
    None,
    Drain,
    Sync,
}

#[tokio::test]
async fn managed_recording_commits_at_drain_then_cleans_and_flushes_before_terminal() {
    for (interrupt, fail_sync) in [
        (Interruption::None, false),
        (Interruption::Drain, false),
        (Interruption::Drain, true),
        (Interruption::Sync, false),
        (Interruption::None, true),
    ] {
        Box::pin(check_managed_recording(interrupt, fail_sync)).await;
    }
}

#[tokio::test]
async fn cancellation_during_drain_after_failed_dispatch_stays_before_script() {
    let fixture = managed_fixture(TapeIoHooks::default()).await;
    let (cancel, signal) = cancel_pair();
    let mut completion = Box::pin(fixture.run.run_with(
        |_| Err(orno_core::error::ScriptError::VmUnavailable),
        &signal,
        || {},
    ));
    tokio::select! {
        result = &mut completion => panic!("completed before the managed drain: {result:?}"),
        reached = timeout(STEP, fixture.sink.entered.notified()) => reached.unwrap(),
    }
    cancel.cancel();
    fixture.sink.release.notify_one();
    let completion = timeout(STEP, completion).await.unwrap();
    assert_eq!(
        completion.interrupt_stage,
        Some(InterruptStage::BeforeScript)
    );
    assert_eq!(completion.outcome.failed_nodes, ["<interrupted>"]);
    let tape = ReplayTape::load(&fixture.tape, OnMiss::Fail).unwrap();
    assert_eq!(tape.interrupt_stage(), completion.interrupt_stage);
    assert_eq!(tape.interrupted_run_started(), Some(true));
    assert_eq!(tape.unused(), 0);
}

struct SyncGate {
    entered: oneshot::Receiver<()>,
    release: mpsc::Sender<()>,
}

fn terminal_sync_gate(fail_sync: bool) -> (SyncGate, TapeIoHooks) {
    let (enter, entered) = oneshot::channel();
    let (release, held) = mpsc::channel();
    let enter = Mutex::new(Some(enter));
    let held = Mutex::new(held);
    let hooks = TapeIoHooks {
        before_sync: Some(Arc::new(move || {
            let sender = enter.lock().unwrap().take().expect("one terminal sync");
            sender.send(()).expect("sync observer");
            held.lock()
                .unwrap()
                .recv_timeout(STEP)
                .map_err(io::Error::other)?;
            if fail_sync {
                return Err(io::Error::other(format!(
                    "terminal sync failed for {CANARY}"
                )));
            }
            Ok(())
        })),
        ..TapeIoHooks::default()
    };
    (SyncGate { entered, release }, hooks)
}

struct Fixture {
    vm: ScriptVm,
    run: PreparedRun,
    sink: Arc<DrainGate>,
    tape: PathBuf,
    _dir: tempfile::TempDir,
}

#[expect(
    clippy::too_many_lines,
    reason = "fixture provisions Git, the VM, the MCP server and tape"
)]
async fn managed_fixture(hooks: TapeIoHooks) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "--quiet"]);
    git(
        dir.path(),
        &["commit", "--quiet", "--allow-empty", "-m", "Fixture"],
    );
    let mut declaration = plan(&agent("openai", &["mcp.fixture.*"]));
    declaration["git"] = json!({"repo": ".", "max_worktrees": 1});
    declaration["mcp_servers"] = json!({
        "fixture": {"transport":"stdio", "command":["python3","-c",SERVER], "effect":"read_only"},
    });
    let vm = vm(
        dir.path(),
        &declaration,
        r#"
            await ctx.worktree.create({name: "candidate"});
            return (await ctx.agent.worker("hello")).text;
        "#,
    )
    .await;
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let sink = Arc::new(DrainGate::default());
    let redactor = Arc::new(Redactor::default());
    redactor.register(CANARY);
    let preparation = RunBuilder::new(spec, sink.clone(), redactor)
        .with_base_dir(dir.path())
        .with_transport(Arc::new(ScriptedTransport::new(vec![paid_reply()])))
        .preflight(&BTreeMap::new())
        .unwrap();
    let run_id = new_run_id();
    let tape = dir.path().join("managed.ndjson");
    let recorder = TapeRecorder::create_with_hooks(
        &tape,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "pipeline.js".to_owned(),
                blake3: vm.entry_blake3().to_owned(),
            }),
            run_id: run_id.clone(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: None,
            refused: None,
        },
        sink.clone(),
        hooks,
    )
    .await
    .unwrap();
    let run = preparation
        .start(
            bindings(
                run_id,
                ScriptTape {
                    recorder: Some(recorder),
                    replay: None,
                },
            ),
            pending(),
        )
        .await
        .unwrap();
    Fixture {
        vm,
        run,
        sink,
        tape,
        _dir: dir,
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "assertions follow the drain, cleanup and durable sync boundaries"
)]
async fn check_managed_recording(interrupt: Interruption, fail_sync: bool) {
    let (gate, hooks) = terminal_sync_gate(fail_sync);
    let fixture = managed_fixture(hooks).await;
    let (cancel, signal) = cancel_pair();
    let mut result = std::pin::pin!(fixture.run.run(&fixture.vm, &signal));
    tokio::select! {
        result = &mut result => panic!("finished before drain: {result:?}"),
        reached = timeout(STEP, fixture.sink.entered.notified()) => reached.unwrap(),
    }
    let path = worktree_before_terminal(&fixture.sink.events);
    let interrupted = matches!(interrupt, Interruption::Drain);
    if interrupted {
        cancel.cancel();
    }
    fixture.sink.release.notify_one();
    tokio::select! {
        result = &mut result => panic!("finished before durable sync: {result:?}"),
        reached = timeout(STEP, gate.entered) => reached.unwrap().unwrap(),
    }
    if matches!(interrupt, Interruption::Sync) {
        cancel.cancel();
    }
    let tape = ReplayTape::load(&fixture.tape, OnMiss::Fail).expect("read page-cache tape");
    assert_eq!(
        tape.interrupt_stage(),
        interrupted.then_some(InterruptStage::AfterScript)
    );
    assert_eq!(tape.interrupted_run_started(), interrupted.then_some(true));
    assert_eq!(tape.run_events(TapePhase::Drain).count(), 2);
    assert_eq!(path.exists(), interrupted);
    assert!(
        fixture
            .sink
            .events
            .snapshot()
            .iter()
            .all(|event| !matches!(event.event, Event::RunFinished { .. }))
    );

    gate.release.send(()).unwrap();
    let completion = timeout(STEP, result).await.unwrap();
    assert_eq!(completion.outcome.ok, !interrupted && !fail_sync);
    assert_eq!(completion.interrupt_stage, tape.interrupt_stage());
    assert_eq!(completion.recording_error.is_some(), fail_sync);
    if let Some(error) = completion.recording_error {
        assert!(error.to_string().contains("terminal sync failed"));
        assert!(!error.to_string().contains(CANARY));
    }
    let events = fixture.sink.events.snapshot();
    assert!(matches!(
        &events[events.len() - 2].event,
        Event::McpServerExited { .. }
    ));
    let terminals: Vec<_> = events
        .iter()
        .filter_map(|item| {
            if let Event::RunFinished {
                ok,
                error,
                output,
                failed_nodes,
                kept_worktrees,
                usage,
                ..
            } = &item.event
            {
                Some((ok, error, output, failed_nodes, kept_worktrees, usage))
            } else {
                None
            }
        })
        .collect();
    let [(ok, error, output, failed, kept, usage)] = terminals.as_slice() else {
        panic!("{events:?}")
    };
    assert_eq!(**ok, !interrupted && !fail_sync);
    assert_eq!(usage.total_tokens, 7);
    assert_eq!(usage.cost_usd, Some(0.000_007));
    assert_eq!(output.is_none(), interrupted || fail_sync);
    assert_eq!(error.is_some(), fail_sync && !interrupted);
    if interrupted {
        assert_eq!(*failed, &["<interrupted>"]);
        assert_eq!(*kept, &[path.display().to_string()]);
    } else {
        assert!(kept.is_empty());
    }
}
