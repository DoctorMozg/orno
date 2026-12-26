//! What a run leaves behind when it ends, and how a strict replay treats a request that no
//! longer matches, wherever that request is compared with the recording.

use super::*;

const SECRET: &str = "panic-secret-fixture";

#[tokio::test]
async fn after_events_follow_the_terminal_event() {
    let vm = Vm::new(ONE);
    let lines = [
        vm.echo(1, "a", Some(vec![0, 1])),
        event_line("drain", Some(2), &mcp("mcp_server_shutting_down", "probe")),
        event_line("after", None, &mcp("mcp_server_exited", "probe")),
    ];

    let done = vm.tape(&lines, None).replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "probe shutting down",
            "run finished",
            "probe exited",
        ]
    );
}

/// A recording interrupted after the script returned: `echo a` had finished, `echo b` had not.
struct Interrupted {
    /// `echo#3` was still waiting for a slot when the run stopped.
    queued: bool,
    /// Calls carry their publication positions.
    ordered: bool,
}

impl Interrupted {
    fn lines(&self, vm: &Vm) -> Vec<Value> {
        let order = |positions: [u64; 2]| self.ordered.then(|| positions.to_vec());
        let mut end =
            json!({ "type": "interrupted", "stage": "after_script", "run_started": true });
        if self.queued {
            let (tx, _) = tokio::sync::mpsc::unbounded_channel();
            let hash = vm.hash(&external_cmd_call(3, 3, "c", tx));
            end["queued"] = json!([QueuedCall::new("echo#3", hash)]);
        }
        let mut second = vm.unsettled(2, "b", vec![2, 3]);
        if !self.ordered {
            second.as_object_mut().expect("call line").remove("order");
        }
        vec![vm.echo(1, "a", order([0, 1])), second, end]
    }
}

/// The recording had started the second call. These three pick the path that compares it.
#[rstest::rstest]
#[tokio::test]
async fn a_changed_started_call_is_refused_on_every_admission_path(
    #[values(false, true)] queued: bool,
    #[values(false, true)] ordered: bool,
    #[values(false, true)] over_limit: bool,
) {
    for (second, matches) in [("b", true), ("changed", false)] {
        let waiting = if queued { "ctx.cmd.echo([\"c\"]);" } else { "" };
        let mut vm = Vm::new(&format!(
            "await ctx.cmd.echo([\"a\"]); ctx.cmd.echo([\"{second}\"]); {waiting}"
        ));
        let lines = Interrupted { queued, ordered }.lines(&vm);
        if over_limit {
            let mut spec = (*vm.inputs.spec).clone();
            spec.budget.max_cmd_calls = Some(1);
            vm.inputs.spec = Arc::new(spec);
        }

        let done = vm.tape(&lines, None).replay().await;

        if !matches {
            done.assert_miss("echo#2", Some(ReplayTape::REQUEST_DIFFERS));
        } else if over_limit {
            assert!(
                matches!(
                    done.outcome.error,
                    Some(RunFailure::BudgetExceeded {
                        budget_kind: BudgetKind::CmdCalls
                    })
                ),
                "{:?}",
                done.outcome
            );
        } else {
            assert!(done.interrupted(), "{:?}", done.outcome);
            assert!(done.outcome.error.is_none(), "{:?}", done.outcome);
        }
    }
}

/// A managed run syncs its own recording. A standalone one leaves that to whoever opened it.
#[tokio::test]
async fn a_standalone_run_leaves_the_sync_to_its_caller() {
    let syncs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&syncs);
    let hooks = TapeIoHooks {
        before_sync: Some(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })),
        ..TapeIoHooks::default()
    };
    let mut vm = Vm::new("return 1;");
    let header = serde_json::from_value(synthetic_header()).expect("tape header");
    let recorder = TapeRecorder::create_with_hooks(
        &vm.dir.path().join("standalone.ndjson"),
        header,
        vm.sink.clone(),
        hooks,
    )
    .await
    .expect("recording is created");
    vm.runner = ScriptRunner::new(
        recorder.clone(),
        Arc::new(NodeRegistry::new()),
        Arc::default(),
        RunnerConfig::default(),
    );
    vm.inputs.tape.recorder = Some(recorder.clone());

    let done = vm.standalone().await;

    assert_eq!(done.labels, ["run started", "run finished"]);
    assert_eq!(syncs.load(Ordering::SeqCst), 0);
    recorder.finish().await.expect("recording is synced");
    assert_eq!(syncs.load(Ordering::SeqCst), 1);
}

struct PanickingExecutor;

#[async_trait::async_trait]
impl NodeExecutor for PanickingExecutor {
    async fn execute(&self, _: &str, _: &str, _: NodeRequest) -> Result<NodeResponse, NodeError> {
        panic!("lost {SECRET}");
    }
}

#[tokio::test]
async fn a_panicking_call_task_ends_the_run_and_is_recorded_as_unsettled() {
    let dir = tmp();
    let tape = dir.path().join("panic.ndjson");
    let redactor = Arc::new(Redactor::default());
    redactor.register(SECRET);
    let setup = TapeSetup {
        record_to: Some(tape.clone()),
        redactor: Some(redactor),
        agent_executor: Some(Arc::new(PanickingExecutor)),
        ..TapeSetup::default()
    };
    let fixture = script(
        &spec_json(&budget(1, 30)),
        "try { await ctx.agent.lens('hi'); } catch { return 'caught'; }",
    );

    let done = run_script_with(&fixture, FakeTransport::echo(), 1, setup).await;

    assert!(!done.outcome.ok);
    let Some(RunFailure::Internal { message }) = &done.outcome.error else {
        panic!("a panic must end the run: {:?}", done.outcome);
    };
    assert!(message.starts_with("a call task failed"), "{message}");
    assert_eq!(done.outcome.failed_nodes, ["lens#1"]);

    let kinds: Vec<_> = done.events.iter().map(|e| &e["event"]["type"]).collect();
    assert_eq!(
        kinds,
        [
            "run_started",
            "node_started",
            "node_finished",
            "run_finished"
        ]
    );
    let failure = &done.events[2]["event"]["failure"];
    assert_eq!(failure["kind"], "executor_error");
    let recorded = entries(&tape);
    let [_, call] = recorded.as_slice() else {
        panic!("one recorded call: {recorded:?}");
    };
    assert_eq!(call["node_id"], "lens#1");
    assert_eq!(call["result"], "unsettled");
    assert_eq!(&call["failure"], failure);

    let published = format!("{:?} {:?} {recorded:?}", done.outcome, done.events);
    assert!(published.contains("lost ***"), "{published}");
    assert!(!published.contains(SECRET), "{published}");
}
