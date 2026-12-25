//! Run events replay at their recorded position or not at all.

use super::*;

fn two_calls_around_an_event(vm: &Vm, second: &str) -> Vec<Value> {
    vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        drain(Some(2)),
        vm.echo(2, second, Some(vec![3, 4])),
    ]
}

fn cmd_node(finished: bool) -> Event {
    let (run_id, node_id, node_kind) = ("run_test".into(), "cmd#1".into(), "cmd".into());
    if finished {
        Event::NodeFinished {
            run_id,
            node_id,
            node_kind,
            metadata: CallMetadata::default(),
            ok: true,
            failure: None,
        }
    } else {
        Event::NodeStarted {
            run_id,
            node_id,
            node_kind,
            metadata: CallMetadata::default(),
        }
    }
}

#[tokio::test]
async fn recorder_positions_a_drain_run_event() {
    use super::super::tape::FinishedCall;

    let dir = tmp();
    let path = dir.path().join("positions.ndjson");
    let recorder = tests::test_recorder(&path, Arc::new(InMemorySink::new())).await;
    recorder
        .record(Event::RunStarted {
            run_id: "run_test".into(),
            orno_version: "test".into(),
        })
        .await;
    recorder.record(cmd_node(false)).await;
    recorder
        .record(Event::McpServerStarting {
            run_id: "run_test".into(),
            server: "probe".into(),
            transport: "stdio".into(),
        })
        .await;
    recorder.record(cmd_node(true)).await;
    recorder.complete(FinishedCall {
        node_id: "cmd#1".into(),
        metadata: CallMetadata::default(),
        request_hash: "h".into(),
        failure: None,
        result: CallResult::Resolved(json!(null)),
        usage: CallUsage::default(),
        terminal_succeeded: false,
    });
    recorder
        .record(Event::RunFinished {
            run_id: "run_test".into(),
            ok: true,
            failed_nodes: Vec::new(),
            output: None,
            error: None,
            kept_worktrees: Vec::new(),
            usage: RunUsage::default(),
        })
        .await;
    recorder.finish().await.expect("write tape");

    let lines = crate::util::read_tape::<Value>(&path).expect("read tape");
    let event = lines
        .iter()
        .find(|line| line["type"] == "run_event")
        .expect("run event line");
    assert_eq!(event["phase"], "drain");
    assert_eq!(event["position"], 1);
    let call = lines
        .iter()
        .find(|line| line["type"] == "call")
        .expect("call line");
    assert_eq!(call["order"], json!([0, 2]));
}

#[tokio::test]
async fn strict_replay_places_a_mid_run_event_between_calls() {
    let vm = Vm::new(TWO);
    let lines = two_calls_around_an_event(&vm, "b");

    let done = vm.tape(&lines, None).replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "probe starting",
            "echo#2 started",
            "echo#2 finished",
            "run finished",
        ]
    );
}

#[tokio::test]
async fn mid_run_event_publishes_before_the_finish_it_precedes() {
    let vm = Vm::new(
        "const [a, b] = await Promise.all([ctx.cmd.echo([\"a\"]), ctx.cmd.echo([\"b\"])]);\n\
         return [a.stdout, b.stdout];",
    );
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 2])),
        vm.echo(2, "b", Some(vec![1, 4])),
        drain(Some(3)),
    ];

    let done = vm.tape(&lines, None).replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!(["a", "b"])));
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#2 started",
            "echo#1 finished",
            "probe starting",
            "echo#2 finished",
            "run finished",
        ]
    );
}

#[tokio::test]
async fn standalone_replay_drops_mid_run_events_and_still_completes() {
    let vm = Vm::new(TWO);
    let lines = two_calls_around_an_event(&vm, "b");

    let done = vm.tape(&lines, None).standalone().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "echo#2 started",
            "echo#2 finished",
            "run finished",
        ]
    );
}

#[tokio::test]
async fn early_miss_never_publishes_a_later_mid_run_event() {
    let vm = Vm::new(&TWO.replacen("[\"a\"]", "[\"changed\"]", 1));
    let lines = two_calls_around_an_event(&vm, "b");

    let done = vm.tape(&lines, None).replay().await;

    done.assert_miss("echo#1", None);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[tokio::test]
async fn miss_after_a_started_call_never_publishes_a_later_mid_run_event() {
    let vm =
        Vm::new("return await Promise.all([ctx.cmd.echo([\"a\"]), ctx.cmd.echo([\"changed\"])]);");
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 2])),
        vm.echo(2, "b", Some(vec![1, 4])),
        drain(Some(3)),
    ];

    let done = vm.tape(&lines, None).replay().await;

    done.assert_miss("echo#2", None);
    assert!(done.has("echo#1 cancelled"), "{:?}", done.labels);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[tokio::test]
async fn trailing_event_publishes_after_a_complete_replay() {
    let vm = Vm::new(TWO);
    let lines = two_calls_then_an_event(&vm);
    let vm = vm.tape(&lines, None);
    let tape = vm.inputs.tape.replay.as_ref().expect("loaded tape");
    assert_eq!(tape.run_events(TapePhase::Drain).count(), 1);

    let done = vm.replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "echo#2 started",
            "echo#2 finished",
            "probe starting",
            "run finished",
        ]
    );
}

#[tokio::test]
async fn trailing_event_is_withheld_after_a_second_call_miss() {
    let vm = Vm::new(&TWO.replacen("[\"b\"]", "[\"changed\"]", 1));
    let lines = two_calls_then_an_event(&vm);

    let done = vm.tape(&lines, None).replay().await;

    done.assert_miss("echo#2", None);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[tokio::test]
async fn trailing_event_is_withheld_after_a_script_error_with_unused_calls() {
    let vm = Vm::new("await ctx.cmd.echo([\"a\"]); throw new Error(\"boom\");");
    let lines = two_calls_then_an_event(&vm);

    let done = vm.tape(&lines, None).replay().await;

    assert!(
        matches!(&done.outcome.error, Some(RunFailure::Exception { message, .. })
            if message.contains("boom")),
        "{:?}",
        done.outcome
    );
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[tokio::test]
async fn local_cancel_after_every_recorded_finish_withholds_the_trailing_event() {
    let vm = Vm::new(
        "await ctx.cmd.echo([\"a\"]); await ctx.cmd.echo([\"b\"]); await new Promise(() => {});",
    );
    let lines = two_calls_then_an_event(&vm);
    let vm = vm.tape(&lines, None);
    let (handle, signal) = cancel_pair();
    vm.sink.cancel_after("echo#2", handle);

    let done = vm.replay_with(&signal).await;

    assert!(done.cancelled, "{:?}", done.outcome);
    assert!(done.interrupted(), "{:?}", done.outcome);
    assert!(done.has("echo#1 finished"), "{:?}", done.labels);
    assert!(done.has("echo#2 finished"), "{:?}", done.labels);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
    assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
}

/// The `strict_exact_run_event` tape with a managed VM in place of the external host.
fn reached_fifo_tape(vm: &Vm) -> Vec<Value> {
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    let cutoff = external_agent_call(1, PRIVATE_FIRST, 1, "cutoff", tx.clone());
    let queued = external_cmd_call(3, 2, "queue", tx);
    let cutoff_id = cutoff.node_id();
    vec![
        vm.echo(1, "probe", Some(vec![1, 2])),
        drain(Some(3)),
        synthetic_call_line(SyntheticCallSpec {
            node_id: &cutoff_id,
            request_hash: &vm.hash(&cutoff),
            result: json!("unsettled"),
            failure: Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
            usage: CallUsage::default(),
            events: vec![Event::LlmRequestStarted {
                run_id: ADMISSION_RUN.into(),
                node_id: cutoff_id.clone(),
                provider: "fixture".into(),
                model: "fixture".into(),
                prompt_excerpt: "cutoff".into(),
                system_excerpt: None,
                effort: None,
            }],
            order: Some(vec![0, 4, 5]),
        }),
        json!({
            "type": "interrupted", "stage": "after_script", "run_started": true,
            "queued": [QueuedCall::new("echo#2", vm.hash(&queued))],
        }),
    ]
}

fn reached_fifo_vm() -> Vm {
    Vm::new(&format!(
        "void ctx.agent.{PRIVATE_FIRST}('cutoff');\n\
         const reply = await ctx.cmd.echo(['probe']);\n\
         void ctx.cmd.echo(['queue']);\n\
         return reply.stdout;"
    ))
}

#[tokio::test]
async fn reached_fifo_publishes_the_run_event_without_a_cancel() {
    let vm = reached_fifo_vm();
    let lines = reached_fifo_tape(&vm);

    let done = vm.tape(&lines, None).replay().await;

    assert!(!done.cancelled, "{:?}", done.outcome);
    assert!(done.interrupted(), "{:?}", done.outcome);
    let at = |label: &str| {
        done.labels
            .iter()
            .position(|seen| seen == label)
            .unwrap_or_else(|| panic!("{label} missing: {:?}", done.labels))
    };
    assert!(
        at("echo#1 finished") < at("probe starting"),
        "{:?}",
        done.labels
    );
    assert!(
        at("probe starting") < at(&format!("{PRIVATE_FIRST}#1 cancelled")),
        "{:?}",
        done.labels
    );
}

#[tokio::test]
async fn cancel_signal_at_the_reached_fifo_withholds_the_run_event() {
    let vm = reached_fifo_vm();
    let lines = reached_fifo_tape(&vm);
    let vm = vm.tape(&lines, None);
    let (handle, signal) = cancel_pair();
    vm.sink.cancel_after("echo#1", handle);

    let done = vm.replay_with(&signal).await;

    assert!(done.cancelled, "{:?}", done.outcome);
    assert!(done.interrupted(), "{:?}", done.outcome);
    assert!(
        done.has(&format!("{PRIVATE_FIRST}#1 cancelled")),
        "{:?}",
        done.labels
    );
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[tokio::test]
async fn unproven_cutoff_never_publishes_a_head_run_event() {
    let vm = Vm::new(ONE);
    let lines = vec![
        drain(Some(0)),
        vm.unsettled(1, "a", vec![1, 2]),
        json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
    ];

    let done = vm
        .tape(&lines, None)
        .external(vec![ScriptEvent::Finished(Ok(None))])
        .await;

    done.assert_miss("<run>", None);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
    assert!(!done.has("echo#1 started"), "{:?}", done.labels);
}

fn before_script_shutdown() -> Vec<Value> {
    vec![
        event_line("drain", Some(0), &mcp("mcp_server_shutting_down", "probe")),
        event_line("drain", Some(1), &mcp("mcp_server_exited", "probe")),
        json!({ "type": "interrupted", "stage": "before_script", "run_started": true }),
    ]
}

#[tokio::test]
async fn before_script_started_tape_publishes_its_shutdown_events() {
    let done = Vm::new(ONE)
        .tape(&before_script_shutdown(), None)
        .replay()
        .await;

    assert!(done.interrupted(), "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "probe shutting down",
            "probe exited",
            "run finished"
        ]
    );
}

#[test]
fn before_script_and_call_less_tapes_are_not_exempt_from_gaps() {
    let before_script = [
        event_line("drain", Some(0), &mcp("mcp_server_shutting_down", "probe")),
        event_line("drain", Some(2), &mcp("mcp_server_exited", "probe")),
        json!({ "type": "interrupted", "stage": "before_script", "run_started": true }),
    ];
    let refusal = strict_refusal(&before_script, None);
    assert!(refusal.contains("position 1 is missing"), "{refusal}");
    assert_masked(&refusal);

    let call_less = [drain(Some(1))];
    let refusal = strict_refusal(&call_less, None);
    assert!(refusal.contains("position 0 is missing"), "{refusal}");
    assert_masked(&refusal);
}

#[tokio::test]
async fn prestart_cancel_withholds_before_script_shutdown_events() {
    let vm = Vm::new(ONE).tape(&before_script_shutdown(), None);
    let (handle, signal) = cancel_pair();
    handle.cancel();

    let done = vm.replay_with(&signal).await;

    assert!(done.interrupted(), "{:?}", done.outcome);
    assert_eq!(done.labels, ["run started", "run finished"]);
}

#[test]
fn unpositioned_drain_event_is_refused() {
    let lines = [call("cmd#1", Some(vec![0, 1])), drain(None)];
    let refusal = strict_refusal(&lines, None);
    assert!(
        refusal.contains("a shutdown event has no position"),
        "{refusal}"
    );
    assert_masked(&refusal);
}

#[test]
fn unpositioned_before_and_after_events_still_load_strictly() {
    let lines = [
        event_line("before", None, &starting("probe")),
        call("cmd#1", Some(vec![0, 1])),
        event_line("after", None, &starting("probe")),
    ];
    let tape = load(&lines, None, OnMiss::Fail);
    assert_eq!(tape.run_events(TapePhase::Before).count(), 1);
    assert_eq!(tape.run_events(TapePhase::After).count(), 1);
}

#[test]
fn positioned_event_outside_drain_is_refused() {
    let lines = [
        event_line("before", Some(0), &starting("probe")),
        call("cmd#1", Some(vec![1, 2])),
    ];
    let refusal = strict_refusal(&lines, None);
    assert!(
        refusal.contains("a positioned event is outside the shutdown phase"),
        "{refusal}"
    );
}

#[test]
fn duplicate_position_is_refused() {
    let beside = [call("cmd#1", Some(vec![0, 1])), drain(Some(1))];
    assert!(strict_refusal(&beside, None).contains("position 1 is used twice"));

    let twice = [
        call("cmd#1", Some(vec![0, 1])),
        drain(Some(2)),
        drain(Some(2)),
    ];
    assert!(strict_refusal(&twice, None).contains("position 2 is used twice"));
}
