//! Recordings with missing, torn or contradictory positions.

use super::*;
use crate::test_support::scoped_dispatch::scoped_dispatch;

const THREE: &str = "const out = [];\n\
    for (const arg of [\"a\", \"b\", \"c\"]) out.push((await ctx.cmd.echo([arg])).stdout);\n\
    return out;";
const UNUSED: &str = "run() finished before consuming the recorded calls";

#[test]
fn event_order_gap_is_refused() {
    let between = [
        call("cmd#1", Some(vec![0, 1])),
        drain(Some(3)),
        call("cmd#2", Some(vec![4, 5])),
    ];
    let refusal = strict_refusal(&between, None);
    assert!(refusal.contains("position 2 is missing"), "{refusal}");
    assert_masked(&refusal);

    let trailing = [
        call("cmd#1", Some(vec![0, 1])),
        call("cmd#2", Some(vec![2, 3])),
        drain(Some(5)),
    ];
    let refusal = strict_refusal(&trailing, None);
    assert!(refusal.contains("position 4 is missing"), "{refusal}");
    assert_masked(&refusal);
}

#[tokio::test]
async fn orderless_calls_follow_the_position_invariant() {
    let vm = Vm::new(TWO);
    let orderless = vec![vm.echo(1, "a", None), vm.echo(2, "b", None)];
    let mut tape = load(&orderless, None, OnMiss::Fail);
    assert!(tape.take_publications().is_empty());
    let done = vm.tape(&orderless, None).replay().await;
    assert!(done.outcome.ok, "{:?}", done.outcome);

    let vm = Vm::new(TWO);
    let mut control = vec![vm.echo(1, "a", None), vm.echo(2, "b", None)];
    control.push(event_line(
        "drain",
        Some(0),
        &mcp("mcp_server_shutting_down", "probe"),
    ));
    control.push(event_line(
        "drain",
        Some(1),
        &mcp("mcp_server_exited", "probe"),
    ));
    let drained: Vec<_> = load(&control, None, OnMiss::Fail)
        .run_events(TapePhase::Drain)
        .map(|event| serde_json::to_value(event).expect("event JSON")["type"].clone())
        .collect();
    assert_eq!(
        drained,
        [
            json!("mcp_server_shutting_down"),
            json!("mcp_server_exited")
        ]
    );
    let done = vm.tape(&control, None).replay().await;
    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "echo#2 started",
            "echo#2 finished",
            "probe shutting down",
            "probe exited",
            "run finished",
        ]
    );

    let calls = [call("cmd#1", None), call("cmd#2", None)];
    for (positions, expected) in [
        ([4, 5], "position 0 is missing"),
        ([0, 2], "position 1 is missing"),
        ([0, 0], "position 0 is used twice"),
    ] {
        let mut lines = calls.to_vec();
        lines.extend(positions.map(|position| drain(Some(position))));
        let refusal = strict_refusal(&lines, None);
        assert!(refusal.contains(expected), "{refusal}");
        assert_masked(&refusal);
    }
}

#[tokio::test]
async fn orderless_calls_withhold_positioned_events() {
    let vm = Vm::new(TWO);
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        drain(Some(2)),
        vm.echo(2, "b", None),
    ];
    for on_miss in [OnMiss::Fail, OnMiss::GoLive] {
        let tape = load(&lines, None, on_miss);
        assert_eq!(tape.run_events(TapePhase::Drain).count(), 0, "{on_miss:?}");
    }

    let done = vm.tape(&lines, None).replay().await;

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

#[test]
fn malformed_call_order_withholds_positioned_events() {
    let lines = [
        call("cmd#1", Some(vec![0])),
        drain(Some(1)),
        call("cmd#2", Some(vec![2, 3])),
    ];
    let tape = load(&lines, None, OnMiss::Fail);
    assert_eq!(tape.unused(), 2);
    assert_eq!(tape.run_events(TapePhase::Drain).count(), 0);
}

/// Collects the `withheld` field of each warning.
struct Withheld(Arc<std::sync::Mutex<Vec<u64>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Withheld {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        let mut count = None;
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                if field.name() == "withheld" {
                    count = format!("{value:?}").parse().ok();
                }
            },
        );
        if let Some(count) = count {
            self.0.lock().unwrap().push(count);
        }
    }
}

fn withheld_warnings(lines: &[Value]) -> Vec<u64> {
    use tracing_subscriber::prelude::*;

    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::registry().with(Withheld(seen.clone()));
    tracing::dispatcher::with_default(&scoped_dispatch(subscriber), || {
        load(lines, None, OnMiss::Fail)
    });
    Arc::try_unwrap(seen)
        .expect("the subscriber is dropped")
        .into_inner()
        .expect("warnings lock")
}

#[test]
fn withheld_shutdown_events_are_logged_with_their_count() {
    let partial = [
        call("cmd#1", Some(vec![0, 1])),
        drain(Some(2)),
        drain(Some(3)),
        call("cmd#2", None),
    ];
    assert_eq!(withheld_warnings(&partial), [2]);

    let ordered = [
        call("cmd#1", Some(vec![0, 1])),
        drain(Some(2)),
        call("cmd#2", Some(vec![3, 4])),
    ];
    assert!(withheld_warnings(&ordered).is_empty());
}

const TORN_SECOND: &str = "{\"type\":\"call\",\"node_id\":\"echo#2\",\"or";

#[tokio::test]
async fn torn_final_call_keeps_complete_entries_and_withholds_trailing_events() {
    let lines_for = |vm: &Vm| vec![vm.echo(1, "a", Some(vec![0, 1])), drain(Some(2))];
    let vm = Vm::new(TWO);
    let tape = load(&lines_for(&vm), Some(TORN_SECOND), OnMiss::Fail);
    assert_eq!(tape.unused(), 1);
    assert_eq!(tape.run_events(TapePhase::Drain).count(), 0);

    let lines = lines_for(&vm);
    let two = vm.tape(&lines, Some(TORN_SECOND)).replay().await;
    two.assert_miss("echo#2", None);
    assert!(!two.has("probe starting"), "{:?}", two.labels);

    let vm = Vm::new(ONE);
    let lines = lines_for(&vm);
    let one = vm.tape(&lines, Some(TORN_SECOND)).replay().await;
    assert!(one.outcome.ok, "{:?}", one.outcome);
    assert!(!one.has("probe starting"), "{:?}", one.labels);
}

#[test]
fn torn_final_call_after_a_retained_gap_is_refused() {
    let lines = [call("echo#2", Some(vec![1, 3])), drain(Some(2))];
    let torn = Some("{\"type\":\"call\",\"node_id\":\"echo#1\",\"or");
    let refusal = strict_refusal(&lines, torn);
    assert!(refusal.contains("position 0 is missing"), "{refusal}");
    assert_masked(&refusal);
    assert_eq!(load(&lines, torn, OnMiss::GoLive).unused(), 1);
}

#[test]
fn call_only_torn_tail_after_a_retained_gap_is_refused() {
    let lines = [call("cmd#2", Some(vec![1, 2]))];
    let torn = Some("{\"type\":\"call\",\"node_id\":\"cmd#1\",\"or");
    let refusal = strict_refusal(&lines, torn);
    assert!(refusal.contains("position 0 is missing"), "{refusal}");
    assert_eq!(load(&lines, torn, OnMiss::GoLive).unused(), 1);
}

#[tokio::test]
async fn torn_tail_after_a_contiguous_call_prefix_still_replays() {
    let torn = Some("{\"type\":\"call\",\"node_id\":\"echo#3\",\"or");
    let lines_for = |vm: &Vm| {
        vec![
            vm.echo(1, "a", Some(vec![0, 1])),
            vm.echo(2, "b", Some(vec![2, 3])),
        ]
    };
    let vm = Vm::new(TWO);
    let mut tape = load(&lines_for(&vm), torn, OnMiss::Fail);
    assert_eq!(tape.unused(), 2);
    assert_eq!(tape.take_publications().len(), 4);

    let lines = lines_for(&vm);
    let two = vm.tape(&lines, torn).replay().await;
    assert!(two.outcome.ok, "{:?}", two.outcome);

    let vm = Vm::new(THREE);
    let lines = lines_for(&vm);
    let three = vm.tape(&lines, torn).replay().await;
    three.assert_miss("echo#3", None);
    assert!(three.has("echo#2 finished"), "{:?}", three.labels);
}

#[tokio::test]
async fn a_gapped_recording_resumes_live_from_the_gap() {
    let make = || script(&spec_json(&budget(8, 30)), LOOP);
    let dir = tmp();
    let full = dir.path().join("full.ndjson");
    let recorded = record(&make(), FakeTransport::echo(), &full).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    let all = entries(&full);
    let second = all
        .iter()
        .find(|line| line["node_id"] == "lens#2")
        .expect("second call");
    let gap = second["order"][0].as_u64().expect("start position");
    let kept: Vec<_> = all
        .iter()
        .filter(|line| line["node_id"] != "lens#2")
        .cloned()
        .collect();
    let gapped = dir.path().join("gapped.ndjson");
    write_tape_entries(&kept, &gapped);

    let err = ReplayTape::load(&gapped, OnMiss::Fail).expect_err("a gap is refused");
    assert!(
        err.to_string()
            .contains(&format!("position {gap} is missing")),
        "{err}"
    );

    let transport = FakeTransport::echo();
    let out = dir.path().join("out.ndjson");
    let setup = TapeSetup {
        record_to: Some(out.clone()),
        replay: Some(ReplayTape::load(&gapped, OnMiss::GoLive).expect("resume loads it")),
        ..TapeSetup::default()
    };
    let resumed = run_script_with(&make(), transport.clone(), 1, setup).await;
    assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
    assert_eq!(transport.prompts().len(), 2, "lens#2 and lens#3 run live");
    let ids: Vec<_> = entries(&out)
        .iter()
        .filter_map(|line| line["node_id"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(ids, ["lens#1", "lens#2", "lens#3"]);

    let silent = FakeTransport::new(|_| panic!("strict replay reached the model"));
    let again = replay(&make(), silent.clone(), &out, OnMiss::Fail).await;
    assert!(again.outcome.ok, "{:?}", again.outcome);
    assert!(silent.prompts().is_empty());
}

#[tokio::test]
async fn cleared_schedule_withholds_positioned_events() {
    let vm = Vm::new(TWO);
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        drain(Some(2)),
        vm.unsettled(2, "b", vec![3, 4]),
        json!({
            "type": "interrupted", "stage": "after_script", "run_started": false,
            "queued": [QueuedCall::new("echo#3", "h".into())],
        }),
    ];

    let done = vm.tape(&lines, None).external(Vec::new()).await;

    done.assert_miss(
        "<run>",
        Some("the recording cannot establish the call order for queued replay"),
    );
    assert!(!done.has("probe starting"), "{:?}", done.labels);
}

#[test]
fn resume_load_drops_recorded_run_events() {
    let lines = [
        event_line("before", None, &starting("first")),
        call("cmd#1", Some(vec![0, 1])),
        event_line("drain", Some(2), &starting("mid")),
        call("cmd#2", Some(vec![3, 4])),
        event_line("drain", Some(5), &mcp("mcp_server_exited", "tail")),
        event_line("after", None, &starting("last")),
    ];

    let resume = load(&lines, None, OnMiss::GoLive);
    for phase in [TapePhase::Before, TapePhase::Drain, TapePhase::After] {
        assert_eq!(resume.run_events(phase).count(), 0, "{phase:?}");
    }

    let strict = load(&lines, None, OnMiss::Fail);
    assert_eq!(strict.run_events(TapePhase::Before).count(), 1);
    assert_eq!(strict.run_events(TapePhase::After).count(), 1);
    let drained: Vec<_> = strict.run_events(TapePhase::Drain).collect();
    assert!(
        matches!(drained.as_slice(), [Event::McpServerExited { server, .. }] if server == "tail"),
        "{drained:?}"
    );
}

#[tokio::test]
async fn strict_replay_with_unused_calls_is_a_replay_miss() {
    let vm = Vm::new(ONE);
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        vm.echo(2, "b", Some(vec![2, 3])),
    ];

    let done = vm.tape(&lines, None).replay().await;

    done.assert_miss("<run>", Some(UNUSED));
    assert_eq!(
        done.labels,
        [
            "run started",
            "echo#1 started",
            "echo#1 finished",
            "run finished"
        ]
    );
}

#[tokio::test]
async fn strict_replay_script_error_with_unused_calls_keeps_the_exception() {
    let vm = Vm::new("await ctx.cmd.echo([\"a\"]); throw new Error(\"boom\");");
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        vm.echo(2, "b", Some(vec![2, 3])),
    ];

    let done = vm.tape(&lines, None).replay().await;

    assert!(
        matches!(&done.outcome.error, Some(RunFailure::Exception { message, .. })
            if message.contains("boom")),
        "{:?}",
        done.outcome
    );
}

#[tokio::test]
async fn strict_replay_unawaited_started_call_is_not_unused() {
    let vm = Vm::new("ctx.cmd.echo([\"a\"]); return \"early\";");
    let lines = vec![vm.echo(1, "a", Some(vec![0, 1]))];

    let done = vm.tape(&lines, None).replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!("early")));
    let echo: Vec<_> = done
        .labels
        .iter()
        .filter(|label| label.starts_with("echo#1"))
        .collect();
    assert_eq!(echo, ["echo#1 started", "echo#1 finished"]);
}

#[tokio::test]
async fn two_call_tape_consumed_completes() {
    let vm = Vm::new(TWO);
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        vm.echo(2, "b", Some(vec![2, 3])),
    ];

    let done = vm.tape(&lines, None).replay().await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert_eq!(done.outcome.output, Some(json!(["a", "b"])));
}

#[tokio::test]
async fn before_script_tape_with_unconsumed_calls_withholds_its_shutdown_events() {
    let marker = json!({ "type": "interrupted", "stage": "before_script", "run_started": true });
    let vm = Vm::new(ONE);
    let lines = vec![
        vm.echo(1, "a", Some(vec![0, 1])),
        event_line("drain", Some(2), &mcp("mcp_server_exited", "probe")),
        marker.clone(),
    ];

    let done = vm.tape(&lines, None).replay().await;

    assert!(!done.has("probe exited"), "{:?}", done.labels);
    assert_eq!(done.labels, ["run started", "run finished"]);

    // The same event and marker without a recorded call still publish.
    let control = [
        event_line("drain", Some(0), &mcp("mcp_server_exited", "probe")),
        marker,
    ];
    let done = Vm::new(ONE).tape(&control, None).replay().await;
    assert!(done.interrupted(), "{:?}", done.outcome);
    assert_eq!(done.labels, ["run started", "probe exited", "run finished"]);
}

#[test]
fn shared_call_position_beside_shutdown_events_is_refused() {
    for (orders, expected) in [
        ([vec![0, 2], vec![1, 2]], "position 2 is used twice"),
        ([vec![0, 1], vec![0, 2]], "position 0 is used twice"),
    ] {
        let [first, second] = orders;
        let calls = [call("cmd#1", Some(first)), call("cmd#2", Some(second))];
        let mut lines = calls.to_vec();
        lines.push(drain(Some(3)));

        let refusal = strict_refusal(&lines, None);
        assert!(refusal.contains(expected), "{refusal}");
        assert_masked(&refusal);

        // Without shutdown events the shared position keeps loading strictly.
        assert_eq!(load(&calls, None, OnMiss::Fail).unused(), 2, "{expected}");
        assert_eq!(load(&lines, None, OnMiss::GoLive).unused(), 2, "{expected}");
    }
}

#[rstest::rstest]
#[case::between_calls(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![3, 4]))], 2)]
#[case::before_the_first_call(vec![("cmd#1", Some(vec![1, 2]))], 0)]
#[case::partial_order(
    vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", None), ("cmd#3", Some(vec![4, 5]))],
    2
)]
#[case::malformed_order(vec![("cmd#1", Some(vec![0, 1])), ("cmd#2", Some(vec![5, 3]))], 2)]
fn call_only_position_gap_is_refused(
    #[case] calls: Vec<(&str, Option<Vec<u64>>)>,
    #[case] missing: u64,
) {
    let lines: Vec<_> = calls
        .into_iter()
        .map(|(id, order)| call(id, order))
        .collect();
    let refusal = strict_refusal(&lines, None);
    assert!(
        refusal.contains(&format!("position {missing} is missing")),
        "{refusal}"
    );
    assert_masked(&refusal);
}
