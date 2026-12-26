//! A deadline that passes after the last recorded call.

use super::*;

#[tokio::test]
async fn host_deadline_after_every_recorded_finish_withholds_the_trailing_event() {
    let mut vm = Vm::new(
        "await ctx.cmd.echo([\"a\"]); await ctx.cmd.echo([\"b\"]); await new Promise(() => {});",
    );
    let lines = two_calls_then_an_event(&vm);
    // One second of the plan's 30 s remains; the script then blocks until the host timer fires.
    vm.inputs.started_at = Instant::now()
        .checked_sub(Duration::from_secs(29))
        .expect("monotonic clock is past 29 s");
    let mut vm = vm.tape(&lines, None);
    // The driver timer is the only deadline source: the VM watchdog's timeout is held.
    let probe = Arc::new(DeadlineProbe {
        run: DeadlineRun::AwaitProbe,
        source: DeadlineWinner::Driver,
        cancel_at_deadline: None,
        trace: std::sync::Mutex::new(DeadlineTrace::default()),
    });

    vm.runner.observer = probe.clone();
    let done = vm.replay().await;

    let trace = probe.trace.lock().unwrap();
    assert_eq!(trace.sent_replies, ["echo#1", "echo#2"]);
    assert_eq!(trace.candidates, [DeadlineWinner::Driver]);
    assert_eq!(trace.selected, [DeadlineWinner::Driver]);
    assert!(!done.cancelled, "{:?}", done.outcome);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{:?}",
        done.outcome
    );
    assert!(done.has("echo#1 finished"), "{:?}", done.labels);
    assert!(done.has("echo#2 finished"), "{:?}", done.labels);
    assert!(!done.has("probe starting"), "{:?}", done.labels);
    assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
}

const CUSTOM: &str = "custom/fixture#1";

/// Holds one call's start publication until `hold_until`, when set.
#[derive(Default)]
struct LateStartSink {
    events: InMemorySink,
    hold_until: std::sync::OnceLock<Instant>,
}

#[async_trait::async_trait]
impl EventSink for LateStartSink {
    async fn record(&self, event: Event) {
        let hold = matches!(&event, Event::NodeStarted { node_id, .. } if node_id == CUSTOM);
        self.events.record(event).await;
        if hold && let Some(until) = self.hold_until.get() {
            tokio::time::sleep_until(*until).await;
        }
    }
}

/// A synthetic during-script recording: the custom call at [0, 1], then a drain at 2.
fn custom_recording(dir: &Path, hash: &str) -> ReplayTape {
    let lines = [
        synthetic_call_line(SyntheticCallSpec {
            node_id: CUSTOM,
            request_hash: hash,
            result: json!({"resolved": "ok"}),
            failure: None,
            usage: CallUsage::default(),
            events: vec![],
            order: Some(vec![0, 1]),
        }),
        drain(Some(2)),
        json!({ "type": "interrupted", "stage": "during_script", "run_started": true }),
    ];
    let path = write(dir, &lines, None);
    ReplayTape::load(&path, OnMiss::Fail).expect("strict recording loads")
}

/// Leaves one second; ordered replay skips `start_call`, and the held start
/// publication carries the clock past the deadline before settlement.
fn expire_while_starting(inputs: &mut ScriptRunInputs, sink: &LateStartSink) {
    let timeout = inputs.plan_value["budget"]["timeout_secs"]
        .as_u64()
        .map(Duration::from_secs)
        .expect("plan timeout");
    let remaining = timeout
        .checked_sub(Duration::from_secs(1))
        .expect("plan timeout exceeds one second");
    inputs.started_at = Instant::now()
        .checked_sub(remaining)
        .expect("monotonic clock is past the plan timeout");
    let deadline = inputs.started_at + timeout;
    sink.hold_until
        .set(deadline + Duration::from_millis(5))
        .expect("hold set once");
}

/// Strict replay, by an external host, of a during-script recording whose only
/// call is a custom call, followed by one shutdown event. With `expire`, the host
/// clock passes the run deadline while the call's start publishes.
async fn custom_clock_replay(expire: bool) -> Replayed {
    use crate::node::CustomNodeRequest;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(LateStartSink::default());
    let (mut runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    Arc::get_mut(&mut runner.registry)
        .unwrap()
        .register_custom("fixture", executor.clone())
        .unwrap();
    let (reply_to, _replies) = tokio::sync::mpsc::unbounded_channel();
    let call = HostCall::external_custom(
        fixture_id(1),
        CustomNodeRequest {
            name: "fixture".into(),
            payload: json!("input"),
        },
        1,
        None,
        reply_to,
    )
    .unwrap();
    let (hash, _) = hashes_for_call(&runner, &inputs, &call);
    inputs.tape.replay = Some(custom_recording(dir.path(), &hash));
    if expire {
        expire_while_starting(&mut inputs, &sink);
    }
    let (events, incoming) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(call))
        .expect("queue the custom call");
    let outcome = tokio::time::timeout(
        SETTLE,
        runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    )
    .await
    .expect("external replay settles");
    drop(events);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
    Replayed {
        outcome,
        cancelled: false,
        labels: labels(&sink.events),
    }
}

#[tokio::test(start_paused = true)]
async fn custom_clock_expiry_after_the_last_recorded_call_withholds_the_trailing_event() {
    let done = custom_clock_replay(true).await;

    // The start published, so the recorded entry was consumed before the clock check.
    assert!(done.has(&format!("{CUSTOM} started")), "{:?}", done.labels);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{:?}",
        done.outcome
    );
    assert!(!done.has("probe starting"), "{:?}", done.labels);
    assert_eq!(done.labels.last().map(String::as_str), Some("run finished"));
}

#[tokio::test]
async fn custom_call_replayed_within_the_clock_publishes_the_trailing_event() {
    let done = custom_clock_replay(false).await;

    assert!(done.interrupted(), "{:?}", done.outcome);
    let at = |label: &str| {
        done.labels
            .iter()
            .position(|seen| seen == label)
            .unwrap_or_else(|| panic!("{label} missing: {:?}", done.labels))
    };
    assert!(
        at(&format!("{CUSTOM} finished")) < at("probe starting"),
        "{:?}",
        done.labels
    );
    assert!(
        at("probe starting") < at("run finished"),
        "{:?}",
        done.labels
    );
}
