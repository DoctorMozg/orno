//! Strict matching of queued calls against the recorded queue.

use super::*;

fn strict_fifo_fixture(
    dir: &Path,
    lines: Vec<Value>,
    queued_id: &str,
    queued_hash: String,
) -> ReplayTape {
    let path = dir.join("strict-fifo.ndjson");
    let mut entries = vec![synthetic_header()];
    entries.extend(lines);
    entries.push(json!({
        "type": "interrupted",
        "stage": "after_script",
        "run_started": true,
        "queued": [QueuedCall::new(queued_id, queued_hash)],
    }));
    write_tape_entries(&entries, &path);
    let replay = ReplayTape::load(&path, OnMiss::Fail).expect("valid strict FIFO tape");
    assert!(!replay.has_insufficient_after_script_timeline());
    replay
}

#[tokio::test]
async fn strict_fifo_masks_unproved_identity_at_empty_cap_probe() {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    let (replies_tx, mut replies) = mpsc::unbounded_channel();
    let cutoff = external_cmd_call(1, 1, "cutoff", replies_tx.clone());
    let queued = external_cmd_call(2, 2, "queued", replies_tx.clone());
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![synthetic_simple_call(
            "echo#1",
            &cutoff_hash,
            json!("unsettled"),
            Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
            None,
        )],
        "echo#2",
        queued_hash,
    ));
    let mut driver = Driver::new(&runner, &inputs);
    for call in [cutoff, queued] {
        assert!(driver.admit(call).is_none());
        assert!(driver.start_ready().await.is_none());
    }
    let replay = driver.replay.as_ref().unwrap();
    assert_eq!(replay.unused(), 0);
    assert!(replay.next_queued_call().is_none());
    let original = admission_events(&sink);
    let unproved = external_agent_call(3, PRIVATE_SECOND, 1, "unproved", replies_tx);
    let admission = driver
        .env
        .guard
        .admission(&unproved, &unproved.node_id(), false, None);
    let miss = replay
        .check_after_script_queue_at_call_limit(
            &driver.env,
            &unproved,
            &admission,
            driver.admissions.pending.by_id.len(),
        )
        .expect_err("empty cap probe must be a miss");
    assert_eq!(admission_events(&sink), original);
    assert_eq!(driver.budget.tokens_used(), 0);
    assert!(replies.try_recv().is_err());
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
    assert_eq!(miss.reason, ReplayTape::MISSING_CALL);
    assert_eq!(
        miss.node_id, "<run>",
        "unproved cap identity must be masked"
    );
}

#[derive(Clone, Copy)]
enum StrictCustomSlot {
    WrongId,
    LargeResult,
    LargeInput,
    RecordedRejection,
    Valid,
}

#[rstest::rstest]
#[case::wrong_id(StrictCustomSlot::WrongId)]
#[case::large_result(StrictCustomSlot::LargeResult)]
#[case::large_input(StrictCustomSlot::LargeInput)]
#[case::recorded_rejection(StrictCustomSlot::RecordedRejection)]
#[case::valid(StrictCustomSlot::Valid)]
#[tokio::test]
async fn strict_fifo_validates_started_slot_before_consumption(
    #[case] scenario: StrictCustomSlot,
    #[values(false, true)] ordered: bool,
) {
    use crate::node::CustomNodeRequest;
    use tokio::sync::mpsc;

    let dir = tmp();
    let executor = Arc::new(AdmissionExecutor::default());
    let sink = Arc::new(InMemorySink::new());
    let (mut runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        Arc::default(),
    );
    runner.config.max_node_output_bytes = 64;
    Arc::get_mut(&mut runner.registry)
        .unwrap()
        .register_custom("fixture", executor.clone())
        .unwrap();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let recorded_id = if matches!(scenario, StrictCustomSlot::WrongId) {
        "custom/fixture#2"
    } else {
        "custom/fixture#1"
    };
    let oversized = json!("x".repeat(65));
    let payload = if matches!(
        scenario,
        StrictCustomSlot::LargeInput | StrictCustomSlot::RecordedRejection
    ) {
        oversized.clone()
    } else {
        json!("input")
    };
    let call = HostCall::external_custom(
        fixture_id(1),
        CustomNodeRequest {
            name: "fixture".into(),
            payload,
        },
        1,
        None,
        reply_to.clone(),
    )
    .unwrap();
    let cutoff = external_cmd_call(2, 1, "cutoff", reply_to.clone());
    let queued = external_cmd_call(3, 2, "queued", reply_to);
    let (hash, _) = hashes_for_call(&runner, &inputs, &call);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let recorded_failure =
        json!({"kind": "executor_error", "error": "custom input exceeds 64 bytes"});
    let (result, failure) = match scenario {
        StrictCustomSlot::LargeResult => (json!({"resolved": oversized}), None),
        StrictCustomSlot::RecordedRejection => (
            json!({"rejected": {"name": "OrnoError", "kind": "executor_error",
                "message": "custom input exceeds 64 bytes"}}),
            Some(recorded_failure),
        ),
        _ => (json!({"resolved": "ok"}), None),
    };
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![
            synthetic_call_line(SyntheticCallSpec {
                node_id: recorded_id,
                request_hash: &hash,
                result,
                failure,
                usage: CallUsage {
                    total_tokens: 3,
                    input_tokens: 3,
                    ..CallUsage::default()
                },
                events: vec![],
                order: ordered.then(|| vec![0, 1]),
            }),
            synthetic_simple_call(
                "echo#1",
                &cutoff_hash,
                json!("unsettled"),
                Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                ordered.then(|| vec![2, 3]),
            ),
        ],
        "echo#2",
        queued_hash,
    ));
    let mut driver = Driver::new(&runner, &inputs);
    let admission = driver
        .env
        .guard
        .admission(&call, &call.node_id(), false, None);
    let cap = driver
        .replay
        .as_ref()
        .unwrap()
        .check_started_slot_at_call_limit(
            &driver.env,
            &call,
            &admission,
            ordered.then_some(recorded_id),
        );
    let valid = matches!(
        scenario,
        StrictCustomSlot::Valid | StrictCustomSlot::RecordedRejection
    );
    assert_eq!(cap.is_ok(), valid);
    assert_eq!(driver.replay.as_ref().unwrap().unused(), 2);
    assert!(driver.admit(call).is_none());
    let end = driver.start_ready().await;
    let replay = driver.replay.as_ref().unwrap();
    if valid {
        assert!(end.is_none());
        assert_eq!(replay.unused(), 1);
        assert_eq!(driver.budget.tokens_used(), 3);
        let reply = replies.try_recv().expect("one replayed reply");
        assert_eq!(reply.ok, matches!(scenario, StrictCustomSlot::Valid));
        assert_eq!(admission_events(&sink).len(), 2);
    } else {
        assert!(matches!(end, Some(End::ReplayMiss(_))));
        assert_eq!(driver.budget.tokens_used(), 0);
        assert!(admission_events(&sink).is_empty());
        assert_eq!(
            replay.unused(),
            2,
            "failed validation must retain the candidate"
        );
        assert!(replay.tape().has_ordinary_call(recorded_id));
        if ordered {
            assert_eq!(
                replay.front_start_node_id(),
                Some(recorded_id),
                "failed validation must retain the next Start",
            );
        }
    }
    assert!(replies.try_recv().is_err(), "unexpected extra reply");
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

const STRUCTURED_REPLAY_REGISTRATION: &str = "fixture-structured-registration";

type PreparationHook = Box<dyn FnOnce() + Send>;

/// Runs its hook when the first agent input is ready.
struct OnPreparation(std::sync::Mutex<Option<PreparationHook>>);

impl DriverObserver for OnPreparation {
    fn input_prepared(&self) {
        let hook = self.0.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[derive(Clone, Copy)]
enum StructuredRegistration {
    None,
    DuringPreparation,
    BeforeStart,
    BeforeCap,
}

#[rstest::rstest]
#[case::no_registration(StructuredRegistration::None)]
#[case::register_during_preparation(StructuredRegistration::DuringPreparation)]
#[case::register_before_start(StructuredRegistration::BeforeStart)]
#[case::register_before_cap(StructuredRegistration::BeforeCap)]
#[tokio::test]
async fn strict_fifo_structured_request_uses_current_matcher(#[case] when: StructuredRegistration) {
    use crate::test_support::rerun;

    // A deadlock blocks the test thread, so only another process can put a limit on it.
    if matches!(when, StructuredRegistration::DuringPreparation) && !rerun::is_rerun() {
        let test = rerun::current_test!() + "::case_2_register_during_preparation";
        let child = tokio::process::Command::from(rerun::command(&test))
            .kill_on_drop(true)
            .output();
        let out = tokio::time::timeout(Duration::from_secs(6), child)
            .await
            .expect("structured replay blocked registration")
            .expect("start structured replay fixture");
        rerun::assert_passed(&test, &out);
        return;
    }
    run_strict_structured_fixture(when).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "covers the same structured request at each matcher transition"
)]
async fn run_strict_structured_fixture(when: StructuredRegistration) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let sink = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let redactor = Arc::new(Redactor::default());
    let registered = Arc::new(Redactor::default());
    for matcher in [&redactor, &registered] {
        matcher.register("fixture-preexisting-match");
    }
    registered.register(STRUCTURED_REPLAY_REGISTRATION);
    let (mut runner, mut inputs) = admission_runner(
        sink.clone(),
        ScriptTape::default(),
        &executor,
        redactor.clone(),
    );
    let (reference, _) = admission_runner(
        Arc::new(InMemorySink::new()),
        ScriptTape::default(),
        &executor,
        registered,
    );
    let mut plan = inputs.plan_value.clone();
    plan["agents"][PRIVATE_FIRST]["middleware"]["pii"]["fields"] = json!([
        {"id": "fixture-field", "pointer": "/input/pii", "action": "redact"}
    ]);
    inputs.spec = Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap());
    inputs.plan_value = plan;
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let call = HostCall::external(
        fixture_id(41),
        crate::script::CallRequest {
            kind: HostKind::Agent,
            name: PRIVATE_FIRST.into(),
            seq: 1,
            payload: json!({
                "prompt": "inspect",
                "input": {"message": STRUCTURED_REPLAY_REGISTRATION, "pii": "fixture field"},
            }),
            metadata: CallMetadata::default(),
        },
        reply_to.clone(),
    )
    .unwrap();
    let (original, refusal) = hashes_for_call(&runner, &inputs, &call);
    let (updated, _) = hashes_for_call(&reference, &inputs, &call);
    assert_ne!(
        original, updated,
        "registration changes the structured request"
    );
    let cutoff = external_cmd_call(42, 1, "cutoff", reply_to.clone());
    let queued = external_cmd_call(43, 2, "queued", reply_to);
    let (cutoff_hash, _) = hashes_for_call(&runner, &inputs, &cutoff);
    let (queued_hash, _) = hashes_for_call(&runner, &inputs, &queued);
    let (cutoff_id, cutoff_hash) = if matches!(
        when,
        StructuredRegistration::BeforeStart | StructuredRegistration::BeforeCap
    ) {
        ("privacy-refusal:41", refusal)
    } else {
        ("echo#1", cutoff_hash)
    };
    let ordinary = if matches!(when, StructuredRegistration::None) {
        original
    } else {
        updated
    };
    inputs.tape.replay = Some(strict_fifo_fixture(
        dir.path(),
        vec![
            synthetic_simple_call(
                &call.node_id(),
                &ordinary,
                json!({"resolved": "fixture reply"}),
                None,
                None,
            ),
            synthetic_simple_call(
                cutoff_id,
                &cutoff_hash,
                json!("unsettled"),
                Some(json!({"kind": "cancelled", "reason": "recorded cutoff"})),
                None,
            ),
        ],
        "echo#2",
        queued_hash,
    ));
    if matches!(when, StructuredRegistration::DuringPreparation) {
        let writer = redactor.clone();
        runner.observer = Arc::new(OnPreparation(std::sync::Mutex::new(Some(Box::new(
            move || {
                let (sent, done) = std::sync::mpsc::sync_channel(1);
                let writer = std::thread::spawn(move || {
                    writer.register(STRUCTURED_REPLAY_REGISTRATION);
                    sent.send(()).unwrap();
                });
                done.recv_timeout(Duration::from_secs(2)).expect(
                    "registration must complete while strict structured preparation is paused",
                );
                writer.join().unwrap();
            },
        )))));
    }

    let mut driver = Driver::new(&runner, &inputs);
    if matches!(when, StructuredRegistration::BeforeCap) {
        let recorded_refusal = driver
            .env
            .guard
            .admission(&call, &call.node_id(), true, None);
        redactor.register(STRUCTURED_REPLAY_REGISTRATION);
        let end = driver
            .replay
            .as_ref()
            .unwrap()
            .check_started_slot_at_call_limit(&driver.env, &call, &recorded_refusal, None)
            .map_or_else(End::ReplayMiss, |()| End::Breach(BudgetKind::AgentCalls));
        assert_structured_ambiguity(end, &driver, &sink, &mut replies);
    } else {
        assert!(driver.admit(call).is_none());
        if matches!(when, StructuredRegistration::BeforeStart) {
            redactor.register(STRUCTURED_REPLAY_REGISTRATION);
            let end = driver
                .start_ready()
                .await
                .expect("current matcher makes both domains exact");
            assert_structured_ambiguity(end, &driver, &sink, &mut replies);
        } else {
            assert!(driver.start_ready().await.is_none());
            assert_eq!(
                replies.try_recv().expect("valid ordinary reply").value,
                "fixture reply"
            );
            assert_eq!(driver.replay.as_ref().unwrap().unused(), 1);
            assert_eq!(admission_events(&sink).len(), 2);
        }
    }
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

fn assert_structured_ambiguity(
    end: End,
    driver: &Driver<'_>,
    sink: &InMemorySink,
    replies: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>,
) {
    let End::ReplayMiss(miss) = end else {
        panic!("current ordinary and refusal matches must be ambiguous");
    };
    assert_eq!(miss.node_id, "<run>");
    assert_eq!(miss.reason, ReplayTape::AMBIGUOUS_IDENTITY);
    assert_eq!(driver.replay.as_ref().unwrap().unused(), 2);
    assert_eq!(driver.budget.tokens_used(), 0);
    assert!(admission_events(sink).is_empty());
    assert!(replies.try_recv().is_err());
}
