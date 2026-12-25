//! Admission of external calls: duplicates, refusals and call limits.

use super::*;
use crate::test_support::scoped_dispatch::scoped_dispatch;

#[rstest::rstest]
#[case::publication_id([
    AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
])]
#[case::requested_id([
    AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
    AdmissionRequest::agent(73, PRIVATE_FIRST, 1, "privacy-refusal:73"),
    AdmissionRequest::agent(73, PRIVATE_SECOND, 2, "privacy-refusal:73"),
])]
#[case::built_in_id([
    AdmissionRequest::command(81, 1, "echo#1"),
    AdmissionRequest::command(82, 1, "echo#1"),
    AdmissionRequest::command(83, 2, "echo#2"),
])]
#[tokio::test]
async fn duplicate_admission_leaves_unused_identity_and_budget_for_strict_replay(
    #[case] attempts: [AdmissionRequest; 3],
) {
    let [first, duplicate, follow_up] = attempts;
    let dir = tmp();
    let path = dir.path().join("admission.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = TapeRecorder::create(
        &path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "external.js".into(),
                blake3: "0".repeat(64),
            }),
            run_id: ADMISSION_RUN.into(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: Some("0".repeat(64)),
            refused: None,
        },
        memory.clone(),
    )
    .await
    .expect("open ordered recording");
    let fixture = Arc::new(AdmissionExecutor::default());
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let with_collision = [(first, false), (duplicate, true), (follow_up, false)];
    let (outcome, recorded) =
        drive_admission_requests(recorder.clone(), recording, &with_collision, &fixture).await;
    assert!(outcome.ok, "{outcome:?}");
    recorder.finish().await.expect("sync recording");

    let accepted = [first, follow_up];
    let calls: Vec<_> = entries(&path)
        .into_iter()
        .filter(|entry| entry["type"] == "call")
        .collect();
    assert_eq!(calls.len(), accepted.len());
    for ((call, attempt), order) in calls.iter().zip(accepted).zip([[0, 1], [2, 3]]) {
        assert_eq!(call["node_id"], attempt.publication);
        assert_eq!(call["order"], json!(order));
        if attempt.kind == HostKind::Agent {
            assert_eq!(call["failure"]["kind"], "privacy_blocked");
        } else {
            assert_eq!(call["result"]["resolved"]["stdout"], "fixture\n");
        }
    }

    let expected_dispatches = if first.kind == HostKind::Cmd { 2 } else { 0 };
    assert_eq!(
        fixture.shell_calls.load(Ordering::SeqCst),
        expected_dispatches
    );
    let replay =
        ReplayTape::load(&path, OnMiss::Fail).expect("accepted calls have unique tape keys");
    let offline = Arc::new(InMemorySink::new());
    let tape = ScriptTape {
        recorder: None,
        replay: Some(replay),
    };
    let offline_executor = Arc::new(AdmissionExecutor::default());
    let (replayed, replies) = drive_admission_requests(
        offline.clone(),
        tape,
        &[(first, false), (follow_up, false)],
        &offline_executor,
    )
    .await;
    assert!(replayed.ok, "{replayed:?}");
    assert_eq!(offline_executor.shell_calls.load(Ordering::SeqCst), 0);
    let [first_reply, _, follow_up_reply]: [Value; 3] =
        recorded.try_into().expect("three original replies");
    assert_eq!(replies, [first_reply, follow_up_reply]);
    assert_eq!(admission_events(&memory), admission_events(&offline));
    assert_admission_events(&memory, accepted);
    let expected_failures: Vec<_> = accepted
        .iter()
        .filter(|attempt| attempt.kind == HostKind::Agent)
        .map(|attempt| attempt.publication)
        .collect();
    assert_eq!(outcome.failed_nodes, expected_failures);
    assert_eq!(replayed.failed_nodes, expected_failures);
}

#[tokio::test]
async fn ordered_replay_rejects_a_renumbered_refusal_collision() {
    let directory = tmp();
    let path = directory.path().join("ordered-refusals.ndjson");
    let recorder = new_admission_recorder(&path, Arc::new(InMemorySink::new())).await;
    let original_calls = [
        (
            AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
            false,
        ),
        (
            AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
            false,
        ),
    ];
    let executor = Arc::new(AdmissionExecutor::default());
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (original, _) =
        drive_admission_requests(recorder.clone(), recording, &original_calls, &executor).await;
    assert!(original.ok, "{original:?}");
    recorder.finish().await.expect("finish tape");

    let tape = ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("strict replay tape")),
    };
    let first = AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81");
    let duplicate = AdmissionRequest::agent(81, PRIVATE_SECOND, 1, "privacy-refusal:81");
    let retry = AdmissionRequest::agent(82, PRIVATE_SECOND, 1, "privacy-refusal:82");
    let offline = Arc::new(InMemorySink::new());
    let (outcome, _) = drive_admission_requests(
        offline.clone(),
        tape,
        &[(first, false), (duplicate, true), (retry, false)],
        &executor,
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.failed_nodes,
        ["privacy-refusal:81", "privacy-refusal:82"]
    );
    assert_admission_events(&offline, [first, retry]);
}

async fn new_admission_recorder(path: &Path, sink: Arc<InMemorySink>) -> Arc<TapeRecorder> {
    TapeRecorder::create(
        path,
        TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(ScriptRef {
                path: "external.js".into(),
                blake3: "0".repeat(64),
            }),
            run_id: ADMISSION_RUN.into(),
            clock_ms: 0.0,
            env: BTreeMap::new(),
            policy_digest: Some("0".repeat(64)),
            refused: None,
        },
        sink,
    )
    .await
    .expect("ordered admission recorder")
}

async fn ordered_admission_tape(path: &Path, calls: [AdmissionRequest; 2]) -> ScriptTape {
    let recorder = new_admission_recorder(path, Arc::new(InMemorySink::new())).await;
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (outcome, _) = drive_admission_requests(
        recorder.clone(),
        recording,
        &calls.map(|call| (call, false)),
        &Arc::new(AdmissionExecutor::default()),
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    recorder.finish().await.expect("finish tape");
    ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(path, OnMiss::Fail).expect("strict replay tape")),
    }
}

#[rstest::rstest]
#[case::distinct_requested_id(2)]
#[case::reused_requested_id(1)]
#[tokio::test]
async fn queued_duplicate_releases_quota_while_slot_is_held(#[case] follow_up_seq: u32) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let path = dir.path().join("queued-duplicate.ndjson");
    let memory = Arc::new(InMemorySink::new());
    let recorder = new_admission_recorder(&path, memory.clone()).await;
    let executor = Arc::new(AdmissionExecutor {
        shell_hold: Some(ShellHold::default()),
        ..AdmissionExecutor::default()
    });
    let hold = executor.shell_hold.as_ref().expect("held shell");
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let recording = ScriptTape {
        recorder: Some(recorder.clone()),
        replay: None,
    };
    let (runner, inputs) =
        admission_runner(recorder.clone(), recording, &executor, redactor.clone());
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let (candidate_to, mut candidates) = mpsc::unbounded_channel();

    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let shell = AdmissionRequest::command(81, 1, "echo#1");
    let duplicate_shell = AdmissionRequest::command(82, 1, "echo#1");
    let stale = AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71");
    let follow_up =
        AdmissionRequest::agent(72, PRIVATE_SECOND, follow_up_seq, "privacy-refusal:72");
    let send = |attempt: AdmissionRequest| {
        let call = HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
            .expect("valid external call");
        events.send(ScriptEvent::Call(call)).expect("submit call");
    };

    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(8), async {
        send(first);
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("first refusal"),
            outcome = &mut run => panic!("first refusal ended the run: {outcome:?}"),
        };
        first.assert_reply(&reply, false);
        send(shell);
        tokio::select! {
            () = hold.entered.notified() => {},
            outcome = &mut run => panic!("shell failed to hold the slot: {outcome:?}"),
        }
        let before = admission_events(&memory);
        assert_eq!(before.len(), 4, "{before:?}");
        assert_eq!(before[3]["type"], "node_started");
        assert_eq!(before[3]["node_id"], "echo#1");

        let call = HostCall::external_with_settlement(fixture_id(stale.id), stale.request(), candidate_to)
            .expect("valid queued agent call");
        events.send(ScriptEvent::Call(call)).expect("submit queued agent");
        // The FIFO duplicate reply proves the stale call reached admission with the slot held.
        send(duplicate_shell);
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("duplicate held shell is rejected"),
            candidate = candidates.recv() => panic!("queued agent settled before redaction: {candidate:?}"),
            outcome = &mut run => panic!("run ended while the shell held the slot: {outcome:?}"),
        };
        duplicate_shell.assert_reply(&reply, true);
        assert!(matches!(candidates.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        assert_eq!(admission_events(&memory), before);

        redactor.register(PRIVATE_SECOND);
        send(follow_up);
        let rejected = tokio::select! {
            candidate = candidates.recv() => candidate.expect("queued duplicate settles with slot still held"),
            reply = replies.recv() => panic!("only the queued duplicate should settle: {reply:?}"),
            outcome = &mut run => panic!("stale admission affected the next call: {outcome:?}"),
        };
        assert!(!rejected.has_terminal_event());
        stale.assert_reply(&rejected.into_reply(), true);
        assert!(matches!(
            candidates.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
        assert_eq!(admission_events(&memory), before);
        assert!(matches!(replies.try_recv(), Err(mpsc::error::TryRecvError::Empty)));

        hold.release.notify_one();
        let caller = async {
            shell.assert_reply(&replies.recv().await.expect("held shell finishes"), false);
            follow_up.assert_reply(&replies.recv().await.expect("follow-up keeps its admission"), false);
            events.send(ScriptEvent::Finished(Ok(None))).expect("finish after replies");
        };
        tokio::select! {
            () = caller => {},
            outcome = &mut run => panic!("run ended before the admitted follow-up: {outcome:?}"),
        }
        run.await
    })
    .await
    .expect("admission completes with the controlled shell barrier");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(
        outcome.failed_nodes,
        ["privacy-refusal:71", "privacy-refusal:72"]
    );
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 1);
    assert_admission_events(&memory, [first, shell, follow_up]);

    recorder.finish().await.expect("sync tape");
    assert_queued_admission_tape(&path, &memory, [first, shell, follow_up]).await;
}

#[derive(Clone, Copy)]
enum Registration {
    BeforeAdmission,
    DuringRejection,
    AfterAdmission,
}

struct RegisterOnDuplicate {
    redactor: Arc<Redactor>,
    registered: std::sync::atomic::AtomicBool,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RegisterOnDuplicate {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut duplicate = false;
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                if field.name() == "message" {
                    duplicate = format!("{value:?}") == "duplicate host call rejected";
                }
            },
        );
        if duplicate && !self.registered.swap(true, Ordering::SeqCst) {
            // Bound the wait so notifying observers under the matcher lock fails instead of hanging.
            let redactor = self.redactor.clone();
            let (registered, done) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                redactor.register(PRIVATE_SECOND);
                let _ = registered.send(());
            });
            done.recv_timeout(Duration::from_secs(8))
                .expect("the matcher is unlocked when rejection is reported");
        }
    }
}

#[rstest::rstest]
#[case::old_view(Registration::AfterAdmission)]
#[case::new_view(Registration::BeforeAdmission)]
#[case::registration_between_scan_and_incoming_identity(Registration::DuringRejection)]
#[tokio::test]
async fn coherent_admission_rejects_against_one_secret_view(#[case] registration: Registration) {
    use tokio::sync::mpsc::{self, error::TryRecvError};
    use tracing_subscriber::prelude::*;

    let memory = Arc::new(InMemorySink::new());
    let redactor = Arc::new(Redactor::default());
    redactor.register(PRIVATE_FIRST);
    let fixture = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(
        memory.clone(),
        ScriptTape::default(),
        &fixture,
        redactor.clone(),
    );
    let mut driver = Driver::new(&runner, &inputs);
    driver.limits.max_agent_calls = 3;
    let first = AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71");
    let trigger = AdmissionRequest::agent(71, PRIVATE_SECOND, 2, "privacy-refusal:71");
    let stale = AdmissionRequest::agent(71, PRIVATE_SECOND, 1, "privacy-refusal:71");
    let incoming = AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72");
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let (candidate_to, mut candidates) = mpsc::unbounded_channel();
    let call = |attempt: AdmissionRequest| {
        HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
            .expect("external call")
    };

    assert!(driver.admit(call(first)).is_none());
    for attempt in [trigger, stale] {
        let call = HostCall::external_with_settlement(
            fixture_id(attempt.id),
            attempt.request(),
            candidate_to.clone(),
        )
        .expect("external settlement");
        assert!(driver.admit(call).is_none());
    }
    assert_eq!(
        driver.limits.agent_calls, 3,
        "the queued calls exhaust the quota"
    );
    redactor.register(&format!("{PRIVATE_SECOND}#2"));
    if matches!(registration, Registration::BeforeAdmission) {
        redactor.register(PRIVATE_SECOND);
    }
    let end = if matches!(registration, Registration::DuringRejection) {
        let subscriber = tracing_subscriber::registry().with(RegisterOnDuplicate {
            redactor: redactor.clone(),
            registered: std::sync::atomic::AtomicBool::new(false),
        });
        tracing::dispatcher::with_default(&scoped_dispatch(subscriber), || {
            driver.admit(call(incoming))
        })
    } else {
        driver.admit(call(incoming))
    };
    assert!(
        end.is_none(),
        "a duplicate must release its quota before charging the incoming call"
    );
    assert_eventless_admission_duplicate(&mut candidates, trigger);
    assert_eq!(driver.limits.agent_calls, 2);
    assert!(admission_events(&memory).is_empty());

    let admitted = matches!(registration, Registration::BeforeAdmission);
    if admitted {
        assert_eventless_admission_duplicate(&mut candidates, stale);
        assert!(matches!(replies.try_recv(), Err(TryRecvError::Empty)));
    } else {
        let reply = replies
            .try_recv()
            .expect("incoming call duplicates the pending request");
        assert_eq!(reply.id, fixture_id(incoming.id));
        assert!(!reply.ok);
        assert_eq!(reply.value["kind"], "duplicate_node_id");
        assert_eq!(reply.value["node_id"], format!("{PRIVATE_SECOND}#1"));
        assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
    }
    if matches!(registration, Registration::AfterAdmission) {
        redactor.register(PRIVATE_SECOND);
    }
    assert_ne!(redactor.redact(PRIVATE_SECOND), PRIVATE_SECOND);
    finish_admission_call(&mut driver).await;
    first.assert_reply(&replies.try_recv().expect("first refusal"), false);

    if !admitted {
        let before = admission_events(&memory);
        assert!(driver.start_ready().await.is_none());
        assert_eventless_admission_duplicate(&mut candidates, stale);
        assert_eq!(admission_events(&memory), before);
        assert_eq!(driver.limits.agent_calls, 1);
        assert!(driver.admit(call(incoming)).is_none());
        assert_eq!(driver.limits.agent_calls, 2);
    }
    finish_admission_call(&mut driver).await;
    incoming.assert_reply(&replies.try_recv().expect("incoming refusal"), false);
    let lifecycle = admission_events(&memory);
    let published: Vec<_> = lifecycle
        .iter()
        .map(|event| (event["type"].as_str(), event["node_id"].as_str()))
        .collect();
    assert_eq!(
        published,
        [
            (Some("node_started"), Some(first.publication)),
            (Some("node_finished"), Some(first.publication)),
            (Some("node_started"), Some(incoming.publication)),
            (Some("node_finished"), Some(incoming.publication)),
        ]
    );
    assert!(matches!(replies.try_recv(), Err(TryRecvError::Empty)));
    assert!(matches!(candidates.try_recv(), Err(TryRecvError::Empty)));
}

fn assert_eventless_admission_duplicate(
    candidates: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalSettlement>,
    attempt: AdmissionRequest,
) {
    let rejected = candidates.try_recv().expect("queued duplicate replied");
    assert!(!rejected.has_terminal_event());
    attempt.assert_reply(&rejected.into_reply(), true);
}

async fn assert_queued_admission_tape(
    path: &Path,
    memory: &InMemorySink,
    accepted: [AdmissionRequest; 3],
) {
    let calls: Vec<_> = entries(path)
        .into_iter()
        .filter(|entry| entry["type"] == "call")
        .collect();
    assert_eq!(calls.len(), accepted.len());
    for ((entry, attempt), order) in calls.iter().zip(accepted).zip([[0, 1], [2, 3], [4, 5]]) {
        assert_eq!(entry["node_id"], attempt.publication);
        assert_eq!(entry["order"], json!(order));
    }
    let tape = ScriptTape {
        recorder: None,
        replay: Some(ReplayTape::load(path, OnMiss::Fail).expect("strict tape loads")),
    };
    let offline = Arc::new(InMemorySink::new());
    let offline_executor = Arc::new(AdmissionExecutor::default());
    let (replayed, _) = drive_admission_requests(
        offline.clone(),
        tape,
        &accepted.map(|attempt| (attempt, false)),
        &offline_executor,
    )
    .await;
    assert!(replayed.ok, "{replayed:?}");
    assert_eq!(offline_executor.shell_calls.load(Ordering::SeqCst), 0);
    assert_eq!(admission_events(memory), admission_events(&offline));
}

#[rstest::rstest]
#[case::remapped_id_available(82)]
#[case::remapped_id_already_claimed(81)]
#[tokio::test]
async fn changed_ordered_refusal_is_a_strict_replay_miss(#[case] changed_id: u32) {
    use tokio::sync::mpsc;

    let dir = tmp();
    let recorded_next = AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72");
    let tape = ordered_admission_tape(
        &dir.path().join("ordered-refusals.ndjson"),
        [
            AdmissionRequest::agent(71, PRIVATE_FIRST, 1, "privacy-refusal:71"),
            recorded_next,
        ],
    )
    .await;
    let memory = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let (runner, inputs) = admission_runner(memory.clone(), tape, &executor, Arc::default());
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let first = AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81");
    let call = HostCall::external(fixture_id(first.id), first.request(), reply_to.clone())
        .expect("first call");
    events
        .send(ScriptEvent::Call(call))
        .expect("submit first call");

    let run = runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming)));
    tokio::pin!(run);
    let outcome = tokio::time::timeout(Duration::from_secs(8), async {
        let reply = tokio::select! {
            reply = replies.recv() => reply.expect("first recorded refusal"),
            outcome = &mut run => panic!("run missed the first refusal: {outcome:?}"),
        };
        first.assert_reply(&reply, false);

        let mut request = recorded_next.request();
        request.payload["prompt"] = json!("changed privacy fixture");
        let call = HostCall::external(fixture_id(changed_id), request, reply_to.clone()).expect("changed call");
        events.send(ScriptEvent::Call(call)).expect("submit changed call");
        tokio::select! {
            outcome = &mut run => outcome,
            reply = replies.recv() => panic!("changed request must end strict replay, got {reply:?}"),
        }
    })
    .await
    .expect("strict replay decides the changed request");
    drop(reply_to);
    let remaining_reply = replies.try_recv();
    assert!(
        matches!(
            remaining_reply,
            Err(mpsc::error::TryRecvError::Disconnected)
        ),
        "changed request left the reply channel in an unexpected state: {remaining_reply:?}",
    );
    let expected_node_id = format!("privacy-refusal:{changed_id}");
    assert!(
        matches!(
            &outcome.error,
            Some(RunFailure::ReplayMiss { node_id, reason })
                if reason == "its request differs from the recorded one"
                    && node_id == &expected_node_id
                    && !node_id.contains(PRIVATE_SECOND)
        ),
        "{outcome:?}",
    );
    assert_eq!(outcome.failed_nodes, [first.publication]);
    assert_admission_events(&memory, [first]);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

#[rstest::rstest]
#[case::public_requested_id(
    AdmissionRequest::command(81, 1, "echo#1"),
    AdmissionRequest::command(82, 1, "echo#1")
)]
#[case::previously_refused_requested_id(
    AdmissionRequest::agent(81, PRIVATE_FIRST, 1, "privacy-refusal:81"),
    AdmissionRequest::agent(82, PRIVATE_FIRST, 1, "privacy-refusal:82")
)]
#[tokio::test]
async fn exact_requested_id_duplicate_preserves_unrelated_refusal(
    #[case] first: AdmissionRequest,
    #[case] duplicate: AdmissionRequest,
) {
    let dir = tmp();
    let recorded_first = AdmissionRequest {
        id: 71,
        publication: if first.kind == HostKind::Agent {
            "privacy-refusal:71"
        } else {
            "echo#1"
        },
        ..first
    };
    let tape = ordered_admission_tape(
        &dir.path().join("unrelated-refusal.ndjson"),
        [
            recorded_first,
            AdmissionRequest::agent(72, PRIVATE_SECOND, 1, "privacy-refusal:72"),
        ],
    )
    .await;
    let memory = Arc::new(InMemorySink::new());
    let executor = Arc::new(AdmissionExecutor::default());
    let matching_retry = AdmissionRequest::agent(83, PRIVATE_SECOND, 1, "privacy-refusal:83");
    let (outcome, _) = drive_admission_requests(
        memory.clone(),
        tape,
        &[(first, false), (duplicate, true), (matching_retry, false)],
        &executor,
    )
    .await;
    assert!(outcome.ok, "{outcome:?}");
    let accepted = [first, matching_retry];
    assert_eq!(
        outcome.failed_nodes,
        accepted
            .iter()
            .filter(|attempt| attempt.kind == HostKind::Agent)
            .map(|attempt| attempt.publication)
            .collect::<Vec<_>>()
    );
    assert_admission_events(&memory, accepted);
    assert_eq!(executor.shell_calls.load(Ordering::SeqCst), 0);
}

fn assert_admission_events<const N: usize>(sink: &InMemorySink, accepted: [AdmissionRequest; N]) {
    let lifecycle = admission_events(sink);
    assert_eq!(lifecycle.len(), 2 + 2 * N, "{lifecycle:?}");
    assert_eq!(lifecycle[0]["type"], "run_started");
    assert_eq!(lifecycle[1 + 2 * N]["type"], "run_finished");
    let node_events = &lifecycle[1..=2 * N];
    for ([started, finished], request) in node_events.as_chunks::<2>().0.iter().zip(accepted) {
        assert_eq!(started["type"], "node_started");
        assert_eq!(finished["type"], "node_finished");
        assert_eq!(started["node_id"], request.publication);
        assert_eq!(finished["node_id"], request.publication);
        if request.kind == HostKind::Agent {
            assert_eq!(finished["ok"], false);
            assert_eq!(finished["failure"]["kind"], "privacy_blocked");
        } else {
            assert_eq!(finished["ok"], true);
            assert!(finished["failure"].is_null());
        }
    }
}

async fn drive_admission_requests(
    sink: Arc<dyn EventSink>,
    tape: ScriptTape,
    attempts: &[(AdmissionRequest, bool)],
    executor: &Arc<AdmissionExecutor>,
) -> (ScriptRunOutcome, Vec<Value>) {
    use tokio::sync::mpsc;

    let redactor = Arc::new(Redactor::default());
    if tape.replay.is_none() {
        redactor.register(PRIVATE_FIRST);
        redactor.register(PRIVATE_SECOND);
    }
    let (runner, inputs) = admission_runner(sink, tape, executor, redactor);
    let (events, incoming) = mpsc::unbounded_channel();
    let (reply_to, mut replies) = mpsc::unbounded_channel();
    let caller = async {
        let mut answers = Vec::new();
        for &(attempt, rejected) in attempts {
            let call =
                HostCall::external(fixture_id(attempt.id), attempt.request(), reply_to.clone())
                    .expect("valid external call");
            events.send(ScriptEvent::Call(call)).expect("submit call");
            let reply = replies.recv().await.expect("answer external call");
            attempt.assert_reply(&reply, rejected);
            answers.push(reply.value);
        }
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after replies");
        answers
    };
    let mut run = std::pin::pin!(runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))));
    let (outcome, answers) = tokio::time::timeout(Duration::from_secs(8), async {
        let answers = tokio::select! {
            biased;
            answers = caller => answers,
            outcome = run.as_mut() => panic!("run ended before all replies: {outcome:?}"),
        };
        (run.await, answers)
    })
    .await
    .expect("external admission fixture completes");
    assert!(matches!(
        replies.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    (outcome, answers)
}
