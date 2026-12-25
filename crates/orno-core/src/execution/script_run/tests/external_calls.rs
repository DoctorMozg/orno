//! Calls admitted from an external host: settlement and cancellation.

use super::*;

#[tokio::test]
async fn sdk_external_settlement_accounts_for_the_admitted_outcome_once() {
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let s = script(&spec_json(&budget(1, 30)), "return 1;");
    let (run, inputs) = TestRun::new(
        &s,
        FakeTransport::echo(),
        RunnerConfig::default(),
        TapeSetup::default(),
    )
    .await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let call = sdk_lens_settlement_call(fixture_id(41), settlements);
    events.send(ScriptEvent::Call(call)).expect("send call");
    let mut executing = std::pin::pin!(
        run.runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
    );
    let candidate = tokio::select! {
        outcome = &mut executing => panic!("run ended before settlement: {outcome:?}"),
        candidate = candidates.recv() => candidate.expect("SDK settlement candidate"),
    };
    assert_eq!(candidate.reply().id, fixture_id(41));
    assert!(candidate.reply().ok);
    assert_eq!(candidate.reply().value["text"], "echo: go");
    assert_eq!(candidate.node_id(), "lens#1");
    assert!(
        poll_fn(|cx| Poll::Ready(executing.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(run.memory.snapshot().iter().all(|envelope| !matches!(
        envelope.event,
        Event::NodeFinished { .. } | Event::RunFinished { .. }
    )));

    admit_sdk_privacy_refusal(candidate, &run.memory, &events);
    let outcome = executing.await;
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["lens#1"]);
    assert_sdk_privacy_refusal_events(run.finish(&s, outcome).await);
}

fn sdk_lens_settlement_call(
    id: NonZeroU64,
    settlements: tokio::sync::mpsc::UnboundedSender<ExternalSettlement>,
) -> HostCall {
    HostCall::external_with_settlement(
        id,
        CallRequest {
            kind: HostKind::Agent,
            name: "lens".to_string(),
            seq: 1,
            payload: json!({"prompt": "go"}),
            metadata: CallMetadata::default(),
        },
        settlements,
    )
    .expect("an SDK call")
}

fn admit_sdk_privacy_refusal(
    candidate: ExternalSettlement,
    memory: &InMemorySink,
    events: &tokio::sync::mpsc::UnboundedSender<ScriptEvent>,
) {
    use std::future::Future as _;
    use std::task::{Context, Waker};

    use crate::script::SettlementDisposition;

    let admitted = candidate
        .commit(|candidate| {
            let disposition = SettlementDisposition::PrivacyBlocked;
            let event = candidate.node_finished(disposition);
            let mut publish = std::pin::pin!(memory.record(event));
            assert!(
                publish
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
            // The host can finish as soon as the reply is admitted, before the runner sees the commit.
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("send finish");
            Ok::<_, std::convert::Infallible>(disposition)
        })
        .expect("commit disposition");
    assert!(admitted);
}

fn assert_sdk_privacy_refusal_events(finished: Finished) {
    let terminal: Vec<_> = finished
        .events
        .into_iter()
        .map(|envelope| envelope["event"].clone())
        .filter(|event| {
            matches!(
                event["type"].as_str(),
                Some("node_finished" | "run_finished")
            )
        })
        .collect();
    let [node, finished] = terminal.as_slice() else {
        panic!("expected one node event and one run event: {terminal:?}");
    };
    assert_eq!(node["type"], "node_finished");
    assert_eq!(node["node_id"], "lens#1");
    assert_eq!(node["ok"], false);
    assert_eq!(node["failure"], json!({"kind": "privacy_blocked"}));
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["ok"], true);
    assert_eq!(finished["failed_nodes"], json!(["lens#1"]));
}

/// Waits on its request's cancel signal and ends `Cancelled`, like `LoopAgent` does.
#[derive(Default)]
struct CancellableAgent {
    started: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl crate::agent::Agent for CancellableAgent {
    async fn run(
        &self,
        _run_id: &str,
        _node_id: &str,
        req: crate::agent::AgentRequest,
    ) -> crate::agent::AgentRun {
        self.started.notify_one();
        let result = match req.cancel {
            // Bounded so a signal that never fires fails the test instead of hanging it.
            Some(signal) => tokio::time::timeout(Duration::from_secs(10), signal.cancelled())
                .await
                .map_or_else(
                    |_| Err(AgentError::InvalidPolicy("never cancelled".into())),
                    |()| Err(AgentError::Cancelled),
                ),
            None => Err(AgentError::InvalidPolicy(
                "no cancel signal reached the agent".into(),
            )),
        };
        crate::agent::AgentRun {
            transcript: Vec::new(),
            result,
        }
    }
}

/// An SDK agent call cancelled while it runs, then (optionally) a second plain call and
/// the script's end; returns the first call's reply and the run.
async fn cancelled_sdk_call(max_agent_calls: u32, second_call: bool) -> (ExternalReply, Finished) {
    let s = script(&spec_json(&budget(max_agent_calls, 30)), "return 1;");
    let agent = Arc::new(CancellableAgent::default());
    let setup = TapeSetup {
        agent_executor: Some(Arc::new(AgentExecutor::from_agent(agent.clone()))),
        ..TapeSetup::default()
    };
    let (run, inputs) =
        TestRun::new(&s, FakeTransport::echo(), RunnerConfig::default(), setup).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let (handle, signal) = crate::agent::cancel_pair();
    let call = sdk_lens_call(1, 1, &replies).with_controls(crate::node::CallControls {
        cancel: Some(signal),
        ..crate::node::CallControls::default()
    });
    events.send(ScriptEvent::Call(call)).expect("send call");
    let host = tokio::spawn(async move {
        agent.started.notified().await;
        handle.cancel();
        let answer = reply.recv().await.expect("the call is answered");
        if second_call {
            events
                .send(ScriptEvent::Call(sdk_lens_call(2, 2, &replies)))
                .expect("send the second call");
        }
        // A run that already ended has dropped the receiver.
        events.send(ScriptEvent::Finished(Ok(None))).ok();
        answer
    });

    let outcome = run
        .runner
        .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
        .await;
    let finished = run.finish(&s, outcome).await;
    (host.await.expect("host task"), finished)
}

#[tokio::test]
async fn sdk_agent_call_cancelled_while_running_replies_cancelled() {
    let (reply, done) = cancelled_sdk_call(4, false).await;

    assert!(
        done.outcome.ok,
        "cancel ends the call, not the run: {:?}",
        done.outcome
    );
    assert!(!reply.ok, "{:?}", reply.value);
    assert_eq!(reply.value["kind"], "cancelled", "{:?}", reply.value);
    assert_eq!(reply.value["node_id"], "lens#1", "{:?}", reply.value);
    let finished = done
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .find(|event| event["type"] == "node_finished" && event["node_id"] == "lens#1")
        .expect("lens#1 finished");
    assert_eq!(
        finished["failure"],
        json!({ "kind": "cancelled", "reason": "cancelled by the embedder" }),
        "{finished}"
    );
}

#[tokio::test]
async fn a_cancelled_sdk_agent_call_keeps_its_agent_call_charge() {
    let (reply, done) = cancelled_sdk_call(1, true).await;

    assert_eq!(reply.value["kind"], "cancelled", "{:?}", reply.value);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::AgentCalls
            })
        ),
        "the second call must exceed max_agent_calls = 1: {:?}",
        done.outcome
    );
}

#[derive(Default)]
struct HeldAgentExecutor {
    release: tokio::sync::Notify,
    invoked: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl NodeExecutor for HeldAgentExecutor {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.invoked.lock().expect("lock").push(id.to_string());
        if id == "lens#1" {
            self.release.notified().await;
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output: json!({"output": "done"}),
        })
    }
}

#[rstest::rstest]
#[case::preserves_fifo(false)]
#[case::keeps_budget_charge(true)]
#[tokio::test]
async fn sdk_cancel_settles_behind_a_live_queued_call(#[case] over_budget: bool) {
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let s = script(&spec_json(&budget(3, 30)), "return 1;");
    let agent = Arc::new(HeldAgentExecutor::default());
    let setup = TapeSetup {
        agent_executor: Some(agent.clone()),
        ..TapeSetup::default()
    };
    let config = RunnerConfig {
        max_parallel_calls: 1,
        ..RunnerConfig::default()
    };
    let (run, inputs) = TestRun::new(&s, FakeTransport::echo(), config, setup).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel::<ExternalReply>();
    let (handle, signal) = crate::agent::cancel_pair();
    for call in [
        sdk_lens_call(1, 1, &replies),
        sdk_lens_call(2, 2, &replies),
        sdk_lens_call(3, 3, &replies).with_controls(crate::node::CallControls {
            cancel: Some(signal),
            ..crate::node::CallControls::default()
        }),
    ] {
        events.send(ScriptEvent::Call(call)).expect("send call");
    }

    let memory = Arc::clone(&run.memory);
    let (waiting, admitted) = tokio::sync::oneshot::channel();
    let driver = tokio::spawn(async move {
        let driver = run
            .runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)));
        tokio::pin!(driver);
        // The host cancels only after the driver has polled through admission.
        poll_fn(|cx| {
            assert!(driver.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        waiting.send(()).expect("notify the host");
        driver.await
    });
    let host = async {
        admitted.await.expect("the driver is waiting");
        handle.cancel();
        let answer = reply.recv().await.expect("the cancellation is answered");
        assert_eq!(answer.id, fixture_id(3));
        assert!(!answer.ok);
        assert_eq!(answer.value["kind"], "cancelled");
        assert_eq!(answer.value["node_id"], "lens#3");
        assert_queued_cancel_lifecycle(&memory, &s);

        if over_budget {
            events
                .send(ScriptEvent::Call(sdk_lens_call(4, 4, &replies)))
                .expect("send the over-budget call");
        } else {
            agent.release.notify_one();
            for id in [1, 2] {
                let answer = reply.recv().await.expect("live call answered");
                assert_eq!(answer.id, fixture_id(id));
                assert!(answer.ok, "{answer:?}");
            }
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("finish");
        }
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(driver, host) })
            .await
            .expect("the queued cancel must settle while the slot is held");
    let outcome = outcome.expect("driver task");
    assert!(reply.try_recv().is_err(), "unexpected extra reply");
    if over_budget {
        assert!(matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::AgentCalls
            })
        ));
    } else {
        assert!(outcome.ok, "{outcome:?}");
        assert_eq!(*agent.invoked.lock().expect("lock"), ["lens#1", "lens#2"]);
    }
    assert!(
        !agent
            .invoked
            .lock()
            .expect("lock")
            .iter()
            .any(|id| id == "lens#3")
    );
}

fn assert_queued_cancel_lifecycle(sink: &InMemorySink, script: &Script) {
    let events = normalized(sink, script);
    let lifecycle: Vec<_> = events
        .iter()
        .map(|entry| &entry["event"])
        .filter(|event| event["node_id"] == "lens#3")
        .collect();
    let [started, finished] = lifecycle.as_slice() else {
        panic!("expected one start and finish: {lifecycle:?}");
    };
    assert_eq!(started["type"], "node_started");
    assert_eq!(finished["type"], "node_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(
        finished["failure"],
        json!({"kind": "cancelled", "reason": "cancelled by the embedder"})
    );
}

const RECORDED_EXTERNAL_ID: NonZeroU64 = NonZeroU64::new(1 << 32).unwrap();

#[tokio::test]
async fn recorded_external_call_uses_immediate_settlement() {
    let mut spec = spec_json(&budget(1, 15));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let fixture = script(&spec, "return null;");
    let tape = fixture.dir.path().join("recorded-external.ndjson");
    let transport = FakeTransport::new(|_| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "denied".to_string(),
            fn_name: "NotAllowed".to_string(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    });

    let (recorded, live_reply) = run_recorded_external(
        &fixture,
        transport,
        TapeSetup {
            record_to: Some(tape.clone()),
            ..TapeSetup::default()
        },
    )
    .await;
    let failure = json!({
        "kind": "tool_denied", "tool_name": "NotAllowed",
        "reason_code": "not_listed",
        "reason": crate::events::failure::NOT_LISTED_REASON,
    });
    assert_eq!(live_reply.id, RECORDED_EXTERNAL_ID);
    assert!(!live_reply.ok);
    assert_eq!(live_reply.value["kind"], failure["kind"]);
    assert_eq!(live_reply.value["tool_name"], failure["tool_name"]);
    assert_eq!(live_reply.value["reason_code"], failure["reason_code"]);

    let lines: Vec<Value> = read_tape(&tape).expect("finished tape");
    let [header, call] = lines.as_slice() else {
        panic!("expected header and call: {lines:?}");
    };
    assert!(header.get("policy_digest").is_none());
    assert_eq!(call["node_id"], "lens#1");
    assert_eq!(call["failure"], failure);
    let event_count = call["events"].as_array().expect("captured events").len();
    assert_eq!(
        call["order"],
        json!((0..event_count + 2).collect::<Vec<_>>())
    );

    let (replayed, replay_reply) = run_recorded_external(
        &fixture,
        FakeTransport::new(|_| panic!("strict replay reached the model")),
        TapeSetup {
            replay: Some(ReplayTape::load(&tape, OnMiss::Fail).expect("load finished tape")),
            ..TapeSetup::default()
        },
    )
    .await;
    assert_eq!(replayed.events, recorded.events);
    assert_eq!(replayed.outcome.failed_nodes, ["lens#1"]);
    assert_eq!(replay_reply.id, live_reply.id);
    assert_eq!(replay_reply.ok, live_reply.ok);
    assert_eq!(replay_reply.value, live_reply.value);
}

async fn run_recorded_external(
    fixture: &Script,
    transport: Arc<FakeTransport>,
    tape: TapeSetup,
) -> (Finished, ExternalReply) {
    let (run, inputs) = TestRun::new(fixture, transport, RunnerConfig::default(), tape).await;
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (settlements, mut candidates) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply_rx) = tokio::sync::mpsc::unbounded_channel();
    let call = sdk_lens_settlement_call(RECORDED_EXTERNAL_ID, settlements.clone())
        .with_immediate_replies(replies);
    events
        .send(ScriptEvent::Call(call))
        .expect("send recorded call");

    let mut executing = std::pin::pin!(
        run.runner
            .run_with(inputs, |_| Ok(ScriptRun::external(receiver)))
    );
    let reply = tokio::select! {
        outcome = &mut executing => panic!("runner ended before reply: {outcome:?}"),
        candidate = candidates.recv() => panic!("recorded call attempted FIFO admission: {}", candidate.is_some()),
        result = tokio::time::timeout(Duration::from_secs(5), reply_rx.recv()) => {
            result.expect("reply promptly").expect("immediate reply")
        },
    };
    let terminal: Vec<_> = run
        .memory
        .snapshot()
        .into_iter()
        .filter_map(|envelope| match envelope.event {
            Event::NodeFinished {
                node_id,
                failure,
                ok,
                ..
            } => Some((node_id, failure, ok)),
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            terminal.as_slice(),
            [(node_id, Some(NodeFailure::ToolDenied { reason_code: crate::events::ToolDenialCode::NotListed, .. }), false)]
                if node_id == "lens#1"
        ),
        "{terminal:?}"
    );
    events
        .send(ScriptEvent::Finished(Ok(None)))
        .expect("finish external run");
    let outcome = tokio::time::timeout(Duration::from_secs(5), executing)
        .await
        .expect("external run finishes");
    assert!(outcome.ok, "{outcome:?}");
    assert_eq!(outcome.failed_nodes, ["lens#1"]);
    assert!(reply_rx.try_recv().is_err(), "one immediate reply");
    assert!(
        candidates.try_recv().is_err(),
        "zero provisional candidates"
    );
    drop(settlements);
    (run.finish(fixture, outcome).await, reply)
}
