//! Timeouts and cancellation while a callback or delegate is held.

use super::*;

#[track_caller]
fn assert_wall_clock_timeout(outcome: &ScriptRunOutcome) {
    assert!(
        matches!(
            outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{outcome:?}"
    );
}

#[derive(Default)]
struct RootTerminalGate {
    events: InMemorySink,
    parked: Notify,
    resume: Notify,
}

impl RootTerminalGate {
    async fn release_cutoff(&self, cutoff: crate::tool::DispatchCutoff) -> bool {
        let release = cutoff.release();
        tokio::pin!(release);
        // Poll release first if it and the parked node write are both ready.
        let released_early = tokio::select! {
            biased;
            () = &mut release => {
                self.parked.notified().await;
                true
            }
            () = self.parked.notified() => false,
        };
        self.resume.notify_one();
        if !released_early {
            release.await;
        }
        released_early
    }
}

#[async_trait]
impl EventSink for RootTerminalGate {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::NodeFinished { node_id, .. } if node_id == "lens#1") {
            self.parked.notify_one();
            self.resume.notified().await;
        }
        self.events.record(event).await;
    }
}

struct CutoffWitness {
    root: ObservedRootAgent,
    runner_cancel: tokio::sync::mpsc::UnboundedSender<CancelSignal>,
}

#[async_trait]
impl Agent for CutoffWitness {
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
        self.runner_cancel
            .send(AgentPublications::runner_cancel().expect("runner owns cancellation"))
            .expect("the SDK host observes the cutoff");
        self.root.run(run_id, node_id, req).await
    }
}

#[tokio::test(start_paused = true)]
async fn repair3_run_timeout_pairs_children_while_sdk_callback_release_is_held() {
    let (hub, mut callbacks) = CallbackHub::new();
    let sink = Arc::new(RootTerminalGate::default());
    let settled = Arc::new(Notify::new());
    let (runner_cancel, mut cancelled) = tokio::sync::mpsc::unbounded_channel();
    let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
        Arc::new(CutoffWitness {
            root: ObservedRootAgent {
                inner,
                settled: settled.clone(),
            },
            runner_cancel,
        })
    });
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, _reply) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
        .expect("queue the SDK call");
    let host = async {
        let call = callbacks.recv().await.expect("the leaf queues a callback");
        hub.mark_sent(call.id);
        let cutoff = hub.close_dispatch();
        hub.finish_dispatch();
        settled.notified().await;
        cutoff.seal_admission();
        cancelled
            .recv()
            .await
            .expect("observe the runner's cancellation at the node")
            .cancelled()
            .await;
        // The paused clock lets ready cutoff work run while release stays closed.
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(
            failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
            [("start", "middle", 1), ("start", "leaf", 2)],
            "child failures wait for SDK release after the run deadline",
        );
        sink.release_cutoff(cutoff).await
    };
    let (outcome, released_early) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
            host
        )
    })
    .await
    .expect("the timeout and SDK release both settle");

    assert_callback_agent_terminals(&sink.events);
    assert!(
        !released_early,
        "SDK release must wait for the root node terminal event to be recorded"
    );
    assert_wall_clock_timeout(&outcome);
}

struct AgentWithOwnCancel {
    inner: Arc<LoopAgent>,
    cancel: CancelSignal,
}

#[async_trait]
impl Agent for AgentWithOwnCancel {
    async fn run(&self, run_id: &str, node_id: &str, mut req: AgentRequest) -> AgentRun {
        req.cancel = Some(self.cancel.clone());
        let run = self.inner.run(run_id, node_id, req).await;
        assert!(
            matches!(run.result, Err(AgentError::Cancelled)),
            "{:?}",
            run.result
        );
        run
    }
}

#[rstest::rstest]
#[case::wrapper_signal(true)]
#[case::runner_deadline(false)]
#[tokio::test(start_paused = true)]
async fn repair3_either_cancel_source_stops_a_wrapped_loop_with_a_parked_delegate(
    #[case] cancel_wrapper: bool,
) {
    let (handle, cancel) = crate::agent::cancel_pair();
    let (hub, mut callbacks) = CallbackHub::new();
    let sink = Arc::new(InMemorySink::new());
    let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
        Arc::new(AgentWithOwnCancel { inner, cancel })
    });
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
        .expect("queue the SDK call");
    let host = async {
        let call = callbacks
            .recv()
            .await
            .expect("the leaf parks on its callback");
        assert!(hub.is_pending(call.id));
        if cancel_wrapper {
            handle.cancel();
            let answer = tokio::time::timeout(Duration::from_secs(1), reply.recv())
                .await
                .expect("the wrapper's signal cancels the parked loop before the run deadline")
                .expect("the SDK call receives a reply");
            assert!(!answer.ok);
            assert_eq!(answer.value["kind"], "cancelled");
            events
                .send(ScriptEvent::Finished(Ok(None)))
                .expect("the SDK run is still active");
        } else {
            events.closed().await;
        }
        call.id
    };
    let (outcome, callback_id) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
            host
        )
    })
    .await
    .expect("the parked delegate stops");

    if cancel_wrapper {
        assert!(outcome.ok, "{outcome:?}");
    } else {
        assert_wall_clock_timeout(&outcome);
    }
    assert!(
        !hub.is_pending(callback_id),
        "cancellation clears the pending callback entry"
    );
    assert_callback_agent_terminals(&sink);
}
// Begin U11 repair 4 callback drain regressions
struct RefusalOnTimeout {
    root: ObservedRootAgent,
    returned: Arc<Notify>,
}

#[async_trait]
impl Agent for RefusalOnTimeout {
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
        let cancel = AgentPublications::runner_cancel().expect("runner owns cancellation");
        let run = self.root.run(run_id, node_id, req).await;
        // Return the already classified refusal on the deadline's cooperative poll.
        cancel.cancelled().await;
        self.returned.notify_one();
        run
    }
}

#[tokio::test(start_paused = true)]
async fn repair4_call_timeout_retains_the_accepted_refusal_through_root_publication() {
    let (hub, mut callbacks) = CallbackHub::new();
    let sink = Arc::new(RootTerminalGate::default());
    let settled = Arc::new(Notify::new());
    let returned = Arc::new(Notify::new());
    let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
        Arc::new(RefusalOnTimeout {
            root: ObservedRootAgent {
                inner,
                settled: settled.clone(),
            },
            returned: returned.clone(),
        })
    });
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
    let mut call = sdk_lens_call(1, 1, &replies);
    call.payload["timeout_secs"] = json!(1);
    events
        .send(ScriptEvent::Call(call))
        .expect("queue the call");

    let host = async {
        let call = callbacks.recv().await.expect("the leaf queues a callback");
        hub.mark_sent(call.id);
        let cutoff = hub.close_dispatch();
        hub.finish_dispatch();
        settled.notified().await;
        cutoff.seal_admission();
        returned.notified().await;
        assert_eq!(
            failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
            [("start", "middle", 1), ("start", "leaf", 2)],
            "descendant failures wait for SDK release after the call deadline",
        );
        let released_early = sink.release_cutoff(cutoff).await;
        assert_sdk_timeout_reply(&mut reply).await;
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish the still-active run");
        released_early
    };
    let (outcome, released_early) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
            host
        )
    })
    .await
    .expect("the timeout and SDK cutoff settle");

    assert!(outcome.ok, "{outcome:?}");
    assert_call_timeout_events(&sink.events);
    assert_callback_agent_terminals(&sink.events);
    assert!(
        !released_early,
        "the accepted ticket must stay live while the root terminal write is held"
    );
}

async fn assert_sdk_timeout_reply(reply: &mut tokio::sync::mpsc::UnboundedReceiver<ExternalReply>) {
    let answer = reply
        .recv()
        .await
        .expect("the SDK receives the call result");
    assert_eq!(answer.id, fixture_id(1));
    assert!(!answer.ok);
    assert_eq!(answer.value["kind"], "timed_out");
    assert_eq!(answer.value["limit_secs"], 1);
}

fn assert_call_timeout_events(sink: &InMemorySink) {
    let events = sink.snapshot();
    let order: Vec<_> = events
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::NodeTimedOut {
                run_id,
                node_id,
                limit_secs,
                ..
            } => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                assert_eq!(*limit_secs, 1);
                Some("timeout")
            },
            Event::NodeFinished {
                node_id, failure, ..
            } if node_id == "lens#1" => {
                assert!(
                    matches!(
                        failure,
                        Some(NodeFailure::TimedOut {
                            limit_secs: 1,
                            stderr_tail: None
                        })
                    ),
                    "expected a typed per-call timeout: {failure:?}"
                );
                Some("node")
            },
            _ => None,
        })
        .collect();
    assert_eq!(order, ["timeout", "node"]);
}
