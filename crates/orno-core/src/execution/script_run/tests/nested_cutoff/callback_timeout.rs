//! Timeouts and cancellation while a callback or delegate is held.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use tokio::sync::watch;

use super::super::super::call::{
    AgentCancellation, AgentDispatch, CallEnv, CallEnvParts, CallOutput,
};
use super::super::super::observer::Unobserved;
use super::*;
use crate::agent::AgentPublications;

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
async fn run_timeout_pairs_children_while_sdk_callback_release_is_held() {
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
async fn either_cancel_source_stops_a_wrapped_loop_with_a_parked_delegate(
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
async fn call_timeout_retains_the_accepted_refusal_through_root_publication() {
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

#[tokio::test(start_paused = true)]
async fn call_timeout_preserves_timed_out_status_after_post_seal_callback_teardown() {
    let (hub, mut callbacks) = CallbackHub::new();
    let sink = Arc::new(InMemorySink::new());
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
        // Seal admission before the callback drains, producing a ticketless refusal.
        cutoff.seal_admission();
        hub.finish_dispatch();
        settled.notified().await;
        returned.notified().await;
        assert_eq!(
            failed_descendant_lifecycle(&sink.snapshot(), "run_test", "lens#1"),
            [("start", "middle", 1), ("start", "leaf", 2)],
            "post-seal descendant failures wait for run teardown even after per-call timeout",
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), reply.recv())
                .await
                .is_err(),
            "the sealed callback must not produce an ordinary SDK reply while the driver is active",
        );
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("tear down the run");
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(
            runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
            host
        )
    })
    .await
    .expect("the timed-out call settles during teardown");

    assert!(outcome.ok, "{outcome:?}");
    assert!(
        reply.try_recv().is_err(),
        "the sealed callback must not produce an ordinary SDK reply"
    );
    assert_call_timeout_events(&sink);
    assert_callback_agent_terminals(&sink);
}

struct UncooperativeAgent {
    entered: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl NodeExecutor for UncooperativeAgent {
    async fn execute(
        &self,
        _run_id: &str,
        _node_id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.entered.store(true, Ordering::Release);
        std::future::pending().await
    }
}

fn call_env_with_agent(sink: Arc<InMemorySink>, agent: Arc<dyn NodeExecutor>) -> CallEnv {
    let spec = Arc::new(fixture().spec);
    let plan_value = spec.to_plan_value().expect("plan serializes");
    let mut registry = NodeRegistry::new();
    registry.register("agent", agent);
    CallEnv::new(CallEnvParts {
        run_id: "run_test".into(),
        spec,
        registry: Arc::new(registry),
        sink,
        redactor: Arc::new(Redactor::default()),
        budget: BudgetScope::new(0, None, 0, None),
        config: RunnerConfig {
            max_output_bytes: 16 * 1024,
            max_node_output_bytes: 64 * 1024,
            ..RunnerConfig::default()
        },
        plan_value,
        recorder: None,
        observer: Arc::new(Unobserved),
    })
}

#[tokio::test(start_paused = true)]
async fn run_cutoff_before_per_call_timeout_stays_cancelled_on_delayed_poll() {
    let sink = Arc::new(InMemorySink::new());
    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let env = call_env_with_agent(
        Arc::clone(&sink),
        Arc::new(UncooperativeAgent {
            entered: Arc::clone(&entered),
        }),
    );
    let (replies, _reply) = tokio::sync::mpsc::unbounded_channel();
    let mut call = sdk_lens_call(1, 1, &replies);
    call.payload["timeout_secs"] = json!(1);
    let policy = ResolvedMiddleware::default();
    let (cutoff_tx, cutoff_rx) = watch::channel(None);
    let cancellation = AgentCancellation::new(cutoff_rx);

    let mut run = pin!(cancellation.run(
        async {
            let mut hash = None;
            let dispatch = AgentDispatch {
                input: None,
                budget: None,
                cancellation: Some(&cancellation),
            };
            env.execute(&call, &policy, dispatch, &mut hash).await
        },
        None,
    ));

    // Arm the executor and its 1s timeout without completing either.
    let pending = poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "uncooperative agent stays pending on first poll");
    assert!(
        entered.load(Ordering::Acquire),
        "executor must be polled so execute_agent arms the per-call deadline"
    );

    // Run cutoff arrives before the deadline, then scheduling lags past the deadline.
    cutoff_tx.send_replace(Some("run finished".to_string()));
    tokio::time::advance(Duration::from_secs(2)).await;

    let (output, _publications) = run.await;
    assert!(
        matches!(
            output.failure,
            Some(NodeFailure::Cancelled { ref reason }) if reason == "run finished"
        ),
        "run cutoff that won before timeout must not turn into TimedOut: {:?}",
        output.failure
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|entry| matches!(entry.event, Event::NodeTimedOut { .. })),
        "no NodeTimedOut event should be emitted when run cutoff already won"
    );
}

#[tokio::test(start_paused = true)]
async fn wait_deadline_uses_prestarted_timer_across_first_poll_delay() {
    let (_cutoff_tx, cutoff_rx) = watch::channel(None);
    let cancellation = AgentCancellation::new(cutoff_rx);
    let sleep = tokio::time::sleep(Duration::from_secs(1));

    // Simulate 800ms spent before the deadline future is ever polled.
    tokio::time::advance(Duration::from_millis(800)).await;
    let mut deadline = pin!(cancellation.wait_deadline(sleep));
    let pending = poll_fn(|cx| Poll::Ready(deadline.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "200ms should still remain on the 1s timer");

    tokio::time::advance(Duration::from_millis(200)).await;
    let ready = poll_fn(|cx| Poll::Ready(deadline.as_mut().poll(cx).is_ready())).await;
    assert!(ready, "timer must fire at 1s total, not 1.8s");
}

#[tokio::test(start_paused = true)]
async fn ordinary_timeout_preserves_timed_out_if_cutoff_arrives_during_record_timeout() {
    let (cutoff_tx, cutoff_rx) = watch::channel(None);
    let cancellation = AgentCancellation::new(cutoff_rx);
    let timeout = NodeFailure::TimedOut {
        limit_secs: 1,
        stderr_tail: None,
    };

    // Model an ordinary timeout that preserved TimedOut before yielding inside record_timeout,
    // then finishes with TimedOut (and no callback ticket) on cutoff's final stop poll.
    let mut run = pin!(cancellation.run(
        async {
            cancellation.preserve_teardown_failure(timeout.clone());
            tokio::task::yield_now().await;
            CallOutput::rejected(timeout.clone())
        },
        None,
    ));

    let pending = poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx).is_pending())).await;
    assert!(pending, "work yields once after preserving TimedOut");

    cutoff_tx.send_replace(Some("run finished".to_string()));
    let (output, _publications) = run.await;
    assert!(
        matches!(
            output.failure,
            Some(NodeFailure::TimedOut {
                limit_secs: 1,
                stderr_tail: None
            })
        ),
        "already-triggered timeout must survive a cutoff during publication: {:?}",
        output.failure
    );
}

struct CutoffOnSecondPollAgent {
    polls: AtomicUsize,
    cutoff_tx: watch::Sender<Option<String>>,
}

#[async_trait]
impl NodeExecutor for CutoffOnSecondPollAgent {
    async fn execute(
        &self,
        _run_id: &str,
        _node_id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        poll_fn(|_| {
            if self.polls.fetch_add(1, Ordering::AcqRel) == 1 {
                self.cutoff_tx
                    .send_replace(Some("run finished".to_string()));
            }
            Poll::Pending
        })
        .await
    }
}

#[tokio::test(start_paused = true)]
async fn same_poll_cutoff_publish_blocks_per_call_timeout() {
    let sink = Arc::new(InMemorySink::new());
    let (cutoff_tx, cutoff_rx) = watch::channel(None);
    let env = call_env_with_agent(
        Arc::clone(&sink),
        Arc::new(CutoffOnSecondPollAgent {
            polls: AtomicUsize::new(0),
            cutoff_tx,
        }),
    );
    let (replies, _reply) = tokio::sync::mpsc::unbounded_channel();
    let mut call = sdk_lens_call(1, 1, &replies);
    call.payload["timeout_secs"] = json!(1);
    let policy = ResolvedMiddleware::default();
    let cancellation = AgentCancellation::new(cutoff_rx);

    let mut run = pin!(cancellation.run(
        async {
            let mut hash = None;
            let dispatch = AgentDispatch {
                input: None,
                budget: None,
                cancellation: Some(&cancellation),
            };
            env.execute(&call, &policy, dispatch, &mut hash).await
        },
        None,
    ));

    let pending = poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx).is_pending())).await;
    assert!(pending);
    tokio::time::advance(Duration::from_secs(2)).await;

    // On the next poll, outer cutoff sees None, then the executor publishes cutoff
    // before wait_deadline is polled on the already-expired 1s timer.
    let (output, _publications) = run.await;
    assert!(
        matches!(
            output.failure,
            Some(NodeFailure::Cancelled { ref reason }) if reason == "run finished"
        ),
        "cutoff published mid-poll must still beat the per-call timer: {:?}",
        output.failure
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|entry| matches!(entry.event, Event::NodeTimedOut { .. })),
        "no NodeTimedOut event should be emitted when cutoff was already published"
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
