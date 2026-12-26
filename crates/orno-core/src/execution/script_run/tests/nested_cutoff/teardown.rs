//! Callbacks drained after the run is sealed.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use super::*;
use crate::agent::AgentPublications;

#[derive(Default)]
struct PostSealTerminalSink {
    events: InMemorySink,
    cancel: std::sync::OnceLock<CancelSignal>,
}

#[async_trait]
impl EventSink for PostSealTerminalSink {
    async fn record(&self, event: Event) {
        if matches!(&event, Event::SubagentFailed { parent_node_id, .. } if parent_node_id == "lens#1")
        {
            assert!(
                self.cancel.get().is_some_and(CancelSignal::is_cancelled),
                "ticketless failures must publish during runner teardown"
            );
        }
        self.events.record(event).await;
    }
}

struct ObservePostSealRefusal {
    inner: Arc<LoopAgent>,
    drained: Arc<Notify>,
    sink: Arc<PostSealTerminalSink>,
}

#[async_trait]
impl Agent for ObservePostSealRefusal {
    async fn run(&self, run_id: &str, node_id: &str, req: AgentRequest) -> AgentRun {
        self.sink
            .cancel
            .set(AgentPublications::runner_cancel().expect("runner owns cancellation"))
            .expect("runner cancellation is captured once");
        let run = self.inner.run(run_id, node_id, req).await;
        assert!(
            matches!(
                &run.result,
                Err(AgentError::Tool {
                    source: ToolError::Invocation { source, .. },
                    ..
                }) if crate::tool::CutOffCause::of(source.as_ref()).is_some()
            ),
            "expected a dispatch cutoff refusal at the root: {:?}",
            run.result
        );
        self.drained.notify_one();
        run
    }
}

async fn assert_cutoff_has_no_ticket(cutoff: crate::tool::DispatchCutoff) {
    let mut release = pin!(cutoff.release());
    let released = tokio::task::unconstrained(poll_fn(|cx| {
        Poll::Ready(release.as_mut().poll(cx).is_ready())
    }))
    .await;
    assert!(released, "the post-seal refusal cannot enroll a ticket");
}

#[tokio::test(start_paused = true)]
async fn post_seal_callback_drain_pairs_descendants_during_teardown() {
    let (hub, mut callbacks) = CallbackHub::new();
    let sink = Arc::new(PostSealTerminalSink::default());
    let drained = Arc::new(Notify::new());
    let (runner, inputs) = sdk_callback_runner(sink.clone(), hub.clone(), |inner| {
        Arc::new(ObservePostSealRefusal {
            inner,
            drained: drained.clone(),
            sink: sink.clone(),
        })
    });
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
    events
        .send(ScriptEvent::Call(sdk_lens_call(1, 1, &replies)))
        .expect("queue the call");
    let host = async {
        let call = callbacks.recv().await.expect("the leaf queues a callback");
        assert_eq!(call.agent_node_id, "lens#1");
        hub.mark_sent(call.id);
        let cutoff = hub.close_dispatch();
        cutoff.seal_admission();
        assert!(hub.is_pending(call.id), "sent callbacks await the drain");
        assert_eq!(
            failed_descendant_lifecycle(&sink.events.snapshot(), "run_test", "lens#1"),
            [("start", "middle", 1), ("start", "leaf", 2)],
        );
        hub.finish_dispatch();
        // Check release while the callback's response still holds the refusal.
        assert_cutoff_has_no_ticket(cutoff).await;
        drained.notified().await;
        assert!(!hub.is_pending(call.id));
        // Keep the driver active while any ordinary reply could settle.
        assert!(
            tokio::time::timeout(Duration::from_secs(1), reply.recv())
                .await
                .is_err(),
            "the sealed callback must not reply while the driver is active"
        );
        assert!(
            sink.cancel
                .get()
                .is_some_and(|signal| !signal.is_cancelled()),
            "the reply observation must finish before teardown"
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
    .expect("the drained callback and run settle");

    assert!(outcome.ok, "{outcome:?}");
    assert!(
        reply.try_recv().is_err(),
        "the sealed callback must not produce an ordinary SDK reply"
    );
    assert_post_seal_cancelled(&sink.events, "lens#1");
}

fn assert_post_seal_cancelled(sink: &InMemorySink, expected_node: &str) {
    assert_callback_agent_terminals(sink);
    let node_failure = sink
        .snapshot()
        .into_iter()
        .find_map(|entry| match entry.event {
            Event::NodeFinished {
                node_id, failure, ..
            } if node_id == expected_node => Some(failure),
            _ => None,
        });
    assert!(
        matches!(node_failure, Some(Some(NodeFailure::Cancelled { .. }))),
        "expected Cancelled on non-timeout post-seal teardown: {node_failure:?}"
    );
}
