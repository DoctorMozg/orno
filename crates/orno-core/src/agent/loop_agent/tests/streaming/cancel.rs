//! Cancelling a streamed call.

use super::*;

/// Streams one delta, then parks until the call is dropped.
#[derive(Default)]
struct ParkedStreamTransport {
    started: Notify,
    streams: AtomicUsize,
}

#[async_trait]
impl LlmTransport for ParkedStreamTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        panic!("a call with an observer and no pii must stream, not complete");
    }

    async fn stream(
        &self,
        _req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        self.streams.fetch_add(1, Ordering::SeqCst);
        observer.on_delta(&StreamDelta::Text {
            text: "partial".to_string(),
        });
        self.started.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn cancel_during_a_streamed_call() {
    let transport = Arc::new(ParkedStreamTransport::default());
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.cancel = Some(signal);
    let observer = observed(&mut req);

    let drive = async {
        let run = agent.run("run_test", "n", req);
        tokio::pin!(run);
        tokio::select! {
            output = &mut run => panic!("the run ended before the stream parked: {:?}", output.result),
            () = transport.started.notified() => {},
        }
        handle.cancel();
        run.await
    };
    let run = tokio::time::timeout(DEADLINE, drive)
        .await
        .expect("the run must end on cancel within DEADLINE");

    assert!(
        matches!(run.result, Err(AgentError::Cancelled)),
        "{:?}",
        run.result
    );
    assert_eq!(transport.streams.load(Ordering::SeqCst), 1);
    assert_eq!(
        observer.texts(),
        ["partial"],
        "a delivered delta stays delivered"
    );
    assert!(
        matches!(run.transcript.as_slice(), [OrnoChatMessage::User { content, .. }] if content == "say hi"),
        "{:?}",
        run.transcript
    );
    let llm_events: Vec<Event> = sink
        .snapshot()
        .into_iter()
        .map(|env| env.event)
        .filter(|event| {
            matches!(
                event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmRequestFailed { .. }
                    | Event::LlmResponseReceived { .. }
            )
        })
        .collect();
    match llm_events.as_slice() {
        [
            Event::LlmRequestStarted { .. },
            Event::LlmRequestFailed {
                failure: LlmFailure::Other { message },
                ..
            },
        ] => assert_eq!(message, "cancelled"),
        other => panic!("expected a started request paired by a cancelled failure, got {other:?}"),
    }
}
