use std::sync::Arc;

use orno_core::events::{Event, EventSink, InMemorySink};

use super::*;

async fn interrupted_events(run_started: bool) -> Vec<Event> {
    let sink = Arc::new(InMemorySink::new());
    let dyn_sink: Arc<dyn EventSink> = sink.clone();
    emit_interrupted(&dyn_sink, "run_x", run_started, Vec::new()).await;
    sink.snapshot().into_iter().map(|env| env.event).collect()
}

#[tokio::test]
async fn interrupt_before_runner_start_opens_the_stream() {
    let events = interrupted_events(false).await;
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(matches!(events[0], Event::RunStarted { .. }), "{events:?}");
    assert!(
        matches!(events[1], Event::RunFinished { ok: false, .. }),
        "{events:?}"
    );
}

#[tokio::test]
async fn interrupt_after_runner_start_only_closes_the_stream() {
    let events = interrupted_events(true).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        matches!(events[0], Event::RunFinished { ok: false, .. }),
        "{events:?}"
    );
}
