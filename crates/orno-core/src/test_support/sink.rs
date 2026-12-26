//! Event sink that stops a run at a chosen event.

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::events::{Event, EventSink, InMemorySink};

type EventPredicate = dyn Fn(&Event) -> bool + Send + Sync;

/// Waits for `release` before recording each event that `holds` picks.
pub(crate) struct HoldingSink {
    holds: Box<EventPredicate>,
    pub(crate) events: InMemorySink,
    pub(crate) entered: Notify,
    pub(crate) release: Notify,
}

impl HoldingSink {
    pub(crate) fn before(holds: impl Fn(&Event) -> bool + Send + Sync + 'static) -> Self {
        Self {
            holds: Box::new(holds),
            events: InMemorySink::new(),
            entered: Notify::new(),
            release: Notify::new(),
        }
    }
}

#[async_trait]
impl EventSink for HoldingSink {
    async fn record(&self, event: Event) {
        if (self.holds)(&event) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.events.record(event).await;
    }
}
