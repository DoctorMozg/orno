//! Orderly callback dispatch cutoff and deferred failure publication tickets.

#[cfg(feature = "script")]
use std::sync::Arc;

use tokio::sync::watch;

#[cfg(feature = "script")]
use crate::events::{Event, EventSink};

/// Held by the SDK session while a terminal frame settles. Releases deferred failure
/// publication once the bridge has drained replies.
#[derive(Debug)]
#[must_use = "dropping the cutoff seals admission and releases accepted callbacks"]
pub struct DispatchCutoff {
    pub(super) publications: watch::Sender<Publications>,
}

impl DispatchCutoff {
    /// Stops new publications from enrolling while retaining accepted tickets.
    pub fn seal_admission(&self) {
        self.publications
            .send_if_modified(|state| !std::mem::replace(&mut state.admission_closed, true));
    }

    /// Releases accepted callbacks and waits for their publications to settle.
    pub async fn release(self) {
        let mut publications = self.publications.subscribe();
        self.publications
            .send_if_modified(|state| !std::mem::replace(&mut state.released, true));
        drop(publications.wait_for(Publications::settled).await);
    }
}

impl Drop for DispatchCutoff {
    fn drop(&mut self) {
        self.publications.send_if_modified(|state| {
            let changed = !state.admission_closed || !state.released;
            state.admission_closed = true;
            state.released = true;
            changed
        });
    }
}

#[derive(Debug, Default)]
pub(super) struct Publications {
    released: bool,
    admission_closed: bool,
    active: usize,
}

impl Publications {
    fn settled(&self) -> bool {
        self.released && self.active == 0
    }
}

/// Keeps the SDK bridge open until a classified refusal's root call is settled.
#[cfg(feature = "script")]
pub(crate) struct CutoffPublication {
    publications: watch::Sender<Publications>,
    subagent_failures: Vec<(Arc<dyn EventSink>, Event)>,
}

#[cfg(feature = "script")]
impl CutoffPublication {
    fn enroll(publications: &watch::Sender<Publications>) -> Option<Self> {
        // The zero count after release is also the seal. Issuing a refusal and
        // dropping the last ticket cannot reopen it.
        publications
            .send_if_modified(|state| {
                if state.admission_closed || state.settled() {
                    return false;
                }
                state.active += 1;
                true
            })
            .then(|| Self {
                publications: publications.clone(),
                subagent_failures: Vec::new(),
            })
    }

    /// Publishes descendant failures after release, with the ticket held for the root.
    pub(crate) async fn publish_failures(&mut self) {
        drop(
            self.publications
                .subscribe()
                .wait_for(|state| state.released)
                .await,
        );
        for (sink, event) in std::mem::take(&mut self.subagent_failures) {
            sink.record(event).await;
        }
    }
}

#[cfg(feature = "script")]
impl Drop for CutoffPublication {
    fn drop(&mut self) {
        self.publications.send_modify(|state| state.active -= 1);
    }
}

/// The cause inside the terminal `BrokenPipe` of a callback refused by closed dispatch.
#[derive(thiserror::Error)]
#[error("the SDK host that serves callback tools disconnected")]
pub(crate) struct CutOffCause {
    #[cfg(feature = "script")]
    pub(super) publication: Option<CutoffPublication>,
    #[cfg(feature = "script")]
    subagent_failures: Vec<(Arc<dyn EventSink>, Event)>,
}

impl std::fmt::Debug for CutOffCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CutOffCause")
            .finish_non_exhaustive()
    }
}

impl CutOffCause {
    pub(super) fn new(publications: &watch::Sender<Publications>) -> Self {
        #[cfg(not(feature = "script"))]
        let _ = publications;
        Self {
            #[cfg(feature = "script")]
            publication: CutoffPublication::enroll(publications),
            #[cfg(feature = "script")]
            subagent_failures: Vec::new(),
        }
    }

    /// The cutoff cause carried by a tool invocation error's `source`, if any.
    pub(crate) fn of<'a>(source: &'a (dyn std::error::Error + 'static)) -> Option<&'a Self> {
        source
            .downcast_ref::<std::io::Error>()?
            .get_ref()?
            .downcast_ref::<Self>()
    }

    #[cfg(feature = "script")]
    pub(crate) fn of_mut<'a>(
        source: &'a mut (dyn std::error::Error + 'static),
    ) -> Option<&'a mut Self> {
        source
            .downcast_mut::<std::io::Error>()?
            .get_mut()?
            .downcast_mut::<Self>()
    }

    #[cfg(feature = "script")]
    pub(crate) fn push_subagent_failure(&mut self, sink: Arc<dyn EventSink>, event: Event) {
        self.subagent_failures.push((sink, event));
    }

    #[cfg(feature = "script")]
    pub(crate) fn take_publication(&mut self) -> Option<CutoffPublication> {
        let mut publication = self.publication.take()?;
        publication.subagent_failures = std::mem::take(&mut self.subagent_failures);
        Some(publication)
    }

    #[cfg(feature = "script")]
    pub(crate) fn take_subagent_failures(&mut self) -> Vec<(Arc<dyn EventSink>, Event)> {
        std::mem::take(&mut self.subagent_failures)
    }

    #[cfg(all(test, feature = "script"))]
    pub(crate) fn defer_publication(&mut self) -> impl Future<Output = CutoffPublication> + use<> {
        let publication = self.take_publication();
        async move {
            let Some(mut publication) = publication else {
                // A refusal after the seal belongs to run teardown.
                return std::future::pending().await;
            };
            publication.publish_failures().await;
            publication
        }
    }
}
