//! Per-call cancellation scope for agent nodes.

use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::sync::{Mutex, PoisonError};
use std::task::Poll;

use tokio::sync::watch;

use crate::agent::{AgentPublications, CancelHandle, CancelSignal, cancel_pair};
use crate::events::NodeFailure;

use super::CallOutput;

pub(in crate::execution::script_run) struct AgentCancellation {
    handle: CancelHandle,
    pub(super) signal: CancelSignal,
    /// Shared run-cutoff channel so per-call timers observe cutoff immediately,
    /// even before the outer select polls again.
    cutoff: watch::Receiver<Option<String>>,
    /// Failure to keep if run teardown fires after a per-call timeout has
    /// already triggered (for example, while recording or waiting on a post-seal
    /// callback refusal).
    teardown_failure: Mutex<Option<NodeFailure>>,
}

impl AgentCancellation {
    pub(in crate::execution::script_run) fn new(cutoff: watch::Receiver<Option<String>>) -> Self {
        let (handle, signal) = cancel_pair();
        Self {
            handle,
            signal,
            cutoff,
            teardown_failure: Mutex::new(None),
        }
    }

    /// Wait for a pre-started per-call timer unless run cutoff has been published.
    /// Checked on every poll so neither a racing publish nor `stop()` can fire a
    /// per-call timeout once run cutoff is active.
    pub(in crate::execution::script_run) async fn wait_deadline(&self, sleep: tokio::time::Sleep) {
        let mut sleep = pin!(sleep);
        poll_fn(|cx| {
            if self.cutoff.borrow().is_some() {
                Poll::Pending
            } else {
                sleep.as_mut().poll(cx)
            }
        })
        .await;
    }

    pub(in crate::execution::script_run) fn preserve_teardown_failure(&self, failure: NodeFailure) {
        *self
            .teardown_failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(failure);
    }

    fn take_teardown_failure(&self) -> Option<NodeFailure> {
        self.teardown_failure
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    pub(in crate::execution::script_run) async fn run(
        &self,
        work: impl Future<Output = CallOutput>,
        external: Option<&CancelSignal>,
    ) -> (CallOutput, AgentPublications) {
        let mut cutoff_rx = self.cutoff.clone();
        let mut cutoff = pin!(async {
            let reason = cutoff_rx
                .wait_for(Option::is_some)
                .await
                .expect("driver owns cutoff");
            reason.clone().expect("cutoff reason")
        });
        let mut external_wait = pin!(async {
            match external {
                Some(cancel) => cancel.cancelled().await,
                None => std::future::pending().await,
            }
        });
        let (mut output, mut publications) =
            AgentPublications::scope(Some(self.signal.clone()), external.cloned(), async {
                let mut work = pin!(work);
                let mut polled = false;
                loop {
                    tokio::select! {
                        biased;
                        reason = &mut cutoff => {
                            if polled
                                && let Some(output) = self.stop(work.as_mut()).await
                                && output.cutoff_publication.is_some()
                            {
                                return output;
                            }
                            let failure = self
                                .take_teardown_failure()
                                .unwrap_or(NodeFailure::Cancelled { reason });
                            return CallOutput::rejected(failure);
                        },
                        () = &mut external_wait, if !self.signal.is_cancelled() => self.handle.cancel(),
                        output = poll_fn(|cx| {
                            polled = true;
                            work.as_mut().poll(cx)
                        }) => return output,
                    }
                }
            })
            .await;
        if let Some(cutoff_publication) = &mut output.cutoff_publication {
            // The executor has stopped. Only the accepted refusal's ordered writes can wait.
            let mut settle = pin!(async {
                std::mem::take(&mut publications).settle().await;
                cutoff_publication.publish_failures().await;
            });
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cutoff, if !self.signal.is_cancelled() => self.handle.cancel(),
                    () = &mut external_wait, if !self.signal.is_cancelled() => self.handle.cancel(),
                    () = &mut settle => break,
                }
            }
        }
        (output, publications)
    }

    pub(super) async fn stop<F: Future>(&self, mut work: Pin<&mut F>) -> Option<F::Output> {
        self.handle.cancel();
        // Cooperative loops close their events on this poll. Other executors still stop at cutoff.
        tokio::task::unconstrained(poll_fn(|cx| match work.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some(output)),
            Poll::Pending => Poll::Ready(None),
        }))
        .await
    }
}
