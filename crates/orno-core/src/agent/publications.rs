//! Task-local event publication queue and nested loop cancellation relay.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::control::{CancelHandle, CancelSignal, cancel_pair};
use crate::events::{Event, EventSink};

type PendingEvent = Pin<Box<dyn Future<Output = ()> + Send>>;

tokio::task_local! {
    static AGENT_PUBLICATIONS: RefCell<AgentPublications>;
    static LOOP_CANCELLATION: Arc<LoopCancellation>;
}

struct LoopCancellation {
    caller: CancelSignal,
    runner: CancelSignal,
    handle: CancelHandle,
    signal: CancelSignal,
    parent: Option<Arc<Self>>,
}

impl LoopCancellation {
    fn relay(&self) -> bool {
        if self.signal.is_cancelled() {
            return true;
        }
        // A nested checkpoint can run before its parent's relay is polled again.
        if self.caller.is_cancelled()
            || self.runner.is_cancelled()
            || self.parent.as_deref().is_some_and(Self::relay)
        {
            self.handle.cancel();
            return true;
        }
        false
    }
}

/// Keeps outstanding lifecycle writes in call order during cancellation.
#[derive(Default)]
pub(crate) struct AgentPublications {
    pending: Vec<PendingEvent>,
    runner_cancel: Option<CancelSignal>,
    external_cancel: Option<CancelSignal>,
}

impl AgentPublications {
    pub(crate) async fn scope<F: Future>(
        runner_cancel: Option<CancelSignal>,
        external_cancel: Option<CancelSignal>,
        run: F,
    ) -> (F::Output, Self) {
        let scope = Self {
            runner_cancel,
            external_cancel,
            ..Self::default()
        };
        let scoped = AGENT_PUBLICATIONS.scope(RefCell::new(scope), run);
        tokio::pin!(scoped);
        let result = scoped.as_mut().await;
        let pending = scoped
            .take_value()
            .expect("agent publication scope")
            .into_inner();
        (result, pending)
    }

    pub(crate) fn runner_cancel() -> Option<CancelSignal> {
        AGENT_PUBLICATIONS
            .try_with(|scope| scope.borrow().runner_cancel.clone())
            .ok()
            .flatten()
    }

    pub(crate) async fn with_runner_cancel<F: Future>(
        caller: Option<CancelSignal>,
        run: impl FnOnce(Option<CancelSignal>) -> F,
    ) -> F::Output {
        let parent = LOOP_CANCELLATION.try_with(Arc::clone).ok();
        let Some(runner) = parent
            .as_ref()
            .map(|parent| parent.signal.clone())
            .or_else(Self::runner_cancel)
        else {
            return run(caller).await;
        };
        let Some(caller) = caller else {
            return run(Some(runner)).await;
        };
        let (handle, merged) = cancel_pair();
        let scope = Arc::new(LoopCancellation {
            caller: caller.clone(),
            runner: runner.clone(),
            handle,
            signal: merged.clone(),
            parent,
        });
        LOOP_CANCELLATION
            .scope(scope, async move {
                let work = run(Some(merged));
                tokio::pin!(work);
                tokio::select! {
                    biased;
                    () = caller.cancelled() => {},
                    () = runner.cancelled() => {},
                    output = &mut work => return output,
                }
                LOOP_CANCELLATION.with(|scope| scope.relay());
                work.await
            })
            .await
    }

    pub(crate) fn cancel_requested(cancel: Option<&CancelSignal>) -> bool {
        // A policy or hook can signal cancellation before its current executor poll returns.
        cancel.is_some_and(CancelSignal::is_cancelled)
            || LOOP_CANCELLATION
                .try_with(|scope| scope.relay())
                .unwrap_or(false)
            || AGENT_PUBLICATIONS
                .try_with(|scope| {
                    scope
                        .borrow()
                        .external_cancel
                        .as_ref()
                        .is_some_and(CancelSignal::is_cancelled)
                })
                .unwrap_or(false)
    }

    pub(crate) async fn run<F: Future>(run: F) -> F::Output {
        if AGENT_PUBLICATIONS.try_with(|_| ()).is_ok() {
            return run.await;
        }
        let (result, pending) = Self::scope(None, None, run).await;
        // Direct embedding can return on cancellation while the embedder's sink is paused.
        if !pending.is_empty() {
            tokio::spawn(pending.settle());
        }
        result
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(crate) async fn settle(self) {
        for publication in self.pending {
            publication.await;
        }
    }

    #[cfg(feature = "script")]
    pub(crate) fn defer(sink: Arc<dyn EventSink>, event: Event) {
        Self::enqueue(Box::pin(async move { sink.record(event).await }));
    }

    pub(crate) async fn record(
        sink: &Arc<dyn EventSink>,
        event: Event,
        cancel: Option<&CancelSignal>,
    ) {
        let (Some(cancel), Ok(empty)) = (
            cancel,
            AGENT_PUBLICATIONS.try_with(|queue| queue.borrow().is_empty()),
        ) else {
            sink.record(event).await;
            return;
        };
        let sink = Arc::clone(sink);
        let mut publication: PendingEvent = Box::pin(async move { sink.record(event).await });
        if empty {
            tokio::select! {
                biased;
                () = &mut publication => return,
                () = cancel.cancelled() => {},
            }
        }
        // Keep the already-polled write. Retrying it can duplicate an observed event.
        Self::enqueue(publication);
    }

    fn enqueue(publication: PendingEvent) {
        AGENT_PUBLICATIONS.with(|queue| queue.borrow_mut().pending.push(publication));
    }
}

/// Poll an already-running delegate first so cooperative descendants can close their events.
pub(crate) async fn finish_delegation<F: Future>(
    cancel: Option<&CancelSignal>,
    work: F,
) -> Option<F::Output> {
    if let Some(cancel) = cancel {
        tokio::select! {
            biased;
            output = work => Some(output),
            () = cancel.cancelled() => None,
        }
    } else {
        Some(work.await)
    }
}
