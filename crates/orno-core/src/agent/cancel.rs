//! Embedder cancellation of an agent call. The embedder keeps the
//! [`CancelHandle`] and passes the [`CancelSignal`] in `AgentRequest.cancel`.

use std::future::Future;

use tokio::sync::watch;

/// Creates a connected handle and signal; every clone of the signal sees the same cancel.
#[must_use]
pub fn cancel_pair() -> (CancelHandle, CancelSignal) {
    let (tx, rx) = watch::channel(false);
    (CancelHandle(tx), CancelSignal(rx))
}

/// Cancels the agent calls that carry its [`CancelSignal`]. Dropping it cancels nothing.
#[derive(Debug)]
pub struct CancelHandle(watch::Sender<bool>);

impl CancelHandle {
    /// Cancels every call holding a signal of this pair, now and later. Idempotent.
    pub fn cancel(&self) {
        // `send` leaves the value unchanged when no receiver is alive; `send_replace` always stores it.
        self.0.send_replace(true);
    }
}

/// The observing side of [`cancel_pair`], checked by the agent loop between steps.
#[derive(Debug, Clone)]
pub struct CancelSignal(watch::Receiver<bool>);

impl CancelSignal {
    /// Whether the handle has cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }

    /// Resolves once the handle cancels; stays pending forever if the handle is
    /// dropped without cancelling.
    pub async fn cancelled(&self) {
        let mut rx = self.0.clone();
        if rx.wait_for(|cancelled| *cancelled).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Runs `work` to completion, or drops it and returns `None` once `signal` cancels.
/// Biased to the cancel branch so a cancelled call never starts new work.
pub(super) async fn unless_cancelled<F: Future>(
    signal: Option<&CancelSignal>,
    work: F,
) -> Option<F::Output> {
    let Some(signal) = signal else {
        return Some(work.await);
    };
    tokio::select! {
        biased;
        () = signal.cancelled() => None,
        output = work => Some(output),
    }
}

/// Like [`unless_cancelled`] but biased to the answer, so a ready hook answer wins
/// over a cancel set with it; an already-cancelled call starts no hook.
pub(super) async fn answer_unless_cancelled<F: Future>(
    signal: Option<&CancelSignal>,
    work: F,
) -> Option<F::Output> {
    let Some(signal) = signal else {
        return Some(work.await);
    };
    if signal.is_cancelled() {
        return None;
    }
    tokio::select! {
        biased;
        output = work => Some(output),
        () = signal.cancelled() => None,
    }
}
