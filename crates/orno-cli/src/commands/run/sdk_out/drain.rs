//! Graceful stdout shutdown and [`DrainGuard`] backstop for SDK runs.

use std::sync::PoisonError;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::sync::oneshot;

use super::super::shared::{STDOUT_DRAIN_GRACE, STREAM_WRITE_FAILED};
use super::queue::SdkOut;
use super::writer::Drain;
use crate::commands::{Interrupted, ShutdownRequest};

macro_rules! sdk_out_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk_out", tracing::Level::DEBUG, $($tt)*)
    };
}

macro_rules! sdk_out_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk_out", tracing::Level::INFO, $($tt)*)
    };
}

macro_rules! sdk_out_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno::commands::run::sdk_out", tracing::Level::WARN, $($tt)*)
    };
}

impl SdkOut {
    /// Closes the queue and waits using a Condvar predicate loop that immediately observes
    /// monotonic deadline updates from `trigger_shutdown()`. Idempotent.
    pub(in crate::commands::run) fn shutdown(&self) -> Drain {
        self.shutdown_inner(STDOUT_DRAIN_GRACE)
    }

    #[cfg(test)]
    pub(in crate::commands::run) fn shutdown_with_grace(&self, grace: Duration) -> Drain {
        self.shutdown_inner(grace)
    }

    fn shutdown_inner(&self, grace: Duration) -> Drain {
        let mut cached = self
            .0
            .shutdown
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(drain) = *cached {
            return drain;
        }
        let fallback_deadline = std::time::Instant::now() + grace;
        let mut queue = self.0.lines.lock().unwrap_or_else(PoisonError::into_inner);
        queue.closed_clean = true;
        self.0.state.event_capacity.close();
        self.0.condvar.notify_all();

        let mut timed_out = false;
        while queue.writer_alive {
            let now = std::time::Instant::now();
            let mut effective = fallback_deadline;
            if let Some(dl) =
                (*self.0.state.shutdown_deadline.borrow()).map(tokio::time::Instant::into_std)
            {
                effective = effective.min(dl);
            }
            if effective <= now {
                timed_out = true;
                break;
            }
            let remaining = effective.saturating_duration_since(now);
            let (guard, _) = self
                .0
                .condvar
                .wait_timeout(queue, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            queue = guard;
        }
        let broken = queue.broken || self.is_broken();
        drop(queue);
        let drain = if broken {
            Drain::Broken
        } else if timed_out {
            sdk_out_warn!(
                sdk.grace_secs = grace.as_secs(),
                "SDK stdout drain timed out"
            );
            Drain::TimedOut
        } else {
            Drain::Clean
        };
        sdk_out_debug!(sdk.drain = ?drain, "SDK stdout shut down");
        *cached = Some(drain);
        drain
    }
}

/// Owns the SDK stdout shutdown of `orno sdk-run`; `Drop` is the backstop when `finish` never ran.
pub(in crate::commands::run) struct DrainGuard(Option<SdkOut>);

impl DrainGuard {
    pub(in crate::commands::run) fn new(out: SdkOut) -> Self {
        Self(Some(out))
    }

    #[cfg(test)]
    pub(in crate::commands::run) async fn finish(self, result: Result<()>) -> Result<()> {
        let shutdown = ShutdownRequest::new();
        self.finish_with_shutdown(result, &shutdown).await
    }

    /// Consumes `self.0.take()` and drains on a detached OS thread so second-signal cancellation
    /// never blocks in `Drop` or Tokio runtime shutdown; preserves `Interrupted`.
    pub(in crate::commands::run) async fn finish_with_shutdown(
        mut self,
        result: Result<()>,
        shutdown: &ShutdownRequest,
    ) -> Result<()> {
        let Some(out) = self.0.take() else {
            return result;
        };
        let (tx, rx) = oneshot::channel();
        thread::Builder::new()
            .name("orno-sdk-drain".into())
            .spawn(move || {
                let _ = tx.send(out.shutdown());
            })
            .context("spawning SDK stdout drain thread")?;
        let drain = rx.await.context("draining SDK stdout")?;
        match result {
            Err(err) if err.downcast_ref::<Interrupted>().is_some() => {
                sdk_out_info!(sdk.drain = ?drain, "SDK run interrupted");
                Err(err)
            },
            _ if shutdown.signal().is_some() => {
                let sig = shutdown.signal().expect("checked shutdown signal");
                sdk_out_info!(sdk.drain = ?drain, "SDK run interrupted");
                Err(sig.into())
            },
            result if drain == Drain::Clean => result,
            result => {
                if let Err(err) = &result {
                    sdk_out_warn!(
                        error = %format_args!("{err:#}"),
                        sdk.drain = ?drain,
                        "SDK run failed and its output is incomplete"
                    );
                }
                bail!(STREAM_WRITE_FAILED)
            },
        }
    }
}

impl Drop for DrainGuard {
    fn drop(&mut self) {
        if let Some(out) = self.0.take() {
            if out.is_shutdown_triggered() {
                out.close_clean_nonblocking();
            } else {
                out.shutdown();
            }
        }
    }
}
