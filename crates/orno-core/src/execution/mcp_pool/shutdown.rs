//! Bounded inline teardown and crash draining for [`McpSessionPool`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;
use tracing::instrument;

use crate::events::Event;
use crate::mcp::McpClient;

use super::{
    McpSessionConfig, McpSessionPool, McpSessionStartError, McpStartupCancel, SHUTDOWN_GRACE,
    ServerFailure,
};

macro_rules! mcp_pool_warn {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::mcp_pool", tracing::Level::WARN, $($tt)*)
    };
}

type DrainFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

const EXIT_PUBLICATION_GRACE: Duration = Duration::from_millis(500);

impl McpSessionPool {
    pub(super) async fn shutdown_observing_cancel(
        self,
        initial_deadline: Option<Instant>,
        cancel_rx: watch::Receiver<McpStartupCancel>,
    ) {
        let default_deadline = initial_deadline.unwrap_or_else(|| Instant::now() + SHUTDOWN_GRACE);
        let (deadline_tx, deadline_rx) = watch::channel(default_deadline);
        let was_cancelled = AtomicBool::new(true);
        tokio::select! {
            biased;
            () = observe_cancel_updates(cancel_rx, deadline_tx, &was_cancelled) => unreachable!(),
            () = self.shutdown_until_watch(deadline_rx) => {},
        }
    }

    pub(super) async fn finish_server_failure(
        self,
        failure: ServerFailure,
        startup_deadline: Instant,
        cancel_rx: watch::Receiver<McpStartupCancel>,
    ) -> Result<Self, McpSessionStartError> {
        let crash = Event::McpServerCrashed {
            run_id: self.config.run_id.clone(),
            server: failure.server.clone(),
            reason: failure.reason.clone(),
        };
        let sink = Arc::clone(&self.config.sink);
        let default_deadline = Instant::now() + SHUTDOWN_GRACE;
        let (deadline_tx, deadline_rx) = watch::channel(default_deadline);
        let crash_rx = deadline_rx.clone();
        let was_cancelled = AtomicBool::new(false);
        let drain = async {
            let _ = tokio::join!(
                biased;
                timeout_until_watch(&crash_rx, Duration::ZERO, Some(startup_deadline), sink.record(crash)),
                self.shutdown_until_watch(deadline_rx),
            );
        };
        tokio::select! {
            biased;
            () = observe_cancel_updates(cancel_rx, deadline_tx, &was_cancelled) => unreachable!(),
            () = drain => {},
        }
        if was_cancelled.load(Ordering::SeqCst) {
            Err(McpSessionStartError::Cancelled)
        } else {
            Err(McpSessionStartError::Server {
                server: failure.server,
                reason: failure.reason,
                source: failure.source,
            })
        }
    }

    /// Close every session concurrently under a shared five-second deadline.
    /// Lifecycle recording is best effort within that deadline and can stall independently of closing.
    ///
    /// `McpServerExited` records local teardown completion or cutoff.
    #[instrument(target = "orno_core::execution::mcp_pool", skip_all, fields(pipeline.run_id = %self.config.run_id))]
    pub async fn shutdown(self) {
        self.shutdown_until(Instant::now() + SHUTDOWN_GRACE).await;
    }

    /// Close every session concurrently under `deadline`, polling all per-server
    /// drain futures inline so aborting or dropping this future synchronously
    /// drops every `sink.record(...)` future and every `McpClient`.
    pub(crate) async fn shutdown_until(self, deadline: Instant) {
        let (_tx, deadline_rx) = watch::channel(deadline);
        self.shutdown_until_watch(deadline_rx).await;
    }

    async fn shutdown_until_watch(self, deadline_rx: watch::Receiver<Instant>) {
        drop(self.handlers);
        let config = Arc::new(self.config);
        let mut drains: Vec<Option<DrainFuture>> = self
            .clients
            .into_iter()
            .map(|client| {
                let config = Arc::clone(&config);
                let rx = deadline_rx.clone();
                let fut: DrainFuture = Box::pin(drain_client(client, config, rx));
                Some(fut)
            })
            .collect();
        poll_all_inline(&mut drains).await;
    }
}

async fn observe_cancel_updates(
    mut cancel_rx: watch::Receiver<McpStartupCancel>,
    deadline_tx: watch::Sender<Instant>,
    was_cancelled: &AtomicBool,
) {
    loop {
        if let McpStartupCancel::Cancelled(limit) = *cancel_rx.borrow_and_update() {
            was_cancelled.store(true, Ordering::SeqCst);
            if let Some(limit) = limit {
                deadline_tx.send_if_modified(|current| {
                    if limit < *current {
                        *current = limit;
                        true
                    } else {
                        false
                    }
                });
            }
        }
        if cancel_rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn drain_client(
    client: Arc<dyn McpClient>,
    config: Arc<McpSessionConfig>,
    deadline_rx: watch::Receiver<Instant>,
) {
    let server = client.server_name().to_owned();
    let starting = config.sink.record(Event::McpServerShuttingDown {
        run_id: config.run_id.clone(),
        server: server.clone(),
    });
    let (_, result) = tokio::join!(
        timeout_until_watch(&deadline_rx, EXIT_PUBLICATION_GRACE, None, starting),
        timeout_until_watch(
            &deadline_rx,
            EXIT_PUBLICATION_GRACE,
            None,
            client.shutdown()
        ),
    );
    drop(client);
    match result {
        Ok(Ok(())) => {},
        Ok(Err(error)) if !config.metadata_only => {
            let detail = error.to_string();
            mcp_pool_warn!(
                mcp.server = %server,
                error = %config.redactor.redact(&detail),
                "MCP server shutdown failed"
            );
        },
        Ok(Err(_)) => mcp_pool_warn!(mcp.server = %server, "MCP server shutdown failed"),
        Err(()) => {
            mcp_pool_warn!(mcp.server = %server, "MCP shutdown exceeded grace window");
        },
    }
    let _ = timeout_until_watch(
        &deadline_rx,
        Duration::ZERO,
        None,
        config.sink.record(Event::McpServerExited {
            run_id: config.run_id.clone(),
            server,
        }),
    )
    .await;
}

async fn timeout_until_watch<F: Future>(
    deadline_rx: &watch::Receiver<Instant>,
    subtract: Duration,
    cap: Option<Instant>,
    future: F,
) -> Result<F::Output, ()> {
    let mut rx = deadline_rx.clone();
    let mut future = std::pin::pin!(future);
    let mut rx_open = true;
    loop {
        let current = *rx.borrow_and_update();
        let base = current.checked_sub(subtract).unwrap_or(current);
        let target = cap.map_or(base, |limit| base.min(limit));
        let sleep = tokio::time::sleep_until(target);
        tokio::select! {
            biased;
            output = &mut future => return Ok(output),
            () = sleep => return Err(()),
            changed = rx.changed(), if rx_open => {
                if changed.is_err() {
                    rx_open = false;
                }
            },
        }
    }
}

async fn poll_all_inline(futures: &mut [Option<DrainFuture>]) {
    std::future::poll_fn(|cx| {
        let mut all_ready = true;
        for slot in futures.iter_mut() {
            if let Some(fut) = slot.as_mut() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(()) => *slot = None,
                    Poll::Pending => all_ready = false,
                }
            }
        }
        if all_ready {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}
