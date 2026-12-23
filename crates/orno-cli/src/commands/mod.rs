use std::cell::Cell;
use std::future::Future;
use std::sync::Arc;

use orno_core::agent::{CancelHandle, CancelSignal, cancel_pair};

use orno_core::events::{Event, EventSink, ORNO_VERSION, RunUsage};

pub mod completions;
pub mod draft;
pub mod plan;
mod progress;
pub mod replay;
pub mod run;
pub mod schema;
pub mod script;
pub mod types;
pub mod validate;

/// A signal that asks `orno run` / `orno replay` to shut down gracefully.
// No #[non_exhaustive]: binary-private (the `orno` crate, never re-exported); add it if that changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShutdownSignal {
    /// SIGINT (Ctrl-C).
    Interrupt,
    /// SIGTERM, sent by CI runners and container runtimes to stop a job.
    Terminate,
}

impl ShutdownSignal {
    /// Conventional Unix exit code for "terminated by this signal"
    /// (128 + signal number).
    pub fn exit_code(self) -> u8 {
        match self {
            Self::Interrupt => 130,
            Self::Terminate => 143,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Interrupt => "SIGINT",
            Self::Terminate => "SIGTERM",
        }
    }
}

/// Shutdown-signal listeners. Installed as the first step of `run` and
/// `replay` so a signal that lands during setup is queued, not fatal.
pub struct ShutdownSignals {
    #[cfg(unix)]
    interrupt: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    terminate: Option<tokio::signal::unix::Signal>,
}

impl ShutdownSignals {
    /// Register SIGINT and SIGTERM handlers (Ctrl-C only off Unix). A
    /// registration failure is logged; that signal then never fires.
    pub fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::SignalKind;
            Self {
                interrupt: register(SignalKind::interrupt(), ShutdownSignal::Interrupt),
                terminate: register(SignalKind::terminate(), ShutdownSignal::Terminate),
            }
        }
        #[cfg(not(unix))]
        {
            Self {}
        }
    }

    /// Forward graceful cancellation while continuing to poll managed teardown.
    pub async fn drive<T>(
        self,
        request: &ShutdownRequest,
        work: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        self.drive_with_hook(request, || {}, work).await
    }

    /// Forward graceful cancellation, invoking `on_first_signal` immediately upon first signal.
    pub async fn drive_with_hook<T>(
        mut self,
        request: &ShutdownRequest,
        on_first_signal: impl FnOnce(),
        work: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        let mut work = std::pin::pin!(work);
        tokio::select! {
            biased;
            sig = self.recv() => {
                request.first.set(Some(sig));
                request.handle.cancel();
                on_first_signal();
            },
            result = &mut work => return result,
        }
        tokio::select! {
            biased;
            second = self.recv() => {
                tracing::warn!(signal = second.name(), "second signal; skipping graceful shutdown");
                Err(request.interrupted().into())
            },
            result = work => result,
        }
    }

    /// Wait for the next shutdown signal and log a WARN naming it, with the
    /// same wording for `run` and `replay` so log pipelines grep one string.
    pub async fn recv(&mut self) -> ShutdownSignal {
        let signal = self.next().await;
        match signal {
            ShutdownSignal::Interrupt => tracing::warn!(
                signal = signal.name(),
                "SIGINT received, attempting graceful shutdown"
            ),
            ShutdownSignal::Terminate => tracing::warn!(
                signal = signal.name(),
                "SIGTERM received, attempting graceful shutdown"
            ),
        }
        signal
    }

    #[cfg(unix)]
    async fn next(&mut self) -> ShutdownSignal {
        tokio::select! {
            () = wait_for(self.interrupt.as_mut()) => ShutdownSignal::Interrupt,
            () = wait_for(self.terminate.as_mut()) => ShutdownSignal::Terminate,
        }
    }

    #[cfg(not(unix))]
    async fn next(&mut self) -> ShutdownSignal {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::warn!(signal = "SIGINT", error = %e, "signal handler install failed");
            std::future::pending::<()>().await;
        }
        ShutdownSignal::Interrupt
    }
}

#[cfg(unix)]
fn register(
    kind: tokio::signal::unix::SignalKind,
    signal: ShutdownSignal,
) -> Option<tokio::signal::unix::Signal> {
    match tokio::signal::unix::signal(kind) {
        Ok(stream) => Some(stream),
        Err(e) => {
            tracing::warn!(signal = signal.name(), error = %e, "signal handler install failed");
            None
        },
    }
}

/// Resolve on the next delivery; never resolve when the handler is missing
/// or its stream has ended.
#[cfg(unix)]
async fn wait_for(stream: Option<&mut tokio::signal::unix::Signal>) {
    if let Some(stream) = stream
        && stream.recv().await.is_some()
    {
        return;
    }
    std::future::pending::<()>().await;
}

/// The host signal paired with core's neutral cancellation request.
pub struct ShutdownRequest {
    handle: CancelHandle,
    pub signal: CancelSignal,
    first: Cell<Option<ShutdownSignal>>,
}

impl ShutdownRequest {
    pub fn new() -> Self {
        let (handle, signal) = cancel_pair();
        Self {
            handle,
            signal,
            first: Cell::new(None),
        }
    }

    pub fn signal(&self) -> Option<Interrupted> {
        self.first.get().map(Interrupted)
    }

    pub fn interrupted(&self) -> Interrupted {
        Interrupted(
            self.first
                .get()
                .expect("a shutdown signal requested cancellation"),
        )
    }
}

/// Sentinel error returned by `orno run` / `orno replay` when a shutdown
/// signal arrived mid-run. `main` downcasts to this type and exits with
/// [`ShutdownSignal::exit_code`], so a wrapping shell can tell operator
/// cancellation from a pipeline failure (exit `1`).
///
/// Sentinel-via-error is used here instead of `std::process::exit`
/// because clippy's `disallowed-methods` policy refuses `process::exit`
/// — it skips Drop and tokio cleanup. By the time this error reaches
/// `main`, both subcommands have already emitted a sentinel
/// `RunFinished { ok: false }`, flushed any recording tapes, and (in
/// `run`) drained MCP servers under a 5s timeout.
#[derive(Debug)]
pub struct Interrupted(pub ShutdownSignal);

impl std::fmt::Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "interrupted by {}", self.0.name())
    }
}

impl std::error::Error for Interrupted {}

/// Sentinel in `RunFinished.failed_nodes` on SIGINT, so a stream reader
/// can tell an interrupted run from a node failure without the exit code.
const INTERRUPTED_FAILED_NODE: &str = "<interrupted>";

/// Emit the `RunFinished` that closes the stream of an interrupted run,
/// preceded by `RunStarted` when the runner never got to emit one.
/// `kept_worktrees` lists the worktrees the interrupted run left on disk.
pub(crate) async fn emit_interrupted(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    run_started: bool,
    kept_worktrees: Vec<String>,
) {
    if !run_started {
        sink.record(Event::RunStarted {
            run_id: run_id.to_string(),
            orno_version: ORNO_VERSION.to_string(),
        })
        .await;
    }
    sink.record(Event::RunFinished {
        run_id: run_id.to_string(),
        ok: false,
        failed_nodes: vec![INTERRUPTED_FAILED_NODE.to_string()],
        output: None,
        error: None,
        kept_worktrees,
        // No budget is reachable from the interrupt path.
        usage: RunUsage::default(),
    })
    .await;
}

#[cfg(test)]
mod emit_interrupted_tests {
    use orno_core::events::InMemorySink;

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
}
