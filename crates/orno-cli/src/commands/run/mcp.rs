//! Isolate file-mode stdout and translate MCP startup failures into lifecycle events.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use orno_core::agent::CancelSignal;
use orno_core::events::{Event, EventSink, ORNO_VERSION, RunFailure, RunUsage, StreamingSink};
use orno_core::execution::{PreparedRun, RunPreparationError};
#[cfg(all(test, unix))]
use orno_core::mcp::{McpSessionPool, McpSessionStartError};
use tokio::runtime::{Builder, Runtime};

use super::sdk_out::STDOUT_DRAIN_GRACE;
use crate::commands::{Interrupted, emit_interrupted};

const FILE_TERMINAL_GRACE: Duration = Duration::from_secs(2);

pub(super) struct FileOutput {
    sink: StreamingSink,
    runtime: Option<Runtime>,
    terminal_timed_out: AtomicBool,
    shutdown: CancelSignal,
}

impl FileOutput {
    pub(super) fn stdout(shutdown: CancelSignal) -> std::io::Result<Self> {
        Ok(Self {
            sink: StreamingSink::stdout(),
            runtime: Some(Builder::new_current_thread().build()?),
            terminal_timed_out: AtomicBool::new(false),
            shutdown,
        })
    }

    pub(super) fn streaming_sink(&self) -> &StreamingSink {
        &self.sink
    }

    pub(super) fn terminal_timed_out(&self) -> bool {
        self.terminal_timed_out.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl EventSink for FileOutput {
    async fn record(&self, event: Event) {
        let terminal = matches!(event, Event::RunFinished { .. });
        let mut record = pin!(self.sink.record(event));
        let write = poll_fn(|cx| {
            // StreamingSink starts its blocking writer on the runtime that polls it.
            let _entered = self.runtime.as_ref().expect("stdout runtime").enter();
            record.as_mut().poll(cx)
        });
        if terminal {
            let shutdown_grace = async {
                self.shutdown.cancelled().await;
                tokio::time::sleep(FILE_TERMINAL_GRACE).await;
            };
            tokio::select! {
                biased;
                () = write => {},
                () = shutdown_grace => {
                    self.terminal_timed_out.store(true, Ordering::Relaxed);
                    tracing::warn!("timed out publishing the file run terminal event");
                }
            }
        } else {
            write.await;
        }
    }
}

impl Drop for FileOutput {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // An open stdout pipe may still have a writer blocked in the OS.
            runtime.shutdown_background();
        }
    }
}

pub(super) async fn check_startup_output(
    run: PreparedRun,
    streaming_sink: Option<&StreamingSink>,
) -> anyhow::Result<PreparedRun> {
    if streaming_sink.is_some_and(StreamingSink::is_broken) {
        if let Err(error) = run.shutdown().await {
            tracing::error!(%error, "recording finalization failed");
        }
        anyhow::bail!(super::js::STREAM_WRITE_FAILED);
    }
    Ok(run)
}

pub(super) async fn report_startup_interrupt(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    signal: Interrupted,
) -> Interrupted {
    publish_startup_events(emit_interrupted(sink, run_id, false, Vec::new())).await;
    signal
}

async fn publish_startup_events(events: impl Future<Output = ()>) {
    if tokio::time::timeout(STDOUT_DRAIN_GRACE, events)
        .await
        .is_err()
    {
        tracing::warn!("timed out publishing terminal MCP startup events");
    }
}

pub(super) async fn report_startup_failure(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    error: RunPreparationError,
) -> anyhow::Error {
    if let RunPreparationError::Mcp { server, reason, .. } = &error {
        publish_startup_events(async {
            sink.record(Event::RunStarted {
                run_id: run_id.to_owned(),
                orno_version: ORNO_VERSION.to_owned(),
            })
            .await;
            sink.record(Event::RunFinished {
                run_id: run_id.to_owned(),
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(RunFailure::McpServerFailed {
                    server: server.clone(),
                    reason: reason.clone(),
                }),
                kept_worktrees: Vec::new(),
                usage: RunUsage::default(),
            })
            .await;
        })
        .await;
    }
    error.into()
}

#[cfg(all(test, unix))]
mod tests;
