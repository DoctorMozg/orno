//! Translate MCP startup failures and interrupts into lifecycle events.

use std::future::Future;
use std::sync::Arc;

use orno_core::events::{Event, EventSink, ORNO_VERSION, RunFailure, RunUsage, StreamingSink};
use orno_core::execution::{PreparedRun, RunPreparationError};
#[cfg(all(test, unix))]
use orno_core::mcp::{McpSessionPool, McpSessionStartError};

use super::shared::{STDOUT_DRAIN_GRACE, STREAM_WRITE_FAILED};
use crate::commands::{Interrupted, emit_interrupted};

pub(super) async fn check_startup_output(
    run: PreparedRun,
    streaming_sink: Option<&StreamingSink>,
) -> anyhow::Result<PreparedRun> {
    if streaming_sink.is_some_and(StreamingSink::is_broken) {
        if let Err(error) = run.shutdown().await {
            tracing::error!(%error, "recording finalization failed");
        }
        anyhow::bail!(STREAM_WRITE_FAILED);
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
