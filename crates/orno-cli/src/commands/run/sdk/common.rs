//! Shared SDK bridge constants, config mapping, and wire framing helpers.

use std::future::Future;
use std::io;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use orno_core::error::ScriptError;
use orno_core::execution::ScriptRunOutcome;
use orno_core::execution::sdk_host::runner_config_from_start;
use orno_core::execution::sdk_protocol::{EngineFrame, StartRequest};
use serde::Serialize;
use tokio::sync::oneshot;

use super::super::flags::RunFlags;
use super::super::sdk_out::SdkOut;

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
pub(super) const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);
pub(super) const INPUT_QUEUE_CAPACITY: usize = 32;
pub(super) const REPLY_BATCH: usize = 16;
pub(super) const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";

/// Match the limits and defaults of the corresponding CLI flags.
pub(in crate::commands::run) fn run_flags(request: &StartRequest) -> Result<RunFlags> {
    let config = runner_config_from_start(request).map_err(|msg| anyhow!(msg))?;
    Ok(RunFlags {
        max_output_bytes: config.max_output_bytes,
        max_node_output_bytes: config.max_node_output_bytes,
        max_parallel_calls: config.max_parallel_calls,
        ..RunFlags::default()
    })
}

pub(super) fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

pub(super) fn stdout_stopped() -> ScriptError {
    ScriptError::Engine(STDOUT_STOPPED.to_string())
}

pub(in crate::commands::run) async fn send_finished(
    out: &SdkOut,
    outcome: &ScriptRunOutcome,
) -> Result<()> {
    let error = match (&outcome.ok, &outcome.error) {
        (_, Some(error)) => Some(error.to_string()),
        (false, None) => Some("run was interrupted".to_owned()),
        (true, None) => None,
    };
    let finished = EngineFrame::Finished {
        ok: outcome.ok,
        error: error.as_deref(),
    };
    let receipt = send(out, &finished)?;
    out.wait_for_terminal_flush(receipt).await.map(drop)
}

pub(in crate::commands::run) fn send(
    out: &SdkOut,
    message: &impl Serialize,
) -> Result<oneshot::Receiver<io::Result<bool>>> {
    out.send_json(message)
}

pub(super) async fn wait_for_flush(
    flushed: impl Future<Output = Result<io::Result<bool>, oneshot::error::RecvError>>,
) -> Result<bool> {
    flushed
        .await
        .context("SDK stdout writer stopped")?
        .context("writing an SDK run response")
}
