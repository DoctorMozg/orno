//! Private stdio protocol between SDK clients and the Rust runner.

mod bridge;
mod channels;
mod deltas;
mod frame;
mod in_flight;
mod reply_privacy;
mod session;
mod settlement;
mod sink;
#[path = "../sdk_stdout.rs"]
mod stdout;
mod wire_repair;

use std::future::Future;
use std::io::{self, Write};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use orno_core::error::ScriptError;
use orno_core::execution::sdk_protocol::{EngineFrame, StartRequest};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome};
use serde::Serialize;
use serde_json::Number;
use tokio::sync::oneshot;

use super::sdk_out::SdkOut;
use super::{RunFlags, max_parallel_calls};
pub(super) use frame::{FrameGate, StdoutFrame, stdout_timeout};
pub(super) use session::{BridgeHandle, Session, SessionOpen, SessionOpenError};
pub(super) use sink::SdkEventSink;

pub(super) fn open_stdout() -> io::Result<impl Write> {
    stdout::open()
}

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);
const INPUT_QUEUE_CAPACITY: usize = 32;
const REPLY_BATCH: usize = 16;
const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";
const STDOUT_RETRY_INTERVAL: Duration = Duration::from_millis(1);

/// Match the limits and defaults of the corresponding CLI flags.
pub(super) fn run_flags(request: &StartRequest) -> Result<RunFlags> {
    let defaults = RunnerConfig::default();
    let max_parallel_calls = match option_count("max_parallel", request.max_parallel.as_ref())? {
        Some(value) => max_parallel_calls(value)
            .map_err(|reason| anyhow!("SDK option `max_parallel` {reason}"))?,
        None => defaults.max_parallel_calls,
    };
    Ok(RunFlags {
        max_output_bytes: option_bytes("excerpt_bytes", request.excerpt_bytes.as_ref())?
            .unwrap_or(defaults.max_output_bytes),
        max_node_output_bytes: option_bytes(
            "max_node_output_bytes",
            request.max_node_output_bytes.as_ref(),
        )?
        .unwrap_or(defaults.max_node_output_bytes),
        max_parallel_calls,
        ..RunFlags::default()
    })
}

fn option_count(option: &str, value: Option<&Number>) -> Result<Option<u64>> {
    value
        .map(|number| {
            number.as_u64().with_context(|| {
                format!("SDK option `{option}` must be a non-negative integer, got {number}")
            })
        })
        .transpose()
}

fn option_bytes(option: &str, value: Option<&Number>) -> Result<Option<usize>> {
    option_count(option, value)?
        .map(|bytes| {
            usize::try_from(bytes)
                .with_context(|| format!("SDK option `{option}` is too large, got {bytes}"))
        })
        .transpose()
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

fn stdout_stopped() -> ScriptError {
    ScriptError::Engine(STDOUT_STOPPED.to_string())
}

pub(super) async fn send_finished(out: &SdkOut, outcome: &ScriptRunOutcome) -> Result<()> {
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

pub(super) fn send(
    out: &SdkOut,
    message: &impl Serialize,
) -> Result<oneshot::Receiver<io::Result<bool>>> {
    let frame = StdoutFrame::json(message, FrameGate::None)?;
    Ok(out.enqueue_frame(frame)?)
}

async fn wait_for_flush(
    flushed: impl Future<Output = Result<io::Result<bool>, oneshot::error::RecvError>>,
) -> Result<bool> {
    flushed
        .await
        .context("SDK stdout writer stopped")?
        .context("writing an SDK run response")
}

#[cfg(test)]
pub(in crate::commands::run) mod tests;

#[cfg(test)]
mod rust_custom_tests;
