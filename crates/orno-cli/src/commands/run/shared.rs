//! Leaf constants and error types shared across `commands::run` without cycles.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use orno_core::events::StreamingSink;
use orno_core::execution::sdk_protocol::RefusalKind;
use orno_core::execution::{ReplayTape, ScriptRunInputs, ScriptRunOutcome, ScriptTape};
use orno_core::pipeline::PipelineSpec;
use serde_json::Value;
use tokio::time::Instant;

/// The SDK and file runner both fail when their output stream loses frames.
pub(super) const STREAM_WRITE_FAILED: &str =
    "event stream write failed (downstream closed?); run output is incomplete";

/// How long shutdown waits for stdout writers to drain (5 s).
pub(super) const STDOUT_DRAIN_GRACE: Duration = Duration::from_secs(5);

/// Poll interval while retrying non-blocking stdout writes under backpressure.
pub(super) const STDOUT_RETRY_INTERVAL: Duration = Duration::from_millis(1);

/// Typed pre-start refusal emitted as `EngineFrame::Refused` before `started`.
#[derive(Debug)]
pub(super) struct SdkRefusal {
    pub kind: RefusalKind,
    pub message: String,
}

impl SdkRefusal {
    /// Construct a refusal whose message is never empty or whitespace-only.
    pub(super) fn new(kind: RefusalKind, message: impl Into<String>) -> Self {
        let message = message.into();
        let message = if message.trim().is_empty() {
            "***".to_owned()
        } else {
            message
        };
        Self { kind, message }
    }

    pub(super) fn wire_message(&self) -> &str {
        if self.message.trim().is_empty() {
            "***"
        } else {
            self.message.as_str()
        }
    }
}

impl std::fmt::Display for SdkRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SdkRefusal {}

pub(super) fn sdk_refusal(kind: RefusalKind, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(SdkRefusal::new(kind, message))
}

/// A failed run exits 1 with the reason `run_finished` carries; a broken
/// stdout is reported first because the stream is then incomplete.
pub(crate) fn finish_script_run(
    streaming_sink: &StreamingSink,
    outcome: &ScriptRunOutcome,
) -> Result<()> {
    if streaming_sink.is_broken() {
        bail!(STREAM_WRITE_FAILED);
    }
    check_run_outcome(outcome)
}

pub(super) fn check_run_outcome(outcome: &ScriptRunOutcome) -> Result<()> {
    if outcome.ok {
        return Ok(());
    }
    match &outcome.error {
        Some(error) => bail!("run failed: {error}"),
        None => bail!("run failed"),
    }
}

/// Build `ScriptRunInputs` for offline CLI and SDK replay from the loaded tape header.
pub(in crate::commands) fn replay_run_inputs(
    tape: ReplayTape,
    spec: PipelineSpec,
    env: BTreeMap<String, String>,
    plan_value: Value,
    started_at: Instant,
) -> ScriptRunInputs {
    let run_id = tape.header().run_id.clone();
    let clock_ms = tape.header().clock_ms;
    ScriptRunInputs {
        run_id,
        spec: Arc::new(spec),
        env,
        clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at,
    }
}
