//! Leaf constants and error types shared across `commands::run` without cycles.

use std::time::Duration;

use orno_core::execution::sdk_protocol::RefusalKind;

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
