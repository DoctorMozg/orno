//! Versioned, append-only event envelope.
//!
//! The `schema_version` on the envelope and `#[non_exhaustive]` on `Event`
//! together let us grow the enum without breaking existing replay files.
//! Every envelope carries an RFC 3339 `timestamp` so log pipelines can
//! correlate events with wall clock without reconstructing from `seq`.
//!
//! Layout: `event.rs` holds the `Event` enum; `failure.rs` holds the
//! typed failure payloads (`NodeFailure`, `LlmFailure`) plus
//! `BudgetKind`. `mod.rs` owns the `EventEnvelope` wire
//! format, the schema version constant, and the `truncate_excerpt`
//! helper shared by the failure classifier and the agent loop's
//! excerpt emission.

pub(crate) mod event;
pub(crate) mod failure;
pub mod git_sink;
pub(crate) mod in_memory_sink;
pub(crate) mod redactor;
pub(crate) mod sink;
pub(crate) mod streaming_sink;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub use crate::middleware::privacy::protect_diagnostic_with_snapshot;
pub use event::{CallMetadata, Event, MergeStatus, RunUsage};
pub use failure::{BudgetKind, LlmFailure, NodeFailure, RunFailure, ToolDenialCode};
pub use git_sink::GitEventSink;
pub use in_memory_sink::InMemorySink;
pub use redactor::{DeltaRedactor, RedactionSnapshot, Redactor, valid_output_schema};
pub use sink::EventSink;
pub use streaming_sink::StreamingSink;

/// Re-export of `llm::Usage` so `LlmResponseReceived` can carry it
/// without cross-module coupling at the event-consumer layer.
pub use crate::vocab::Usage;

/// Wire envelope for every event persisted or broadcast.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct EventEnvelope {
    pub schema_version: u32,
    pub seq: u64,
    /// UTC wall-clock instant the event was emitted, serialized as RFC
    /// 3339 (`"2026-04-21T15:30:00.123456789Z"`). Distinct from `seq`:
    /// `seq` is a strictly-monotonic emission order, `timestamp` is a
    /// human-readable correlator that makes event streams legible in
    /// logs without a tool to decode them.
    #[serde(with = "time::serde::rfc3339")]
    #[schemars(with = "String")]
    pub timestamp: OffsetDateTime,
    pub event: Event,
}

impl EventEnvelope {
    /// Build an envelope with the current schema version and a freshly
    /// captured UTC timestamp. The caller owns `seq` because the
    /// script runner is the only component authoritative for emission
    /// order.
    #[must_use]
    pub fn new(seq: u64, event: Event) -> Self {
        let schema_version = match &event {
            Event::RunStarted { .. }
            | Event::RunFinished { .. }
            | Event::LlmRequestStarted { .. }
            | Event::LlmResponseReceived { .. }
            | Event::ToolCallRecorded { .. } => CURRENT_SCHEMA_VERSION,
            Event::ToolDenied { .. } => 9,
            Event::NodeFinished { failure, .. } => match failure {
                Some(NodeFailure::ToolDenied { .. }) => 9,
                Some(NodeFailure::PrivacyBlocked | NodeFailure::ContextOverflow { .. }) => 8,
                None
                | Some(
                    NodeFailure::NoExecutorRegistered { .. }
                    | NodeFailure::ExecutorError { .. }
                    | NodeFailure::NodePayloadFailure { .. }
                    | NodeFailure::IterationLimitExceeded { .. }
                    | NodeFailure::BudgetExceeded { .. }
                    | NodeFailure::OutputSchemaViolation { .. }
                    | NodeFailure::TimedOut { .. }
                    | NodeFailure::Cancelled { .. },
                ) => 7,
            },
            Event::NodeStarted { .. }
            | Event::AgentIterationStarted { .. }
            | Event::LlmRequestFailed { .. }
            | Event::WorktreeCreated { .. }
            | Event::MergeStep { .. }
            | Event::SubagentStarted { .. }
            | Event::SubagentCompleted { .. }
            | Event::SubagentFailed { .. }
            | Event::SubagentDepthExceeded { .. }
            | Event::NodeTimedOut { .. }
            | Event::McpServerStarting { .. }
            | Event::McpServerHandshaked { .. }
            | Event::McpToolCallSent { .. }
            | Event::McpToolCallCompleted { .. }
            | Event::McpServerShuttingDown { .. }
            | Event::McpServerExited { .. }
            | Event::McpServerCrashed { .. }
            | Event::NodeOutputTruncated { .. }
            | Event::HistoryCompacted { .. } => 7,
        };
        Self {
            schema_version,
            seq,
            timestamp: OffsetDateTime::now_utc(),
            event,
        }
    }
}

/// JSON Schema of the serialized [`EventEnvelope`], as `orno schema --events`
/// prints it.
#[must_use]
pub(crate) fn json_schema() -> schemars::Schema {
    schemars::generate::SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator()
        .into_root_schema_for::<EventEnvelope>()
}

/// Wire-format version, bumped on any change that breaks readers. Version 5
/// added `RunFinished.output` / `error`, `NodeFailure::Cancelled`, and the
/// call ids `<name>#<n>` with kinds `agent` and `cmd`. Version 6 removed
/// `Event::NodeSkipped`, `RunFinished.skipped_nodes` and
/// `NodeFailure::TemplateRenderFailed` along with the pipeline format that
/// produced them. Version 7 added `Event::WorktreeCreated`,
/// `RunFinished.kept_worktrees`, `BudgetKind::Worktrees`, `Event::MergeStep`
/// and the node kinds `worktree` and `merge`. Version 8 adds middleware
/// failure variants. Version 9 adds `reason_code` and `terminal` to
/// `tool_denied` and `reason_code` to the `tool_denied` node failure.
/// Version 10 renames usage counts to `input_tokens` / `output_tokens` and adds
/// `run_started.orno_version`, `run_finished.usage`, `llm_request_started.effort`
/// and `tool_call_recorded.reason_code`. Other event shapes keep version 7.
pub const CURRENT_SCHEMA_VERSION: u32 = 10;

/// Version of the orno-core library, reported on `run_started`.
pub const ORNO_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Keep the head of a string on a UTF-8 boundary, suffixed with `"…"`
/// when truncation occurred; the result, marker included, fits `max_bytes`.
/// HTTP error bodies put the actionable signal at the *front* (status
/// text, JSON `error.message`); truncating from the head would drop
/// exactly that — opposite of stderr tails where the cause sits at the end.
///
/// The same head-retention semantics apply to prompt and response
/// excerpts on `LlmRequestStarted` / `LlmResponseReceived`:
/// a rendered prompt starts with the operator instruction, and a model
/// response starts with the direct answer — truncating either from
/// the back keeps the part a human would actually read first.
#[must_use]
pub fn truncate_excerpt(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    // A cap too small for the marker still gets a cut, just an unmarked one.
    let (budget, marker) = match max_bytes.checked_sub(TRUNCATION_MARKER.len()) {
        Some(budget) => (budget, TRUNCATION_MARKER),
        None => (max_bytes, ""),
    };
    let end = s.floor_char_boundary(budget);
    format!("{}{marker}", &s[..end])
}

/// Keep the tail of a string on a UTF-8 boundary, prefixed with `"…"`
/// when truncation occurred; the result, marker included, fits `max_bytes`.
/// The cause of a failed process sits at the end of its stderr, so the
/// tail is what matters.
pub(crate) fn truncate_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let (budget, marker) = match max_bytes.checked_sub(TRUNCATION_MARKER.len()) {
        Some(budget) => (budget, TRUNCATION_MARKER),
        None => (max_bytes, ""),
    };
    let start = s.ceil_char_boundary(s.len() - budget);
    format!("{marker}{}", &s[start..])
}

const TRUNCATION_MARKER: &str = "…";

#[cfg(test)]
mod tests;
