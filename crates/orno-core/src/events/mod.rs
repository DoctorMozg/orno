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

pub mod event;
pub mod failure;
pub mod in_memory_sink;
pub mod redactor;
pub mod sink;
pub mod streaming_sink;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub use event::{CallMetadata, Event, MergeStatus};
pub use failure::{BudgetKind, LlmFailure, NodeFailure, RunFailure, ToolDenialCode};
pub use in_memory_sink::InMemorySink;
pub use redactor::Redactor;
pub use sink::EventSink;
pub use streaming_sink::StreamingSink;

/// Re-export of `llm::Usage` so `LlmResponseReceived` can carry it
/// without cross-module coupling at the event-consumer layer.
pub use crate::llm::Usage;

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
            Event::ToolDenied { .. }
            | Event::NodeFinished {
                failure: Some(NodeFailure::ToolDenied { .. }),
                ..
            } => CURRENT_SCHEMA_VERSION,
            Event::NodeFinished {
                failure: Some(NodeFailure::PrivacyBlocked | NodeFailure::ContextOverflow { .. }),
                ..
            } => 8,
            _ => 7,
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
pub fn json_schema() -> schemars::Schema {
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
/// Existing event shapes continue to use version 7.
pub const CURRENT_SCHEMA_VERSION: u32 = 9;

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
pub(crate) fn truncate_excerpt(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    // A cap too small for the marker still gets a cut, just an unmarked one.
    let (budget, marker) = match max_bytes.checked_sub(TRUNCATION_MARKER.len()) {
        Some(budget) => (budget, TRUNCATION_MARKER),
        None => (max_bytes, ""),
    };
    let mut end = budget;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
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
    let mut start = s.len() - budget;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    format!("{marker}{}", &s[start..])
}

const TRUNCATION_MARKER: &str = "…";

#[cfg(test)]
mod tests {
    use super::{truncate_excerpt, truncate_tail};
    use rstest::rstest;

    #[rstest]
    #[case::small_cap("a".repeat(100), 10, "aaaaaaa…".to_string(), "…aaaaaaa".to_string())]
    #[case::default_like_cap(
        "a".repeat(100),
        64,
        format!("{}…", "a".repeat(61)),
        format!("…{}", "a".repeat(61)),
    )]
    #[case::cap_fits_only_marker("a".repeat(100), 3, "…".to_string(), "…".to_string())]
    #[case::cap_below_marker("a".repeat(100), 2, "aa".to_string(), "aa".to_string())]
    #[case::multibyte_boundary("é".repeat(50), 9, "ééé…".to_string(), "…ééé".to_string())]
    #[case::within_cap("short".to_string(), 10, "short".to_string(), "short".to_string())]
    fn excerpt_never_exceeds_cap(
        #[case] input: String,
        #[case] cap: usize,
        #[case] excerpt: String,
        #[case] tail: String,
    ) {
        // The cap is a wire-size promise, so the marker must fit inside it.
        let head_cut = truncate_excerpt(&input, cap);
        let tail_cut = truncate_tail(&input, cap);
        assert_eq!(head_cut, excerpt);
        assert_eq!(tail_cut, tail);
        assert!(
            head_cut.len() <= cap,
            "excerpt {} > cap {cap}",
            head_cut.len()
        );
        assert!(tail_cut.len() <= cap, "tail {} > cap {cap}", tail_cut.len());
    }

    #[rstest]
    #[case::priced(Some(0.25), true)]
    #[case::unpriced(None, false)]
    fn cost_is_on_the_wire_only_when_known(#[case] cost_usd: Option<f64>, #[case] present: bool) {
        let event = super::Event::LlmResponseReceived {
            run_id: "run_1".into(),
            node_id: "n".into(),
            finish_reason: None,
            usage: None,
            reported_usage: None,
            cost_usd,
            content_excerpt: String::new(),
        };
        let wire = serde_json::to_value(&event).expect("serializes");
        assert_eq!(wire.get("cost_usd").is_some(), present, "{wire}");
        let back: super::Event = serde_json::from_value(wire).expect("round-trips");
        assert!(
            matches!(back, super::Event::LlmResponseReceived { cost_usd: c, .. } if c == cost_usd)
        );
    }
}
