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

pub use event::{CallMetadata, Event, MergeStatus, RunUsage};
pub use failure::{BudgetKind, LlmFailure, NodeFailure, RunFailure, ToolDenialCode};
pub use git_sink::GitEventSink;
pub use in_memory_sink::InMemorySink;
pub use redactor::{
    DeltaRedactor, RedactionSnapshot, Redactor, protect_diagnostic_with_snapshot,
    valid_output_schema,
};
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
mod tests {
    use super::event::RunUsage;
    use super::{
        CallMetadata, Event, EventEnvelope, NodeFailure, ToolDenialCode, Usage, truncate_excerpt,
        truncate_tail,
    };
    use crate::llm::{Effort, EffortResolution};
    use rstest::rstest;
    use serde_json::json;

    fn node_finished(failure: Option<NodeFailure>) -> Event {
        Event::NodeFinished {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            node_kind: "agent".into(),
            metadata: CallMetadata::default(),
            ok: failure.is_none(),
            failure,
        }
    }

    #[rstest]
    #[case::run_started(Event::RunStarted { run_id: "run_1".into(), orno_version: "3.0.0".into() }, 10)]
    #[case::run_finished(
        Event::RunFinished {
            run_id: "run_1".into(),
            ok: true,
            failed_nodes: vec![],
            output: None,
            error: None,
            kept_worktrees: vec![],
            usage: RunUsage::default(),
        },
        10
    )]
    #[case::llm_request_started(
        Event::LlmRequestStarted {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            provider: "openai".into(),
            model: "m".into(),
            prompt_excerpt: "hi".into(),
            system_excerpt: None,
            effort: None,
        },
        10
    )]
    #[case::llm_response_received(
        Event::LlmResponseReceived {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            finish_reason: None,
            usage: None,
            reported_usage: None,
            cost_usd: None,
            content_excerpt: String::new(),
        },
        10
    )]
    #[case::tool_call_recorded(
        Event::ToolCallRecorded {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            tool_name: "Read".into(),
            call_id: "c1".into(),
            input_excerpt: "{}".into(),
            output_excerpt: "ok".into(),
            reason_code: None,
        },
        10
    )]
    #[case::denied_tool_call_recorded(
        Event::ToolCallRecorded {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            tool_name: "Bash".into(),
            call_id: "c1".into(),
            input_excerpt: "{}".into(),
            output_excerpt: "denied".into(),
            reason_code: Some(ToolDenialCode::EffectDisallowed),
        },
        10
    )]
    #[case::tool_denied(
        Event::ToolDenied {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            tool_name: "Bash".into(),
            reason: "allow_mutations=false".into(),
            reason_code: ToolDenialCode::EffectDisallowed,
            terminal: false,
        },
        9
    )]
    #[case::node_finished_tool_denied(
        node_finished(Some(NodeFailure::ToolDenied {
            tool_name: "Bash".into(),
            reason: "not listed".into(),
            reason_code: ToolDenialCode::NotListed,
        })),
        9
    )]
    #[case::node_finished_privacy_blocked(node_finished(Some(NodeFailure::PrivacyBlocked)), 8)]
    #[case::node_finished_context_overflow(
        node_finished(Some(NodeFailure::ContextOverflow { reason: "too long".into() })),
        8
    )]
    #[case::node_finished_ok(node_finished(None), 7)]
    #[case::node_finished_other_failure(
        node_finished(Some(NodeFailure::IterationLimitExceeded { max_iterations: 3 })),
        7
    )]
    #[case::agent_iteration_started(
        Event::AgentIterationStarted {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            node_kind: "agent".into(),
            iteration: 0,
        },
        7
    )]
    fn envelope_schema_version_follows_the_event_shape(#[case] event: Event, #[case] version: u32) {
        assert_eq!(EventEnvelope::new(0, event).schema_version, version);
    }

    #[test]
    fn the_current_schema_version_is_10() {
        assert_eq!(super::CURRENT_SCHEMA_VERSION, 10);
    }

    #[test]
    fn usage_serializes_canonical_names_only() {
        let usage = Usage {
            input_tokens: 12,
            output_tokens: 4,
            total_tokens: 16,
            ..Usage::default()
        };

        let wire = serde_json::to_value(&usage).expect("serializes");

        assert_eq!(
            wire,
            json!({ "input_tokens": 12, "output_tokens": 4, "total_tokens": 16 })
        );
    }

    #[rstest]
    #[case::canonical(json!({ "input_tokens": 12, "output_tokens": 4, "total_tokens": 16 }))]
    #[case::pre_3_0(json!({ "prompt_tokens": 12, "completion_tokens": 4, "total_tokens": 16 }))]
    fn usage_reads_canonical_and_pre_3_0_names(#[case] wire: serde_json::Value) {
        let usage: Usage = serde_json::from_value(wire).expect("deserializes");
        assert_eq!(
            (usage.input_tokens, usage.output_tokens, usage.total_tokens),
            (12, 4, 16)
        );
    }

    #[test]
    fn usage_2_3_0_response_event_rewrites_with_canonical_names() {
        let old = json!({
            "type": "llm_response_received", "run_id": "run_1", "node_id": "a#1",
            "finish_reason": "stop",
            "usage": { "prompt_tokens": 12, "completion_tokens": 4, "total_tokens": 16 },
            "content_excerpt": "hi",
        });

        let event: Event = serde_json::from_value(old).expect("a 2.3.0 event reads");
        let wire = serde_json::to_value(&event).expect("serializes");

        assert_eq!(
            wire["usage"],
            json!({ "input_tokens": 12, "output_tokens": 4, "total_tokens": 16 })
        );
    }

    #[test]
    fn run_started_always_carries_orno_version() {
        let wire = serde_json::to_value(Event::RunStarted {
            run_id: "run_1".into(),
            orno_version: "3.0.0".into(),
        })
        .expect("serializes");
        assert_eq!(
            wire,
            json!({ "type": "run_started", "run_id": "run_1", "orno_version": "3.0.0" })
        );
    }

    #[rstest]
    #[case::default_usage(
        RunUsage::default(),
        json!({ "input_tokens": 0, "output_tokens": 0, "total_tokens": 0 })
    )]
    #[case::cached_and_priced(
        RunUsage {
            input_tokens: 100,
            output_tokens: 5,
            total_tokens: 105,
            cache_read_tokens: Some(30),
            cache_write_tokens: Some(20),
            cost_usd: Some(0.5),
        },
        json!({
            "input_tokens": 100, "output_tokens": 5, "total_tokens": 105,
            "cache_read_tokens": 30, "cache_write_tokens": 20, "cost_usd": 0.5,
        })
    )]
    fn run_finished_usage_is_always_on_the_wire(
        #[case] usage: RunUsage,
        #[case] expected: serde_json::Value,
    ) {
        let wire = serde_json::to_value(Event::RunFinished {
            run_id: "run_1".into(),
            ok: false,
            failed_nodes: vec![],
            output: None,
            error: None,
            kept_worktrees: vec![],
            usage,
        })
        .expect("serializes");
        assert_eq!(wire["usage"], expected, "{wire}");
    }

    #[rstest]
    #[case::substituted(
        Some(EffortResolution { requested: Effort::XHigh, resolved: Some("high".into()) }),
        Some(json!({ "requested": "XHIGH", "resolved": "high" }))
    )]
    #[case::endpoint_default(
        Some(EffortResolution { requested: Effort::High, resolved: None }),
        Some(json!({ "requested": "HIGH", "resolved": null }))
    )]
    #[case::no_effort(None, None)]
    fn llm_request_started_effort_is_on_the_wire_only_when_requested(
        #[case] effort: Option<EffortResolution>,
        #[case] expected: Option<serde_json::Value>,
    ) {
        let event = Event::LlmRequestStarted {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            provider: "openai".into(),
            model: "gpt-5".into(),
            prompt_excerpt: "hi".into(),
            system_excerpt: None,
            effort: effort.clone(),
        };

        let wire = serde_json::to_value(&event).expect("serializes");

        assert_eq!(wire.get("effort").cloned(), expected, "{wire}");
        let back: Event = serde_json::from_value(wire).expect("round-trips");
        assert!(
            matches!(back, Event::LlmRequestStarted { effort: e, .. } if e == effort),
            "effort must round-trip"
        );
    }

    #[rstest]
    #[case::denied(Some(ToolDenialCode::EffectDisallowed), Some(json!("effect_disallowed")))]
    #[case::allowed(None, None)]
    fn tool_call_recorded_reason_code_is_on_the_wire_only_when_denied(
        #[case] reason_code: Option<ToolDenialCode>,
        #[case] expected: Option<serde_json::Value>,
    ) {
        let wire = serde_json::to_value(Event::ToolCallRecorded {
            run_id: "run_1".into(),
            node_id: "a#1".into(),
            tool_name: "Bash".into(),
            call_id: "c1".into(),
            input_excerpt: "{}".into(),
            output_excerpt: "out".into(),
            reason_code,
        })
        .expect("serializes");
        assert_eq!(wire.get("reason_code").cloned(), expected, "{wire}");
    }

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
        let event = Event::LlmResponseReceived {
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
        let back: Event = serde_json::from_value(wire).expect("round-trips");
        assert!(matches!(back, Event::LlmResponseReceived { cost_usd: c, .. } if c == cost_usd));
    }
}
