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
