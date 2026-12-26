use super::*;
use crate::error::LlmError;

#[test]
fn classifies_auth_rate_limit_and_model_not_found_without_carrying_provider() {
    // Provider is on the parent event already; classification must
    // not duplicate it on the wire.
    assert!(matches!(
        LlmFailure::from_llm_error(
            &LlmError::AuthFailed {
                provider: "openai".into()
            },
            &Redactor::default(),
            512,
        ),
        LlmFailure::AuthFailed,
    ));
    assert!(matches!(
        LlmFailure::from_llm_error(
            &LlmError::RateLimited {
                provider: "openai".into()
            },
            &Redactor::default(),
            512,
        ),
        LlmFailure::RateLimited,
    ));
    assert!(matches!(
        LlmFailure::from_llm_error(
            &LlmError::ModelNotFound {
                provider: "openai".into(),
                model: "gpt-9".into(),
            },
            &Redactor::default(),
            512,
        ),
        LlmFailure::ModelNotFound,
    ));
}

#[test]
fn api_error_truncates_body_to_configured_cap() {
    // Body excerpts must respect the runner's max_output_bytes so a
    // provider that returns megabytes of debug HTML does not flood
    // the event log.
    let big = "x".repeat(10_000);
    let f = LlmFailure::from_llm_error(
        &LlmError::ApiError {
            provider: "anthropic".into(),
            status: 502,
            body: big,
        },
        &Redactor::default(),
        64,
    );
    match f {
        LlmFailure::ApiError {
            status,
            body_excerpt,
        } => {
            assert_eq!(status, 502);
            assert!(
                body_excerpt.ends_with('…'),
                "marker missing: {body_excerpt}"
            );
            assert!(
                body_excerpt.len() <= 64,
                "excerpt larger than cap: {} bytes",
                body_excerpt.len(),
            );
        },
        other => panic!("expected ApiError, got {other:?}"),
    }
}

#[test]
fn api_error_body_is_redacted_before_truncation() {
    let secrets =
        std::collections::BTreeMap::from([("k".to_string(), "sk-live-abcdef".to_string())]);
    let f = LlmFailure::from_llm_error(
        &LlmError::ApiError {
            provider: "openai".into(),
            status: 400,
            body: "bad key sk-live-abcdef".into(),
        },
        &Redactor::new(&secrets),
        512,
    );
    match f {
        LlmFailure::ApiError { body_excerpt, .. } => {
            assert_eq!(body_excerpt, "bad key ***");
        },
        other => panic!("expected ApiError, got {other:?}"),
    }
}

#[test]
fn transport_error_is_bounded() {
    // A transport error can carry a whole HTML error page; the wire
    // field must honor the same cap as `ApiError.body_excerpt`.
    let f = LlmFailure::from_llm_error(
        &LlmError::Transport(Box::new(std::io::Error::other("x".repeat(10_000)))),
        &Redactor::default(),
        64,
    );
    match f {
        LlmFailure::Transport { error } => {
            assert!(error.starts_with('x'), "head not kept: {error}");
            assert!(
                error.len() <= 64,
                "error larger than cap: {} bytes",
                error.len()
            );
        },
        other => panic!("expected Transport, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::transport(
    LlmError::Transport(Box::new(std::io::Error::other("boom hunter2"))),
    |f: &LlmFailure| matches!(
        f,
        LlmFailure::Transport { error } if error.contains("boom") && !error.contains("hunter2")
    ),
)]
#[case::config(
    LlmError::ConfigError("cfg hunter2".into()),
    |f: &LlmFailure| matches!(f, LlmFailure::ConfigError { message } if message == "cfg ***"),
)]
#[case::parse(
    LlmError::ParseError("bad hunter2".into()),
    |f: &LlmFailure| matches!(f, LlmFailure::ParseError { message } if message == "bad ***"),
)]
fn from_llm_error_covers_transport_config_parse(
    #[case] err: LlmError,
    #[case] expected: fn(&LlmFailure) -> bool,
) {
    let redactor = Redactor::new(&std::collections::BTreeMap::from([(
        "S".to_string(),
        "hunter2".to_string(),
    )]));
    let failure = LlmFailure::from_llm_error(&err, &redactor, 512);
    assert!(expected(&failure), "unexpected classification: {failure:?}");
}

#[test]
fn legacy_variants_fall_through_to_other_with_chain_preserved() {
    // `Rejected`, `NotImplemented`, and future non-exhaustive
    // additions degrade to `Other { message }` rather than getting
    // dropped. The Display chain must round-trip so a downstream
    // operator can still see the cause.
    let f = LlmFailure::from_llm_error(
        &LlmError::Rejected("payload too large".into()),
        &Redactor::default(),
        512,
    );
    match f {
        LlmFailure::Other { message } => {
            assert!(
                message.contains("payload too large"),
                "lost cause: {message}"
            );
        },
        other => panic!("expected Other, got {other:?}"),
    }
}

const EVENTS_MD: &str = include_str!("../../../../../docs/reference/events.md");

#[test]
fn every_tool_denial_code_is_documented() {
    for code in ToolDenialCode::ALL {
        let name = serde_json::to_value(code).expect("code serializes");
        let row = format!("| `{}` |", name.as_str().expect("a string"));
        assert!(EVENTS_MD.contains(&row), "events.md lacks a {row} row");
    }
}

#[test]
fn tool_denial_code_all_lists_every_variant() {
    let schema = serde_json::to_value(schemars::schema_for!(ToolDenialCode)).unwrap();
    let mut declared: Vec<String> = schema["oneOf"]
        .as_array()
        .expect("a string enum renders as oneOf")
        .iter()
        .map(|variant| variant["const"].as_str().expect("a const").to_owned())
        .collect();
    let mut listed: Vec<String> = ToolDenialCode::ALL
        .iter()
        .map(|code| {
            serde_json::to_value(code)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    declared.sort();
    listed.sort();
    assert_eq!(listed, declared, "ToolDenialCode::ALL is out of date");
}

#[test]
fn node_failure_message_covers_payload_and_executor_variants() {
    let cases = [
        (
            NodeFailure::NoExecutorRegistered {
                node_kind: "custom".into(),
            },
            "no executor is registered for `custom`",
        ),
        (
            NodeFailure::ExecutorError {
                error: "boom".into(),
            },
            "boom",
        ),
        (
            NodeFailure::NodePayloadFailure {
                exit_code: Some(2),
                signal: None,
                stderr_tail: Some("err".into()),
            },
            "exited with code 2: err",
        ),
        (
            NodeFailure::NodePayloadFailure {
                exit_code: None,
                signal: Some(9),
                stderr_tail: Some(String::new()),
            },
            "was killed by signal 9",
        ),
        (
            NodeFailure::NodePayloadFailure {
                exit_code: None,
                signal: None,
                stderr_tail: None,
            },
            "failed",
        ),
    ];
    for (failure, expected) in cases {
        assert_eq!(failure.message(), expected);
    }
}

#[test]
fn node_failure_message_covers_agent_and_lifecycle_variants() {
    let cases = [
        (
            NodeFailure::IterationLimitExceeded { max_iterations: 4 },
            "the agent used all 4 iterations without finishing",
        ),
        (
            NodeFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens,
            },
            "the tokens budget was exceeded",
        ),
        (
            NodeFailure::ToolDenied {
                tool_name: "Read".into(),
                reason: "outside".into(),
                reason_code: ToolDenialCode::OutsideRoots,
            },
            "tool `Read` was denied: outside",
        ),
        (
            NodeFailure::OutputSchemaViolation {
                errors: vec!["a".into(), "b".into()],
            },
            "the answer did not match output_schema: a; b",
        ),
        (
            NodeFailure::PrivacyBlocked,
            "agent blocked by privacy policy",
        ),
        (
            NodeFailure::ContextOverflow {
                reason: "too big".into(),
            },
            "too big",
        ),
        (
            NodeFailure::TimedOut {
                limit_secs: 5,
                stderr_tail: None,
            },
            "timed out after 5s",
        ),
        (
            NodeFailure::Cancelled {
                reason: "aborted".into(),
            },
            "cancelled: aborted",
        ),
    ];
    for (failure, expected) in cases {
        assert_eq!(failure.message(), expected);
    }
}

#[test]
fn run_failure_display_covers_every_variant() {
    let run_cases = [
        (
            RunFailure::Exception {
                message: "boom".into(),
                stack_tail: String::new(),
            },
            "run() threw: boom",
        ),
        (
            RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Cost,
            },
            "the run budget was exceeded (cost)",
        ),
        (
            RunFailure::InvalidOutput {
                reason: "NaN".into(),
            },
            "run() returned an unusable value: NaN",
        ),
        (
            RunFailure::MemoryLimit { limit_bytes: 1024 },
            "the script exceeded the 1024-byte memory limit",
        ),
        (
            RunFailure::Internal {
                message: "vm died".into(),
            },
            "vm died",
        ),
        (
            RunFailure::ReplayMiss {
                node_id: "a#1".into(),
                reason: "missing".into(),
            },
            "replay cannot answer call `a#1`: missing",
        ),
        (
            RunFailure::McpServerFailed {
                server: "srv".into(),
                reason: "exit 1".into(),
            },
            "MCP server `srv` failed to start: exit 1",
        ),
    ];
    for (failure, expected) in run_cases {
        assert_eq!(failure.to_string(), expected);
    }
}
