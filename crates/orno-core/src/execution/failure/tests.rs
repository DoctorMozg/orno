use super::*;
use crate::events::BudgetKind;

#[test]
fn a_budget_breach_maps_to_its_typed_failure() {
    let err = NodeError::Execution {
        id: "n".to_string(),
        source: Box::new(AgentError::BudgetExceeded {
            kind: BudgetKind::ToolCalls,
        }),
    };
    let failure = typed_agent_failure(&err, &Redactor::new(&Default::default()), 100);
    assert!(matches!(
        failure,
        Some(NodeFailure::BudgetExceeded {
            budget_kind: BudgetKind::ToolCalls
        })
    ));
}

#[test]
fn an_embedder_cancel_maps_to_cancelled() {
    let err = NodeError::Execution {
        id: "n".to_string(),
        source: Box::new(AgentError::Cancelled),
    };
    let failure = typed_agent_failure(&err, &Redactor::new(&Default::default()), 100);
    match failure {
        Some(NodeFailure::Cancelled { reason }) => {
            assert_eq!(reason, "cancelled by the embedder");
        },
        other => panic!("expected cancelled, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::unlisted(
    AgentError::UnknownToolCalled { name: "HackerTool".into() },
    "HackerTool",
    ToolDenialCode::NotListed,
)]
#[case::handler(
    AgentError::Tool {
        name: "Read".into(),
        source: ToolError::Denied { code: ToolDenialCode::Symlink, reason: "link".into() },
    },
    "Read",
    ToolDenialCode::Symlink,
)]
fn tool_refusals_map_to_tool_denied(
    #[case] error: AgentError,
    #[case] tool: &str,
    #[case] code: ToolDenialCode,
) {
    let err = NodeError::Execution {
        id: "n".to_string(),
        source: Box::new(error),
    };
    let failure = typed_agent_failure(&err, &Redactor::new(&Default::default()), 100);
    match failure {
        Some(NodeFailure::ToolDenied {
            tool_name,
            reason_code,
            ..
        }) => {
            assert_eq!(tool_name, tool);
            assert_eq!(reason_code, code);
        },
        other => panic!("expected tool_denied, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::unregistered_tool(AgentError::UnregisteredTool { name: "X".into() })]
#[case::hook_aborted(AgentError::HookAborted {
    hook: "before_dispatch".into(),
    reason: "ledger refused the turn".into(),
})]
fn untyped_agent_errors_stay_executor_errors(#[case] error: AgentError) {
    let err = NodeError::Execution {
        id: "n".to_string(),
        source: Box::new(error),
    };
    assert!(typed_agent_failure(&err, &Redactor::new(&Default::default()), 100).is_none());
}

#[test]
fn a_tool_denied_failure_serializes_its_reason_code() {
    let failure = NodeFailure::ToolDenied {
        tool_name: "Read".into(),
        reason: "outside".into(),
        reason_code: ToolDenialCode::OutsideRoots,
    };
    assert_eq!(
        serde_json::to_value(failure).unwrap(),
        serde_json::json!({
            "kind": "tool_denied",
            "tool_name": "Read",
            "reason": "outside",
            "reason_code": "outside_roots",
        })
    );
}

#[test]
fn remaining_agent_strictness_errors_map_to_typed_failures() {
    let secrets = std::collections::BTreeMap::from([("S".to_string(), "tok-secret".to_string())]);
    let redactor = Redactor::new(&secrets);

    let iter_err = NodeError::Execution {
        id: "n".into(),
        source: Box::new(AgentError::IterationLimitExceeded { max: 3 }),
    };
    assert!(matches!(
        typed_agent_failure(&iter_err, &redactor, 100),
        Some(NodeFailure::IterationLimitExceeded { max_iterations: 3 })
    ));

    let privacy_err = NodeError::Execution {
        id: "n".into(),
        source: Box::new(AgentError::PrivacyBlocked {
            decision: crate::vocab::Decision {
                disposition: crate::vocab::Disposition::Blocked(crate::vocab::BlockReason::Rule),
                rules: Vec::new(),
            },
        }),
    };
    assert!(matches!(
        typed_agent_failure(&privacy_err, &redactor, 100),
        Some(NodeFailure::PrivacyBlocked)
    ));

    let overflow_err = NodeError::Execution {
        id: "n".into(),
        source: Box::new(AgentError::ContextOverflow(
            crate::vocab::ContextBudgetError::NoCompletionCapacity,
        )),
    };
    assert!(matches!(
        typed_agent_failure(&overflow_err, &redactor, 100),
        Some(NodeFailure::ContextOverflow { .. })
    ));

    let schema_err = NodeError::Execution {
        id: "n".into(),
        source: Box::new(AgentError::OutputSchemaViolation {
            errors: vec!["bad tok-secret".into()],
        }),
    };
    match typed_agent_failure(&schema_err, &redactor, 100) {
        Some(NodeFailure::OutputSchemaViolation { errors }) => {
            assert_eq!(errors, vec!["bad ***"]);
        },
        other => panic!("expected OutputSchemaViolation, got {other:?}"),
    }
}
