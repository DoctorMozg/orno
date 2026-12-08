//! Turning an executor error into the typed failure a call reports.

use crate::error::{AgentError, NodeError, ToolError};
use crate::events::failure::NOT_LISTED_REASON;
use crate::events::redactor::Keep;
use crate::events::{NodeFailure, Redactor, ToolDenialCode};

/// Map an agent's strictness termination to its typed wire failure. `None`
/// means the error has no dedicated variant and stays `ExecutorError`.
pub(crate) fn typed_agent_failure(
    err: &NodeError,
    redactor: &Redactor,
    max: usize,
) -> Option<NodeFailure> {
    // `AgentError::Llm` is transparent, so a direct downcast is enough;
    // walking `source()` would only reach the inner `LlmError`.
    let NodeError::Execution { source, .. } = err else {
        return None;
    };
    match source.downcast_ref::<AgentError>()? {
        AgentError::IterationLimitExceeded {
            max: max_iterations,
        } => Some(NodeFailure::IterationLimitExceeded {
            max_iterations: *max_iterations,
        }),
        AgentError::BudgetExceeded { kind } => {
            Some(NodeFailure::BudgetExceeded { budget_kind: *kind })
        },
        AgentError::PrivacyBlocked { .. } => Some(NodeFailure::PrivacyBlocked),
        AgentError::ContextOverflow(error) => Some(NodeFailure::ContextOverflow {
            reason: error.to_string(),
        }),
        AgentError::Tool {
            name,
            source: ToolError::Denied { code, reason },
        } => Some(NodeFailure::ToolDenied {
            tool_name: name.clone(),
            // Head, unlike the error chain's tail: a denial names the
            // offending path or cwd up front.
            reason: redactor.redact_bounded(reason, max, Keep::Head),
            reason_code: *code,
        }),
        AgentError::UnknownToolCalled { name } => Some(NodeFailure::ToolDenied {
            tool_name: redactor.redact_bounded(name, max, Keep::Head),
            reason: NOT_LISTED_REASON.to_string(),
            reason_code: ToolDenialCode::NotListed,
        }),
        AgentError::OutputSchemaViolation { errors } => Some(NodeFailure::OutputSchemaViolation {
            // Violations quote the model's rejected output.
            errors: errors
                .iter()
                .map(|e| redactor.redact_bounded(e, max, Keep::Head))
                .collect(),
        }),
        AgentError::Cancelled => Some(NodeFailure::Cancelled {
            reason: "cancelled by the embedder".to_string(),
        }),
        _ => None,
    }
}

/// Render an error with its full `source()` chain. `thiserror`'s `Display`
/// only emits the top-level variant, so a `NodeError::Execution` wrapping
/// `AgentError::BudgetExceeded` would read as `node `digest` failed` and hide
/// the budget breach the operator needs to see. Links are joined with `: `.
pub(crate) fn render_error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut current = err.source();
    while let Some(src) = current {
        out.push_str(": ");
        out.push_str(&src.to_string());
        current = src.source();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::BudgetKind;

    #[test]
    fn render_error_chain_walks_source_links() {
        let err = NodeError::Execution {
            id: "digest".to_string(),
            source: Box::new(AgentError::BudgetExceeded {
                kind: BudgetKind::Tokens,
            }),
        };
        let rendered = render_error_chain(&err);
        assert!(rendered.contains("node `digest` failed"), "{rendered}");
        assert!(rendered.contains("agent exceeded budget"), "{rendered}");
        assert!(rendered.contains("Tokens"), "{rendered}");
    }

    #[test]
    fn render_error_chain_handles_terminal_error() {
        let err = NodeError::NotImplemented {
            id: "stub".to_string(),
        };
        let rendered = render_error_chain(&err);
        assert!(rendered.contains("not implemented"));
        assert!(!rendered.ends_with(": "), "{rendered}");
    }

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
}
