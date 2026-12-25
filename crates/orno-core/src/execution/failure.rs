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
    let NodeError::Execution { source, .. } = err;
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
            tool_name: redactor.redact_bounded(name, max, Keep::Head),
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
mod tests;
