//! Agent-loop errors.

use thiserror::Error;

use super::{LlmError, ToolError};

/// Agent-loop errors surfaced from [`crate::agent::Agent::run`]. Carries
/// the variants enforced by the strictness contract: `InvalidPolicy`,
/// `IterationLimitExceeded`, `UnknownToolCalled`, `UnregisteredTool`,
/// `BudgetExceeded`, `OutputSchemaViolation`, and `ParseFailed`.
/// `HookAborted` is raised when an embedder's [`crate::agent::LoopHooks`] stops the run,
/// whether the hook fired in this agent or in a subagent at any depth.
/// `Cancelled` is raised when the embedder cancels through `AgentRequest.cancel`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AgentError {
    /// The agent policy is internally inconsistent (e.g. `max_iterations`
    /// is zero). Raised before any LLM call so the operator sees a
    /// configuration error rather than a mid-run transport failure.
    #[error("invalid agent policy: {0}")]
    InvalidPolicy(String),

    /// Agent exhausted `max_iterations` without reaching a `stop`
    /// finish reason.
    #[error("agent exceeded max_iterations ({max})")]
    IterationLimitExceeded { max: u32 },

    /// The LLM called a tool not listed in `allowed_tools`. Reported as
    /// `NodeFailure::ToolDenied` with `reason_code: not_listed`.
    #[error("agent called unknown tool `{name}`")]
    UnknownToolCalled { name: String },

    /// `allowed_tools` names a tool no handler is registered for: a
    /// configuration error raised before any LLM call.
    #[error("allowed_tools names `{name}`, but no handler is registered for it")]
    UnregisteredTool { name: String },

    /// A running budget dimension was exceeded. `kind` is shared between
    /// the error surface and the event surface.
    #[error("agent exceeded budget: {kind:?}")]
    BudgetExceeded { kind: crate::vocab::BudgetKind },

    /// The provider request could not fit under its configured context budget.
    #[error(transparent)]
    ContextOverflow(crate::vocab::ContextBudgetError),

    /// The model never produced an answer matching `output_schema`: the
    /// correction budget for invalid or missing `Respond` calls ran out.
    /// `errors` holds the violations from the last attempt.
    #[error("agent output did not match output_schema: {}", .errors.join("; "))]
    OutputSchemaViolation { errors: Vec<String> },

    /// The agent cannot safely send or publish a payload under its privacy policy.
    #[error("agent blocked by privacy policy")]
    PrivacyBlocked { decision: crate::vocab::Decision },

    /// A tool's arguments failed to parse and `max_parse_retries` is spent.
    #[error("tool `{tool}` arguments failed to parse: {error}")]
    ParseFailed { tool: String, error: String },

    /// A tool handler returned a terminal error (see
    /// [`ToolError::is_recoverable`]). `name` is the tool name for
    /// context; `source` is the underlying `ToolError`.
    #[error("tool `{name}` failed")]
    Tool {
        name: String,
        #[source]
        source: ToolError,
    },

    /// LLM transport returned a typed error. Use `source()` to reach the
    /// underlying `LlmError` for classification.
    #[error(transparent)]
    Llm(#[from] LlmError),

    /// An embedder hook refused to let the run go on. `hook` is
    /// `before_llm_call`, `before_dispatch` or `after_result`.
    #[error("hook `{hook}` aborted the agent run: {reason}")]
    HookAborted { hook: String, reason: String },

    /// The embedder cancelled the call through its [`crate::agent::CancelHandle`].
    #[error("agent call cancelled by the embedder")]
    Cancelled,
}
