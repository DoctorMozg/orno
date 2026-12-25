//! Tool handler errors and recoverable error classification.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Why a tool run failed in a way the model can act on. Matched on by
/// the tape and by tests; the human-readable detail lives in the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RecoverableKind {
    /// A path the model named does not exist.
    NotFound,
    /// A path exists but cannot be used as asked (not UTF-8, or a directory).
    InvalidData,
    /// The tool hit its own time limit.
    Timeout,
    /// An edit's `old_string` matched zero or several places in the file.
    NoMatch,
    /// An external tool ran and reported a failure (MCP `isError: true`).
    ToolReported,
}

impl std::fmt::Display for RecoverableKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotFound => "not_found",
            Self::InvalidData => "invalid_data",
            Self::Timeout => "timeout",
            Self::NoMatch => "no_match",
            Self::ToolReported => "tool_reported",
        })
    }
}

/// Errors surfaced from [`crate::tool::ToolHandler::invoke`].
/// Handlers return these; [`AgentError::Tool`](super::AgentError::Tool) wraps them with
/// the tool name for caller context.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ToolError {
    /// An effect target or payload cannot leave the process under local privacy.
    #[error("tool blocked by privacy policy")]
    PrivacyBlocked { decision: crate::vocab::Decision },

    /// The tool ran and failed in a way the model can react to (missing
    /// file, timeout, tool-reported error). The agent loop feeds
    /// `message` back as a tool result instead of terminating.
    #[error("tool `{name}` failed ({kind}): {message}")]
    Recoverable {
        name: String,
        kind: RecoverableKind,
        message: String,
    },

    /// The underlying I/O or API call failed. `source` carries the
    /// original error chain.
    #[error("tool `{name}` invocation failed")]
    Invocation {
        name: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// The arguments JSON could not be deserialized into the expected
    /// shape. Returned before any side effects.
    #[error("tool `{name}` arguments invalid: {message}")]
    InvalidArgs { name: String, message: String },

    /// A `SetState` call would push the serialized size of
    /// the call's `state` past `RunnerConfig.max_output_bytes`. The
    /// write is rejected and the previous state is left intact. The cap
    /// is shared with stderr tails and API body excerpts so one knob
    /// governs every wire-emitted value.
    #[error("tool `{name}` write rejected: state size {bytes} exceeds cap {cap}")]
    StateTooLarge {
        name: String,
        bytes: usize,
        cap: usize,
    },

    /// The caller declared a feature this handler does not implement yet.
    #[error("tool `{name}` not implemented yet: {feature}")]
    NotImplemented { name: String, feature: String },

    /// Tool access was denied by a runtime safety check inside the
    /// handler — distinct from `LoopAgent`'s effect-based policy gate
    /// (which produces a `ToolResult` denial string and never
    /// terminates the loop). Returned, e.g., by the file-handler
    /// root-jail when the requested path escapes the configured roots.
    #[error("tool access denied: {reason}")]
    Denied {
        code: crate::vocab::ToolDenialCode,
        reason: String,
    },

    /// Raised only by `SubagentHandler` when a subagent's hook stopped its run;
    /// the parent loop re-raises it as [`AgentError::HookAborted`](super::AgentError::HookAborted).
    #[error("hook `{hook}` aborted the agent run: {reason}")]
    #[non_exhaustive]
    HookAborted { hook: String, reason: String },
}

impl ToolError {
    /// True when the agent loop should show the failure to the model and
    /// continue. Jail and policy violations, oversize state and internal
    /// invocation failures stay terminal.
    #[must_use]
    pub fn is_recoverable(&self) -> bool {
        matches!(self, Self::Recoverable { .. } | Self::NotImplemented { .. })
    }

    /// Wrap an I/O failure, classifying the kinds the model can fix by
    /// changing its request. `context` names the path or command.
    #[must_use]
    pub fn from_io(name: &str, context: &str, err: std::io::Error) -> Self {
        let kind = match err.kind() {
            std::io::ErrorKind::NotFound => Some(RecoverableKind::NotFound),
            std::io::ErrorKind::InvalidData => Some(RecoverableKind::InvalidData),
            std::io::ErrorKind::TimedOut => Some(RecoverableKind::Timeout),
            _ => None,
        };
        match kind {
            Some(kind) => Self::Recoverable {
                name: name.to_string(),
                kind,
                message: format!("{context}: {err}"),
            },
            None => Self::Invocation {
                name: name.to_string(),
                source: Box::new(err),
            },
        }
    }
}
