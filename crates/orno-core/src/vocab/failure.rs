//! Shared budget, tool-denial, and context-budget error value types.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Which budget dimension the agent exhausted. Carried on
/// `NodeFailure::BudgetExceeded` so downstream alerting can distinguish
/// a token-count breach from a tool-call-count breach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BudgetKind {
    /// `max_total_tokens` was exceeded across the iteration history.
    Tokens,
    /// `max_tool_calls` was exceeded within the run.
    ToolCalls,
    /// `max_cost_usd` was exceeded across the subagent tree.
    Cost,
    /// A JS run started more agent calls than `budget.max_agent_calls`.
    AgentCalls,
    /// A JS run started more command calls than `budget.max_cmd_calls`.
    CmdCalls,
    /// A JS run outlived `budget.timeout_secs`.
    WallClock,
    /// A JS run asked for more worktrees than `git.max_worktrees`.
    Worktrees,
}

impl std::fmt::Display for BudgetKind {
    /// The `snake_case` name used on the wire.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Tokens => "tokens",
            Self::ToolCalls => "tool_calls",
            Self::Cost => "cost",
            Self::AgentCalls => "agent_calls",
            Self::CmdCalls => "cmd_calls",
            Self::WallClock => "wall_clock",
            Self::Worktrees => "worktrees",
        })
    }
}

/// Why a tool call was refused, serialized as the `reason_code` string on
/// `Event::ToolDenied` and `NodeFailure::ToolDenied`. Unlike the human
/// `reason`, these names are a stable API. For `EffectDisallowed` the
/// `reason` names the flag exactly: `allow_mutations=false`,
/// `allow_network=false` or `allow_context_writes=false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolDenialCode {
    /// The model called a tool that is not in `allowed_tools`.
    NotListed,
    /// `allow_mutations`, `allow_network` or `allow_context_writes` is off.
    EffectDisallowed,
    /// The host matches `blocked_domains`.
    DomainBlocked,
    /// The host is missing from a non-empty `allowed_domains`.
    DomainNotAllowed,
    /// The URL scheme is not http or https.
    SchemeNotPermitted,
    /// A literal or resolved IP is not a routable public address.
    BlockedAddress,
    /// DNS resolution failed for a host that is not allowlisted.
    DnsFailed,
    /// A path escapes the agent's `roots`, `..` included.
    OutsideRoots,
    /// A write lands in a path whose most specific root is `ro`, an `ro` root cannot be located,
    /// or `Bash` has no `sandbox` while the agent has an `ro` root.
    ReadOnlyRoot,
    /// A path is malformed or names something other than a regular file, or a root contains `..`.
    InvalidPath,
    /// The handler refused to follow a symlink.
    Symlink,
    /// The tool needs `roots` and the agent has none.
    NoRoots,
    /// The `Bash` sandbox could not start.
    SandboxUnavailable,
    /// A subagent's roots or `sandbox` `rw` paths escape those of its parent or any rooted ancestor,
    /// or it lists `Bash` without sandboxed roots while one of them has an `ro` root.
    SubagentRootEscape,
}

impl ToolDenialCode {
    /// Whether the model can avoid this denial by changing its request.
    /// Configuration faults and unlisted tools have their own handling.
    pub(crate) fn model_can_fix(self) -> bool {
        !matches!(
            self,
            Self::NotListed | Self::NoRoots | Self::SandboxUnavailable | Self::SubagentRootEscape
        )
    }

    /// Every variant, so docs and tests can enumerate the wire names.
    pub const ALL: [Self; 14] = [
        Self::NotListed,
        Self::EffectDisallowed,
        Self::DomainBlocked,
        Self::DomainNotAllowed,
        Self::SchemeNotPermitted,
        Self::BlockedAddress,
        Self::DnsFailed,
        Self::OutsideRoots,
        Self::ReadOnlyRoot,
        Self::InvalidPath,
        Self::Symlink,
        Self::NoRoots,
        Self::SandboxUnavailable,
        Self::SubagentRootEscape,
    ];
}

/// The human `reason` for a call to a tool missing from `allowed_tools`.
pub(crate) const NOT_LISTED_REASON: &str = "tool is not listed in allowed_tools";

/// A request that cannot be sent within the configured context budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ContextBudgetError {
    #[error(
        "completion reserve {completion_reserve} must be positive and below context window {window_tokens}"
    )]
    InvalidCompletionReserve {
        window_tokens: u32,
        completion_reserve: u32,
    },
    #[error("the request has no completion capacity")]
    NoCompletionCapacity,
    #[error("the required Respond schema is missing from the request")]
    MissingRespondSchema,
    #[error(
        "protected input is estimated at {estimated_input_tokens} tokens, above the {available_input_tokens}-token input budget"
    )]
    ProtectedInputOverflow {
        estimated_input_tokens: u32,
        available_input_tokens: u32,
    },
}
