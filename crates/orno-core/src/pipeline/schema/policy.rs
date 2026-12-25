//! Agent policy limits, search/shell settings, recovery modes, and declared effects.

use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::vocab::{Root, ToolEffect};

use super::super::secret::SecretString;

/// Agent-loop strictness knobs. Every field is required in Rust
/// construction; defaults belong in docs and examples, not silently
/// in code. Wall-clock is **not** here: the run-level `budget.timeout_secs`
/// and the per-call `timeout_secs` option bound it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AgentPolicy {
    pub max_iterations: u32,
    pub max_total_tokens: u64,
    /// Cap on the tokens the model may generate in one response. Must be
    /// below `window_tokens` when a context budget applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    /// Spend cap in USD across the whole subagent tree, like
    /// `max_total_tokens`. Needs a `price` on this agent and on every
    /// subagent reachable from it. `None` leaves cost unbounded.
    #[serde(default)]
    pub max_cost_usd: Option<f64>,
    pub max_tool_calls: u32,
    pub max_subagent_depth: u32,
    /// Cap on per-call tool output (in bytes) appended to the
    /// conversation history that the next LLM turn sees. A handler may
    /// legally return any size; the loop truncates the head bytes that
    /// fit and appends an ellipsis marker before pushing the
    /// `ToolResult` message. `None` keeps the built-in default (256 KiB)
    /// — large enough for typical Read / `WebFetch` results, small enough
    /// to bound conversation growth on a runaway tool. Set to a small
    /// value in tests to make the truncation observable.
    #[serde(default)]
    pub max_tool_output_bytes: Option<usize>,
    pub allow_mutations: bool,
    pub allow_network: bool,
    /// Gates `ToolEffect::ContextSelf` (the `SetState` builtin).
    /// Defaults to `false` so a pipeline that never references the
    /// tool sees no shape change. When `false`, any `SetState` call
    /// returns a tool-result denial string exactly like
    /// `allow_mutations=false` denies filesystem tools.
    #[serde(default)]
    pub allow_context_writes: bool,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    #[serde(default)]
    pub blocked_domains: Vec<String>,
    /// Malformed tool-argument payloads fed back to the model before the
    /// next one fails the call with `ParseFailed`. Counted per agent loop.
    #[serde(default)]
    pub max_parse_retries: u8,
    /// What a handler-raised denial (a path outside `roots`, a blocked
    /// address) does. Config-level denials the model cannot fix always fail.
    #[serde(default)]
    pub on_tool_denied: DenialRecovery,
    /// What a call to a tool missing from `allowed_tools` does.
    #[serde(default)]
    pub on_unknown_tool: DenialRecovery,
    /// Corrective turns an `output_schema` agent gets for an invalid or
    /// missing `Respond` before the call fails with `OutputSchemaViolation`.
    /// `None` means [`DEFAULT_OUTPUT_CORRECTIONS`]; needs an `output_schema`.
    #[serde(default)]
    pub max_output_corrections: Option<u8>,
    /// What happens when the last iteration is reached without an answer.
    #[serde(default)]
    pub on_iteration_limit: OnIterationLimit,
    /// Filesystem roots the `Read` / `Write` / `Edit` / `Grep` / `Glob`
    /// builtins are jailed to. When the agent's `allowed_tools` list
    /// contains any of those names, this list must be non-empty —
    /// `LoopAgent` rejects with `AgentError::InvalidPolicy` at run start.
    /// An absolute path must sit inside some root; a relative path
    /// resolves against `roots[0]`, which is also the default search
    /// directory for `Grep` / `Glob` and the base for Bash `cwd`.
    /// An entry is a path (`rw`) or `{ path, mode }`; `roots[0]` must be `rw`.
    #[serde(default)]
    pub roots: Vec<Root>,
    /// How `Grep` / `Glob` walk the roots. Set by the pipeline author, never
    /// by model arguments.
    #[serde(default, skip_serializing_if = "SearchPolicy::is_default")]
    pub search: SearchPolicy,
    /// Environment the `Bash` child gets on top of the safe allowlist.
    #[serde(default, skip_serializing_if = "BashEnv::is_empty")]
    pub bash_env: BashEnv,
    /// Soft cap on the approximate byte size of the conversation history
    /// (content lengths of every message; the prompt and system prompt are
    /// not counted). Checked once per turn, after all of the turn's tool
    /// results are in. When the history is over the cap, the loop removes
    /// the oldest whole turns, never separating a tool call from its
    /// results and always keeping the newest turn, so a single turn larger
    /// than the cap stays. `on_history_overflow` decides whether the
    /// removed turns are dropped or summarized.
    ///
    /// `None` disables the cap (not recommended for long-running agents).
    /// The default (4 MiB) is generous enough for normal tool-call loops
    /// and tight enough to prevent multi-gigabyte prompt payloads.
    #[serde(default = "default_max_message_history_bytes")]
    pub max_message_history_bytes: Option<usize>,
    /// What happens to the turns removed by `max_message_history_bytes`.
    /// Defaults to `truncate`.
    #[serde(default)]
    pub on_history_overflow: OnHistoryOverflow,
    /// Acknowledges that `Bash` escapes `allowed_domains` and `roots`:
    /// a shell can open any connection and touch any path orno cannot
    /// see. Pipeline validation rejects an agent that lists `Bash`
    /// next to either confinement unless this is `true`.
    #[serde(default)]
    pub unconfined_shell: bool,
    /// Runs `Bash` inside bubblewrap (Linux only): system directories
    /// read-only, `ro` / `rw` paths mounted as listed, no network unless
    /// `network` is true. With every `rw` path inside `roots` and no network
    /// next to `allowed_domains`, `Bash` no longer needs `unconfined_shell`.
    /// The run refuses to start when `bwrap` is missing.
    #[serde(default)]
    pub sandbox: Option<crate::sandbox::SandboxSpec>,
}

impl AgentPolicy {
    /// Build a bounded policy with effects disabled.
    #[must_use]
    pub fn new(
        max_iterations: u32,
        max_total_tokens: u64,
        max_tool_calls: u32,
        max_subagent_depth: u32,
    ) -> Self {
        Self {
            max_iterations,
            max_total_tokens,
            max_output_tokens: None,
            max_cost_usd: None,
            max_tool_calls,
            max_subagent_depth,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            max_parse_retries: 0,
            on_tool_denied: DenialRecovery::default(),
            on_unknown_tool: DenialRecovery::default(),
            max_output_corrections: None,
            on_iteration_limit: OnIterationLimit::default(),
            roots: Vec::new(),
            search: SearchPolicy::default(),
            bash_env: BashEnv::default(),
            max_message_history_bytes: default_max_message_history_bytes(),
            on_history_overflow: OnHistoryOverflow::default(),
            unconfined_shell: false,
            sandbox: None,
        }
    }
}

fn default_max_message_history_bytes() -> Option<usize> {
    Some(4 * 1024 * 1024)
}

/// How `Grep` and `Glob` walk the roots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SearchPolicy {
    /// Visit hidden files and directories.
    #[serde(default)]
    pub hidden: bool,
    /// Skip what `.gitignore` and `.ignore` files exclude.
    #[serde(default = "default_true")]
    pub respect_ignore: bool,
}

impl Default for SearchPolicy {
    fn default() -> Self {
        Self {
            hidden: false,
            respect_ignore: true,
        }
    }
}

impl SearchPolicy {
    /// Whether this is the default policy, which a plan leaves out.
    #[must_use]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's skip_serializing_if passes the field by reference"
    )]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn default_true() -> bool {
    true
}

/// Environment for the `Bash` child beyond the safe allowlist.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BashEnv {
    /// Variables set to these values. A value may be a secret handle, which is
    /// always redacted; a literal only when its name or value looks like a credential.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, SecretString>,
    /// Variables copied from orno's own environment when present.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pass: Vec<String>,
}

impl BashEnv {
    /// Whether neither variables to set nor to pass are declared.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty() && self.pass.is_empty()
    }
}

/// Corrective turns an `output_schema` agent gets when the policy sets none.
pub const DEFAULT_OUTPUT_CORRECTIONS: u8 = 2;

/// Upper bound on `max_parse_retries` and `max_output_corrections`.
pub const MAX_RECOVERY_RETRIES: u8 = 10;

/// Whether a refused tool call ends the agent call or goes back to the model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DenialRecovery {
    /// End the call with a `tool_denied` failure.
    #[default]
    Fail,
    /// Return the denial as the tool result and keep looping. The call is
    /// still charged, so `max_tool_calls` bounds repeated denials.
    Feedback,
}

/// What the loop does when it reaches `max_iterations`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnIterationLimit {
    /// Fail with `IterationLimitExceeded` if the last turn still calls tools.
    #[default]
    Fail,
    /// Warn the model in the tool result before its last turn to answer
    /// with what it has. A tool call on the last turn still fails.
    WrapUp,
}

/// What the loop does with the turns it removes to keep the history
/// under `max_message_history_bytes`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnHistoryOverflow {
    /// Drop the oldest turns until the history fits the cap.
    #[default]
    Truncate,
    /// Drop the oldest turns until the history fits half the cap, ask the
    /// agent's model to summarize them, and put the summary (at most an
    /// eighth of the cap) at the start of the history. The summary call is
    /// charged to the token budget and recorded like any other LLM call.
    Summarize,
}

impl OnHistoryOverflow {
    /// The spelling carried on the `history_compacted` event.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Truncate => "truncate",
            Self::Summarize => "summarize",
        }
    }
}

/// The side effects a pipeline author grants a tool orno cannot inspect.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeclaredEffect {
    /// No side effects; needs neither gate.
    ReadOnly,
    /// Network access; needs `allow_network`.
    Network,
    /// Local mutations; needs `allow_mutations`.
    Mutations,
    /// Both; needs both gates.
    #[default]
    MutationsAndNetwork,
}

impl From<DeclaredEffect> for ToolEffect {
    fn from(effect: DeclaredEffect) -> Self {
        match effect {
            DeclaredEffect::ReadOnly => Self::ReadOnly,
            DeclaredEffect::Network => Self::Network,
            DeclaredEffect::Mutations => Self::Mutations,
            DeclaredEffect::MutationsAndNetwork => Self::MutationsAndNetwork,
        }
    }
}
