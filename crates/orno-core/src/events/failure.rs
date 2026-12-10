//! Typed failure payloads attached to `Event::NodeFinished` and
//! `Event::LlmRequestFailed`, plus the `BudgetKind` discriminator used by
//! related events.
//!
//! Split out of `mod.rs` so the `Event` enum and its failure detail
//! types can evolve independently. The `from_llm_error` classifier
//! lives next to `LlmFailure` so the variant set and its mapping from
//! `LlmError` stay wired together.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::Redactor;
use super::redactor::Keep;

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
}

/// The human `reason` for a call to a tool missing from `allowed_tools`.
pub(crate) const NOT_LISTED_REASON: &str = "tool is not listed in allowed_tools";

impl ToolDenialCode {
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

/// Why a node finished with `ok: false`. Carried on
/// `Event::NodeFinished` so downstream consumers see the cause without
/// reconstructing it from stderr or `tracing` JSON. Agent strictness
/// terminations (`IterationLimitExceeded`, `BudgetExceeded`, `ToolDenied`)
/// get typed variants; every other agent error is an `ExecutorError`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeFailure {
    /// No `NodeExecutor` was registered for the node's kind. A
    /// configuration mismatch in the embedder's registry — never a
    /// child-process or transport problem.
    /// The field is `node_kind` (not `kind`) because `kind` is the
    /// serde tag discriminator on this enum.
    NoExecutorRegistered { node_kind: String },
    /// The executor returned `Err`. Covers process-spawn failures,
    /// transport errors, and any other pre-output failure path the
    /// executor surfaces. The error chain is rendered with `{:#}`.
    ExecutorError { error: String },
    /// The executor returned `Ok`, but its payload signaled failure
    /// (today, only shell with non-zero `exit_code`). `stderr_tail`
    /// preserves the trailing window of captured stderr bounded by
    /// `RunnerConfig.max_output_bytes`; a command call resolves in the
    /// script with the unbounded `stderr`.
    ///
    /// On Unix, a process killed by a signal reports
    /// `signal = Some(n)` (the signal number, e.g. `9` for SIGKILL,
    /// `15` for SIGTERM) and `exit_code = None`. A normal non-zero
    /// exit reports `exit_code = Some(n)` and `signal = None`. On
    /// non-Unix targets `signal` is always `None`. The field was
    /// added in `schema_version: 2`; older readers that don't know
    /// about it can still match on `exit_code`.
    NodePayloadFailure {
        exit_code: Option<i64>,
        signal: Option<i32>,
        stderr_tail: Option<String>,
    },
    /// The agent exhausted `max_iterations` without reaching a `stop`
    /// finish reason. The final LLM call returned a tool-call turn and
    /// the loop could not continue. Emitted for
    /// `AgentError::IterationLimitExceeded`.
    IterationLimitExceeded { max_iterations: u32 },
    /// A running budget (`max_total_tokens` or `max_tool_calls`) was
    /// exceeded. `budget_kind` discriminates which dimension breached.
    /// The field is `budget_kind` (not `kind`) because `kind` is the
    /// serde tag discriminator on this enum, mirroring the
    /// `NoExecutorRegistered { node_kind }` convention above. Emitted for
    /// `AgentError::BudgetExceeded`.
    BudgetExceeded { budget_kind: BudgetKind },
    /// A tool refusal ended the agent loop: a tool missing from
    /// `allowed_tools`, or a handler's terminal `ToolError::Denied` (path
    /// jail, Bash `cwd` without roots, sandbox start, `WebFetch` URL check).
    /// Effect and domain denials stay non-terminal and only appear as
    /// `Event::ToolDenied`. `tool_name` is the declared name; `reason` is
    /// redacted and head-truncated to the node output cap.
    ToolDenied {
        tool_name: String,
        reason: String,
        reason_code: ToolDenialCode,
    },
    /// The agent's `output_schema` correction budget ran out without a
    /// valid `Respond` call. `errors` are the last attempt's violations,
    /// redacted and bounded. Emitted for `AgentError::OutputSchemaViolation`.
    OutputSchemaViolation { errors: Vec<String> },
    /// Local privacy rules refused the requested operation.
    PrivacyBlocked,
    /// The protected provider request could not fit its context window.
    ContextOverflow { reason: String },
    /// The node did not return before its timeout elapsed.
    /// `limit_secs` echoes the declared budget; the preceding
    /// `Event::NodeTimedOut` envelope carries the measured `elapsed_ms`.
    /// A shell node also reports the tail of the stderr it wrote before
    /// it was killed, bounded and redacted like `NodePayloadFailure`.
    TimedOut {
        limit_secs: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stderr_tail: Option<String>,
    },
    /// The call was still in flight when its run ended (budget breach,
    /// uncaught throw, interrupt), so it was aborted. `reason` says why the
    /// run ended.
    Cancelled { reason: String },
}

/// Why a JS run finished with `ok: false`. Carried on `Event::RunFinished`
/// so a reader of the last line sees the cause without the node events.
/// Free-text fields are redacted and bounded.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunFailure {
    /// `run()` threw, or returned a rejected promise. `stack_tail` is the
    /// last lines of the JS stack.
    Exception { message: String, stack_tail: String },
    /// A run-level `budget` limit was crossed; in-flight calls were aborted.
    /// `budget_kind` follows the `NodeFailure::BudgetExceeded` convention.
    BudgetExceeded { budget_kind: BudgetKind },
    /// `run()` resolved to a value that is not JSON-serializable.
    InvalidOutput { reason: String },
    /// The script hit the VM's heap limit.
    MemoryLimit { limit_bytes: u64 },
    /// The VM or the host failed for a reason that is not the script's fault.
    Internal { message: String },
    /// A replayed run asked for a call its recording does not hold, or
    /// holds with a different request.
    ReplayMiss { node_id: String, reason: String },
    /// An MCP server failed to start or handshake, so `run()` never ran.
    McpServerFailed { server: String, reason: String },
}

impl NodeFailure {
    /// One line a script author can read: what failed and with which value.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::NoExecutorRegistered { node_kind } => {
                format!("no executor is registered for `{node_kind}`")
            },
            Self::ExecutorError { error } => error.clone(),
            Self::NodePayloadFailure {
                exit_code,
                signal,
                stderr_tail,
            } => {
                let how = match (exit_code, signal) {
                    (Some(code), _) => format!("exited with code {code}"),
                    (None, Some(signal)) => format!("was killed by signal {signal}"),
                    (None, None) => "failed".to_string(),
                };
                match stderr_tail.as_deref().filter(|t| !t.is_empty()) {
                    Some(tail) => format!("{how}: {tail}"),
                    None => how,
                }
            },
            Self::IterationLimitExceeded { max_iterations } => {
                format!("the agent used all {max_iterations} iterations without finishing")
            },
            Self::BudgetExceeded { budget_kind } => {
                format!("the {budget_kind} budget was exceeded")
            },
            Self::ToolDenied {
                tool_name, reason, ..
            } => {
                format!("tool `{tool_name}` was denied: {reason}")
            },
            Self::OutputSchemaViolation { errors } => {
                format!(
                    "the answer did not match output_schema: {}",
                    errors.join("; ")
                )
            },
            Self::PrivacyBlocked => "agent blocked by privacy policy".to_string(),
            Self::ContextOverflow { reason } => reason.clone(),
            Self::TimedOut { limit_secs, .. } => format!("timed out after {limit_secs}s"),
            Self::Cancelled { reason } => format!("cancelled: {reason}"),
        }
    }
}

impl std::fmt::Display for RunFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exception { message, .. } => write!(f, "run() threw: {message}"),
            Self::BudgetExceeded { budget_kind } => {
                write!(f, "the run budget was exceeded ({budget_kind})")
            },
            Self::InvalidOutput { reason } => {
                write!(f, "run() returned an unusable value: {reason}")
            },
            Self::MemoryLimit { limit_bytes } => {
                write!(f, "the script exceeded the {limit_bytes}-byte memory limit")
            },
            Self::Internal { message } => f.write_str(message),
            Self::ReplayMiss { node_id, reason } => {
                write!(f, "replay cannot answer call `{node_id}`: {reason}")
            },
            Self::McpServerFailed { server, reason } => {
                write!(f, "MCP server `{server}` failed to start: {reason}")
            },
        }
    }
}

/// Why an LLM transport call failed. Carried on
/// `Event::LlmRequestFailed` so downstream alerting can branch on
/// failure class (auth, rate-limit, model-not-found, …) without
/// regex-matching the human-readable error chain on
/// `NodeFailure::ExecutorError`. Mirrors the typed variants of
/// `crate::error::LlmError`; new error kinds get matching variants
/// here, with `Other` as the catch-all so non-matching inputs degrade
/// to a string rather than disappearing.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum LlmFailure {
    /// HTTP 401/403. A missing key is a pre-flight `ConfigError`, not this.
    /// Provider name is not duplicated here — the parent event
    /// already carries it.
    AuthFailed,
    /// HTTP 429 that is not a spend limit (that is an `ApiError`). Reported only
    /// after the call's `retry` attempts are spent.
    RateLimited,
    /// HTTP 404 whose body mentions the model. Any other 404 is an `ApiError`.
    ModelNotFound,
    /// Any other HTTP failure. `body_excerpt` is bounded by the
    /// engine's `max_output_bytes` (the same cap that bounds shell
    /// stderr tails) so a verbose provider error does not flood the
    /// event log.
    ApiError { status: u16, body_excerpt: String },
    /// Network/timeout/transport problem from the underlying client.
    Transport { error: String },
    /// Pre-flight misconfiguration caught before any network call.
    ConfigError { message: String },
    /// Provider returned a payload the adapter could not parse.
    ParseError { message: String },
    /// Catch-all for legacy `LlmError` variants (`Rejected`,
    /// `NotImplemented`) and any future `#[non_exhaustive]` additions
    /// that have not yet earned a typed wire variant. Carries the
    /// rendered error chain so the cause is not lost.
    Other { message: String },
}

impl LlmFailure {
    /// Classify an `LlmError` into the wire-format `LlmFailure` for
    /// `Event::LlmRequestFailed`. Lives here next to the type so the
    /// classifier evolves with the variant set rather than drifting in
    /// a sibling module. `body_excerpt_max_bytes` bounds the body
    /// captured into `ApiError` and the `Transport` error text — pass
    /// the run's `RunnerConfig.max_output_bytes` so the truncation
    /// policy matches shell stderr tails. Every free-text field passes
    /// through `redactor` first: provider bodies and transport errors
    /// can echo request headers.
    #[must_use]
    pub fn from_llm_error(
        err: &crate::error::LlmError,
        redactor: &Redactor,
        body_excerpt_max_bytes: usize,
    ) -> Self {
        use crate::error::LlmError;
        let clean = |s: &str| redactor.redact(s).into_owned();
        match err {
            LlmError::AuthFailed { .. } => Self::AuthFailed,
            LlmError::RateLimited { .. } => Self::RateLimited,
            LlmError::ModelNotFound { .. } => Self::ModelNotFound,
            LlmError::ApiError { status, body, .. } => Self::ApiError {
                status: *status,
                body_excerpt: redactor.redact_bounded(body, body_excerpt_max_bytes, Keep::Head),
            },
            LlmError::Transport(source) => Self::Transport {
                error: redactor.redact_bounded(
                    &format!("{source:#}"),
                    body_excerpt_max_bytes,
                    Keep::Head,
                ),
            },
            LlmError::ConfigError(message) => Self::ConfigError {
                message: clean(message),
            },
            LlmError::ParseError(message) => Self::ParseError {
                message: clean(message),
            },
            // `Rejected`, `NotImplemented`, and any future non-exhaustive
            // additions land here. Render the full chain so the cause is
            // preserved even without a typed variant yet.
            other => Self::Other {
                message: clean(&format!("{other:#}")),
            },
        }
    }
}

#[cfg(test)]
mod tests {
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

    const EVENTS_MD: &str = include_str!("../../../../docs/reference/events.md");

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
}
