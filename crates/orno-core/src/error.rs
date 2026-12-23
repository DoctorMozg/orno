//! Error hierarchy. One enum per subsystem, `#[source]` for chaining,
//! `#[from]` only where the conversion is unambiguous.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Why a pipeline spec cannot be used.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PipelineError {
    #[error("pipeline validation failed: {0}")]
    Validation(String),

    /// A secret reference reached a use site before `resolve_secrets`.
    #[error("secret `{name}` was not resolved before use")]
    UnresolvedSecret { name: String },
}

/// Failures of the JS pipeline VM. Everything the script itself throws is
/// `Exception`; the other variants are limits and rules enforced by the host.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ScriptError {
    #[error("failed to read `{path}`")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// A pipeline file without a `.js` / `.mjs` extension; YAML pipelines
    /// were removed in 2.0.0, so this is usually an old pipeline.
    #[error(
        "`{path}` is not a JS pipeline: expected a `.js` or `.mjs` file \
         (YAML pipelines were removed in orno 2.0.0, see the CHANGELOG migration note)"
    )]
    NotAScript { path: String },

    /// An `import` outside the allowed set: `orno` and relative paths that
    /// stay inside the pipeline directory.
    #[error("import `{specifier}` in `{importer}` rejected: {reason}")]
    ModuleRejected {
        importer: String,
        specifier: String,
        reason: String,
    },

    /// An uncaught JS exception, with the script's own message and stack.
    #[error("JS exception: {message}")]
    Exception { message: String, stack: String },

    #[error("{phase} exceeded its {limit:?} deadline")]
    Timeout {
        phase: &'static str,
        limit: std::time::Duration,
    },

    #[error("script exceeded the {limit_bytes}-byte memory limit")]
    MemoryLimit { limit_bytes: usize },

    #[error("script was cancelled")]
    Cancelled,

    #[error("pipeline file does not export `{name}`")]
    MissingExport { name: &'static str },

    #[error("export `{name}` is invalid: {reason}")]
    InvalidExport { name: &'static str, reason: String },

    #[error("plan() result is unusable: {reason}")]
    PlanResult { reason: String },

    /// `run()` resolved to something that cannot be reported as JSON.
    #[error("run() result is unusable: {reason}")]
    RunResult { reason: String },

    /// The JS engine failed for a reason that is not a script exception.
    #[error("JS engine error: {0}")]
    Engine(String),

    /// The VM thread exited before it answered.
    #[error("the JS VM thread is gone")]
    VmUnavailable,

    /// Publisher admitted `NodeFinished` without a reply, ending the run with a protected diagnostic.
    #[error("{message}")]
    ProtocolFailure { message: String },
}

/// A host call rejected before it becomes a node.
#[derive(Debug, Deserialize, Error, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum CallAdmissionError {
    /// A requested or public node identity already belongs to another call.
    #[error("the node ID is already in use")]
    DuplicateNodeId { node_id: String },
}

/// Why a sandbox cannot be set up or applied. The first three variants stop
/// a run before it starts; the rest surface when a call is wrapped, except
/// `FeatureDisabled`, which can do either.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SandboxError {
    /// Sandboxing is bubblewrap, which only runs on Linux.
    #[error("a sandbox is configured but sandboxing needs Linux (this platform is `{os}`)")]
    UnsupportedPlatform { os: &'static str },

    /// No usable `bwrap` binary where it was looked for.
    #[error("a sandbox is configured but `bwrap` was not found ({searched}); install bubblewrap")]
    BwrapNotFound { searched: String },

    /// A sandbox path that cannot be resolved to an existing absolute path.
    #[error("sandbox path `{path}` ({field}): {reason}")]
    InvalidPath {
        path: String,
        field: &'static str,
        reason: String,
    },

    /// A `rw` path that resolves outside every root of the agent, so the
    /// shell would write where the file tools may not.
    #[error("sandbox `rw` path `{path}` resolves to `{resolved}`, outside the agent's `roots`")]
    RwOutsideRoots { path: String, resolved: String },

    /// The directory the command would start in is not mounted.
    #[error("working directory `{cwd}` is not inside any sandbox `ro` or `rw` path")]
    WorkdirNotMounted { cwd: String },

    /// The working directory could not be read from the host.
    #[error("cannot resolve working directory `{cwd}`")]
    Workdir {
        cwd: String,
        #[source]
        source: std::io::Error,
    },

    /// A sandboxed call reached an executor that was built without `bwrap`.
    #[error("a sandbox is configured but this executor has no `bwrap`")]
    NotPrepared,

    /// A sandbox is configured in a build compiled without bubblewrap support.
    #[error("a sandbox is configured but this orno-core build lacks the `sandbox` cargo feature")]
    FeatureDisabled,
}

/// Failures of a JS run recording.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TapeError {
    #[error("recording `{path}`")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// The first line is not a header of the version this build reads.
    #[error("recording `{path}` is not a version {expected} script recording: {reason}")]
    Header {
        path: String,
        expected: u32,
        reason: String,
    },

    /// Two entries claim one call id.
    #[error("recording `{path}` holds call `{node_id}` twice")]
    DuplicateCall { path: String, node_id: String },

    /// The recording's host or workflow does not allow playback under this plan.
    #[error("recording `{path}` cannot be played here: {reason}")]
    Identity { path: String, reason: &'static str },

    /// Strict replay cannot place the recorded publications in one order.
    #[error("recording `{path}` cannot be replayed in its recorded order: {fault}")]
    Timeline { path: String, fault: TimelineFault },

    /// A recording body line could not be decoded.
    #[error("recording `{path}` has a malformed entry at line {line}")]
    CorruptBody { path: String, line: u64 },
}

/// Why a recording's positions do not form one publication order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum TimelineFault {
    /// A shutdown-phase run event has no position.
    #[error("a shutdown event has no position")]
    Unpositioned,
    /// A run event before or after the run carries a position.
    #[error("a positioned event is outside the shutdown phase")]
    OutsideDrain,
    /// Two publications claim one position.
    #[error("position {position} is used twice")]
    Duplicate { position: u64 },
    /// No publication holds a position below the highest one.
    #[error("position {position} is missing")]
    Gap { position: u64 },
}

/// Failures of the node execution dispatch path.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum NodeError {
    /// The executor returned an error while running the node.
    #[error("node `{id}` failed")]
    Execution {
        id: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

/// Why `ctx.worktree.create` could not make a worktree.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WorktreeError {
    /// The name is not a single safe path and ref component.
    #[error("invalid worktree name `{name}`: {reason}")]
    InvalidName { name: String, reason: &'static str },

    /// The base would be read by git as an option, not a revision.
    #[error("invalid worktree base `{base}`: it must not start with `-`")]
    InvalidBase { base: String },

    /// A worktree of this run already holds the name.
    #[error("worktree `{name}` already exists in this run at `{path}`")]
    AlreadyExists { name: String, path: String },

    /// A `git` invocation exited non-zero. `stderr` is git's own message.
    #[error("`git {args}` failed ({status}): {stderr}")]
    Git {
        args: String,
        status: String,
        stderr: String,
    },

    /// A call named a workspace this run did not create, or one that is gone.
    #[error("workspace `{name}` {reason}")]
    NotAWorkspace { name: String, reason: String },

    /// `git` could not be started, or the filesystem refused.
    #[error("{context}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
}

/// Why `ctx.merge` refused or could not finish a call. A branch that
/// conflicts or fails verification is a result, not an error.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MergeError {
    /// `into` cannot be a branch name git would accept.
    #[error("invalid merge target `{into}`: {reason}")]
    InvalidInto { into: String, reason: &'static str },

    /// `into` matches none of the spec's `git.merge_into` globs.
    #[error(
        "merge target `{into}` matches no `git.merge_into` glob; `*` does not cross `/`, \
         so `orno/*` does not cover `orno/a/b`"
    )]
    IntoNotAllowed { into: String },

    /// `into` is checked out somewhere else, which a merge must not touch.
    #[error(
        "merge target `{into}` is checked out at `{path}`; orno never moves a checked-out branch"
    )]
    BranchCheckedOut { into: String, path: String },

    /// The queue names no branch.
    #[error("`branches` is empty; there is nothing to merge")]
    NoBranches,

    /// A worktree appears twice in one queue.
    #[error("worktree `{name}` is queued twice")]
    DuplicateBranch { name: String },

    /// The recorded base is missing from the source checkout's history.
    #[error("`{base_sha}` is not a commit the branch of worktree `{name}` was made from")]
    InvalidBase { name: String, base_sha: String },

    /// The source commit or symbolic HEAD changed after validation.
    #[error("source checkout for worktree `{name}` changed during merge preparation")]
    SourceChanged { name: String },

    /// This Git installation did not honor the prepared source commit guard.
    #[error(
        "cannot guard an automatic source commit for worktree `{name}`; commit its pending changes \
         manually or upgrade Git to a version with the prepared reference-transaction hook"
    )]
    SourceCommitGuardUnavailable { name: String },

    /// Git published the source commit, but the guard could not install its index.
    #[error(
        "source commit `{sha}` was published for worktree `{name}`, but its index was not installed ({detail})"
    )]
    SourceCommitIndexInstall {
        name: String,
        sha: String,
        detail: String,
    },

    /// Git has no author identity to commit with.
    #[error(
        "git has no identity to commit with ({detail}); set `user.name` and `user.email` \
         with `git config`"
    )]
    NoIdentity { detail: String },

    #[error(transparent)]
    Git(#[from] WorktreeError),
}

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

    /// A running budget dimension was exceeded. `kind` is from
    /// `crate::events::BudgetKind` so the wire format shares the
    /// classification type between the error surface and the event
    /// surface.
    #[error("agent exceeded budget: {kind:?}")]
    BudgetExceeded { kind: crate::events::BudgetKind },

    /// The provider request could not fit under its configured context budget.
    #[error(transparent)]
    ContextOverflow(crate::middleware::budget::ContextBudgetError),

    /// The model never produced an answer matching `output_schema`: the
    /// correction budget for invalid or missing `Respond` calls ran out.
    /// `errors` holds the violations from the last attempt.
    #[error("agent output did not match output_schema: {}", .errors.join("; "))]
    OutputSchemaViolation { errors: Vec<String> },

    /// The agent cannot safely send or publish a payload under its privacy policy.
    #[error("agent blocked by privacy policy")]
    PrivacyBlocked {
        decision: crate::middleware::privacy::Decision,
    },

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

/// Errors surfaced from [`crate::llm::LlmTransport`] implementations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LlmError {
    /// The transport refused the request before sending it to the provider.
    #[error("LLM request rejected: {0}")]
    Rejected(String),

    /// Provider authentication failed (HTTP 401 or 403). The API key
    /// is either missing, invalid, or unauthorized for the requested
    /// model. Maps from `genai::Error::HttpError` on 4xx auth codes
    /// and from `RequiresApiKey` / `NoAuthData` pre-flight failures.
    #[error("authentication failed for provider `{provider}`")]
    AuthFailed { provider: String },

    /// Provider rate-limited the request (HTTP 429). Callers may want
    /// to retry; v0.1 does not retry automatically.
    #[error("provider `{provider}` rate-limited the request")]
    RateLimited { provider: String },

    /// The requested model is not available on the provider (HTTP 404
    /// on the chat endpoint). Usually a typo in the agent config.
    #[error("model `{model}` is not available on provider `{provider}`")]
    ModelNotFound { provider: String, model: String },

    /// Generic API error — any non-auth, non-rate-limit, non-404 HTTP
    /// failure. Carries status code and body so the operator can
    /// diagnose without re-running with debug tracing.
    #[error("provider `{provider}` returned HTTP {status}: {body}")]
    ApiError {
        provider: String,
        status: u16,
        body: String,
    },

    /// Network-level failure, timeout, or any non-HTTP transport
    /// problem surfaced by the underlying client.
    #[error("transport error calling LLM")]
    Transport(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Misconfiguration caught before any network call — unknown
    /// provider key, missing API-key env var, malformed endpoint URL.
    #[error("LLM configuration error: {0}")]
    ConfigError(String),

    /// The provider returned a response that could not be parsed.
    /// Usually a genai adapter problem rather than an orno bug.
    #[error("failed to parse LLM response: {0}")]
    ParseError(String),
}

/// Errors surfaced from [`crate::mcp::McpClient`] implementations.
/// One variant per discernible cause so downstream consumers can branch
/// without regex-matching the chain. No `rmcp` types appear here —
/// `RmcpClient` maps them at the trait boundary.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum McpError {
    #[error("failed to spawn MCP server `{server}`")]
    SpawnFailed {
        server: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("MCP handshake failed with server `{server}`")]
    HandshakeFailed {
        server: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("MCP server `{server}` tool call `{tool}` failed")]
    CallFailed {
        server: String,
        tool: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A `tools/call` ran past its limit (call timeout cut to the run's remaining wall clock).
    /// `after_secs: 0` means the run deadline had passed and nothing was sent.
    #[error("MCP server `{server}` tool `{tool}` {}", call_timed_out_reason(*.after_secs))]
    CallTimedOut {
        server: String,
        tool: String,
        after_secs: u64,
    },
}

fn call_timed_out_reason(after_secs: u64) -> String {
    if after_secs == 0 {
        "was not called: the run's time budget ran out".to_string()
    } else {
        format!("timed out after {after_secs}s")
    }
}

/// The `HandshakeFailed` source when an MCP server's startup (spawn or
/// connect, then `tools/list`) ran past its limit; `limit` names the setting.
#[derive(Debug, Error)]
#[error("MCP server `{server}` did not start within {limit_secs}s (`{limit}`)")]
pub struct McpStartupTimeout {
    pub server: String,
    pub limit_secs: u64,
    pub limit: &'static str,
}

/// The `HandshakeFailed` source when `OAuth` setup for an http MCP server
/// failed. `detail` never carries the client secret or private key.
#[derive(Debug, Error)]
#[error("OAuth {phase} failed: {detail}")]
pub struct McpAuthFailure {
    /// `discovery` or `token exchange`.
    pub phase: &'static str,
    pub detail: String,
}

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
/// Handlers return these; [`AgentError::Tool`] wraps them with
/// the tool name for caller context.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ToolError {
    /// An effect target or payload cannot leave the process under local privacy.
    #[error("tool blocked by privacy policy")]
    PrivacyBlocked {
        decision: crate::middleware::privacy::Decision,
    },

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
        code: crate::events::ToolDenialCode,
        reason: String,
    },

    /// Raised only by `SubagentHandler` when a subagent's hook stopped its run;
    /// the parent loop re-raises it as [`AgentError::HookAborted`].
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
