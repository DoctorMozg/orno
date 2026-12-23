//! Tool-handler seam. Every agent-callable tool routes through
//! a `ToolHandler` impl. Policy gates (`allow_mutations`, `allow_network`,
//! domain lists) run in `LoopAgent` before the handler sees the call —
//! handlers assume they are already cleared to act.

pub(crate) mod bash;
pub(crate) mod callback;
pub(crate) mod command;
pub(crate) mod edit;
mod fs_util;
pub(crate) mod glob;
pub(crate) mod grep;
pub(crate) mod mcp_handler;
pub(crate) mod net_guard;
mod path_guard;
pub(crate) mod read;
mod search_util;
pub(crate) mod set_state;
pub(crate) mod subagent;
pub(crate) mod web_fetch;
pub(crate) mod write;

use std::fmt;
use std::sync::Arc;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use crate::agent::{BudgetScope, CancelSignal};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::execution::render_error_chain;
use crate::llm::ImagePart;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};
use crate::pipeline::{AgentPolicy, BashEnv, Root, SearchPolicy};
use crate::sandbox::{SandboxBackend, SandboxSpec};

pub use bash::BashHandler;
pub(crate) use callback::CallbackFailure;
pub use callback::{
    CallbackCall, CallbackHub, CallbackReply, CallbackToolHandler, DispatchCutoff,
    callback_tool_handlers,
};
#[cfg(feature = "script")]
pub(crate) use callback::{CutOffCause, CutoffPublication};
#[cfg(feature = "script")]
pub(crate) use command::validate_command_tools;
pub use command::{CommandToolHandler, command_tool_handlers};
pub use edit::EditHandler;
pub use glob::GlobHandler;
pub use grep::GrepHandler;
pub use mcp_handler::{McpToolHandler, McpToolHandlerConfig};
pub(crate) use mcp_handler::{check_json_cap, check_rendered_json};
pub use net_guard::{DomainRules, DomainVerdict};
pub use read::ReadHandler;
pub use set_state::SetStateHandler;
pub use subagent::SubagentHandler;
pub use web_fetch::WebFetchHandler;
pub use write::WriteHandler;

/// Legacy effect class for a tool handler, translated to independent [`ToolEffects`]
/// for plan validation and dispatch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolEffect {
    /// Read-only. No side effects on the file system or network.
    ReadOnly,
    /// Modifies local state (files, processes). Requires `allow_mutations`.
    Mutations,
    /// Issues network requests. Requires `allow_network` + domain checks.
    Network,
    /// Both mutations and network. Requires both policies.
    MutationsAndNetwork,
    /// Writes the agent call's `state` via the `SetState` builtin.
    /// Requires `allow_context_writes`. Does not imply `Mutations` —
    /// external side effects (fs/process) still require that flag.
    /// Confined to the current call.
    ContextSelf,
}

impl ToolEffect {
    /// True when the effect needs `AgentPolicy.allow_mutations`.
    #[must_use]
    pub fn requires_mutations(self) -> bool {
        matches!(self, Self::Mutations | Self::MutationsAndNetwork)
    }

    /// True when the effect needs `AgentPolicy.allow_network`.
    #[must_use]
    pub fn requires_network(self) -> bool {
        matches!(self, Self::Network | Self::MutationsAndNetwork)
    }

    /// True when the effect needs `AgentPolicy.allow_context_writes`.
    #[must_use]
    pub fn requires_context_writes(self) -> bool {
        self == Self::ContextSelf
    }
}

/// Independent policy grants a tool requires.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ToolEffects {
    /// Requires `allow_mutations`.
    pub mutations: bool,
    /// Requires `allow_network`.
    pub network: bool,
    /// Requires `allow_context_writes`.
    pub context_self: bool,
}

impl ToolEffects {
    pub(crate) fn from_policy(policy: &AgentPolicy) -> Self {
        Self {
            mutations: policy.allow_mutations,
            network: policy.allow_network,
            context_self: policy.allow_context_writes,
        }
    }
}

impl From<ToolEffect> for ToolEffects {
    fn from(effect: ToolEffect) -> Self {
        Self {
            mutations: effect.requires_mutations(),
            network: effect.requires_network(),
            context_self: effect.requires_context_writes(),
        }
    }
}

/// A handler's name and the static capabilities used to validate its use in a plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolDescriptor {
    /// Declared name before provider wire aliasing.
    pub name: String,
    /// Grants required to dispatch the handler.
    pub effects: ToolEffects,
    /// Whether the caller must declare a filesystem root.
    pub requires_jail: bool,
}

pub(crate) fn builtin_descriptor(name: &str) -> Option<&'static ToolDescriptor> {
    static DESCRIPTORS: OnceLock<Vec<ToolDescriptor>> = OnceLock::new();
    DESCRIPTORS
        .get_or_init(|| {
            BUILTIN_TOOLS
                .iter()
                .map(|&(name, effect)| ToolDescriptor {
                    name: name.to_owned(),
                    effects: effect.into(),
                    requires_jail: JAILED_BUILTINS.contains(&name),
                })
                .collect()
        })
        .iter()
        .find(|descriptor| descriptor.name == name)
}

/// Every builtin tool name with its legacy effect class.
pub const BUILTIN_TOOLS: &[(&str, ToolEffect)] = &[
    ("Bash", ToolEffect::MutationsAndNetwork),
    ("Read", ToolEffect::ReadOnly),
    ("Write", ToolEffect::Mutations),
    ("Edit", ToolEffect::Mutations),
    ("Grep", ToolEffect::ReadOnly),
    ("Glob", ToolEffect::ReadOnly),
    ("WebFetch", ToolEffect::Network),
    ("SetState", ToolEffect::ContextSelf),
];

/// Builtins that resolve paths against `roots` and so refuse to run without one.
pub const JAILED_BUILTINS: &[&str] = &["Read", "Write", "Edit", "Grep", "Glob"];

/// Declared effect of the builtin named `name`, or `None` when it is not a builtin.
#[must_use]
pub fn builtin_effect(name: &str) -> Option<ToolEffect> {
    BUILTIN_TOOLS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, effect)| *effect)
}

/// One handler per [`BUILTIN_TOOLS`] entry. The backend is what a sandboxed
/// `Bash` call runs through; without it, or without the `sandbox` feature,
/// such a call is denied. `SetState` shares the run-level redactor so secret
/// leaves are scrubbed before state reaches the wire.
#[must_use]
pub fn builtin_handlers(
    redactor: &Arc<Redactor>,
    body_excerpt_max_bytes: usize,
    backend: Option<Arc<dyn SandboxBackend>>,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(BashHandler::with_sandbox(backend)),
        Arc::new(ReadHandler),
        Arc::new(WriteHandler),
        Arc::new(EditHandler),
        Arc::new(GrepHandler),
        Arc::new(GlobHandler),
        Arc::new(WebFetchHandler::default()),
        Arc::new(SetStateHandler::new(
            Arc::clone(redactor),
            body_excerpt_max_bytes,
        )),
    ]
}

/// Per-call context threaded from `LoopAgent` into `ToolHandler::invoke`.
/// Bundled into a struct so the handler surface stays below the project's
/// four-parameter threshold and so additions (tracing spans, cancellation
/// tokens, …) land without churning every handler signature.
///
/// `SubagentHandler` uses `depth` to bound recursion and `run_id` /
/// `node_id` to emit `SubagentStarted` / `SubagentCompleted` events on
/// the shared sink. `SetStateHandler` uses `state_handle` to persist
/// its writes without relying on global state. Builtin handlers that
/// care about none of these typically ignore every field but `call_id`.
#[derive(Clone)]
#[non_exhaustive]
pub struct ToolInvocation<'a> {
    /// Run identifier the parent agent is executing under (`run_<ULID>`).
    pub run_id: &'a str,
    /// Call id the parent agent is bound to.
    pub node_id: &'a str,
    /// `call_id` from the LLM's tool-call turn. Used to pair the tool's
    /// `ToolResult` message in the next assistant turn.
    pub call_id: &'a str,
    /// Subagent recursion depth of the caller. An agent started by
    /// `ctx.agent` executes at depth `0`. A subagent call entered from a depth
    /// `N` agent dispatches the child at depth `N + 1`. Delegation is gated
    /// by the caller's `AgentPolicy.max_subagent_depth` (remaining levels).
    pub depth: u32,
    /// Writable handle to the current node's `state` buffer. `Some` for
    /// every `LoopAgent` dispatch; `SetState` is gated by
    /// `allow_context_writes` before it runs, so other handlers never
    /// reach for it. `None` outside a `LoopAgent` (unit tests).
    pub state_handle: Option<StateHandle<'a>>,
    /// Budget scope of the calling loop. `SubagentHandler` hands it to
    /// the child loop so child and grandchild spend count against every
    /// ancestor's token and tool-call limits. `None` outside a
    /// `LoopAgent` (unit tests).
    pub budget: Option<Arc<BudgetScope>>,
    /// Filesystem roots the file builtins (`Read` / `Write` / `Edit` /
    /// `Grep` / `Glob`) are jailed to. Borrowed from the agent's `AgentPolicy.roots`.
    /// Empty when the calling agent did not declare any root or when
    /// the handler is dispatched outside a `LoopAgent` (unit tests).
    /// An absolute path must sit inside some root; a relative one
    /// resolves against `roots[0]`. Non-file handlers ignore this field.
    pub roots: &'a [Root],
    /// Roots of every ancestor of the calling agent that declared any, from
    /// `AgentRequest::ancestor_roots`. `SubagentHandler` holds a child to each set
    /// as well as to `roots`. Empty outside a subagent (and in unit tests).
    pub ancestor_roots: &'a [Arc<[Root]>],
    /// The calling agent's `search` policy for `Grep` / `Glob`. The default
    /// outside a `LoopAgent` (unit tests).
    pub search: SearchPolicy,
    /// The calling agent's `bash_env`, for the `Bash` child. Empty outside a
    /// `LoopAgent` (unit tests).
    pub bash_env: &'a BashEnv,
    /// The calling agent's `allowed_domains` / `blocked_domains`.
    /// `WebFetch` re-applies them to every redirect hop, since the
    /// policy gate only sees the first URL. Empty outside a `LoopAgent`.
    pub domains: DomainRules<'a>,
    /// The calling agent's `sandbox`, which `Bash` runs inside. `None`
    /// outside a `LoopAgent` (unit tests) and for agents without one.
    pub sandbox: Option<&'a SandboxSpec>,
    /// Effective middleware of the calling agent.
    pub middleware: Option<&'a ResolvedMiddleware>,
    /// Configured credential redaction, applied alongside local privacy.
    pub redactor: Option<&'a Redactor>,
    /// Wall-clock end of the calling agent call, possibly shortened by tool dispatch.
    /// `None` outside a `LoopAgent` and for calls without a deadline.
    pub deadline: Option<Instant>,
    /// Embedder cancellation shared with any delegated agent.
    pub cancel: Option<CancelSignal>,
    /// Worktree the calling agent call is bound to, from `AgentRequest::workspace`;
    /// `cmd.*` tools start there. `None` for unbound calls and outside a `LoopAgent`.
    pub workspace: Option<&'a std::path::Path>,
    /// Byte cap the loop head-truncates this call's output to. `Read` sizes
    /// its chunk to fit, so its continuation marker survives. `None` outside a `LoopAgent`.
    pub output_cap: Option<usize>,
}

impl fmt::Debug for ToolInvocation<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolInvocation")
            .field("depth", &self.depth)
            .finish_non_exhaustive()
    }
}

impl<'a> ToolInvocation<'a> {
    /// Create a standalone invocation with the supplied identity and default policy context.
    #[must_use]
    pub fn new(run_id: &'a str, node_id: &'a str, call_id: &'a str, bash_env: &'a BashEnv) -> Self {
        Self {
            run_id,
            node_id,
            call_id,
            depth: 0,
            state_handle: None,
            budget: None,
            roots: &[],
            ancestor_roots: &[],
            search: SearchPolicy::default(),
            bash_env,
            domains: DomainRules::default(),
            sandbox: None,
            middleware: None,
            redactor: None,
            deadline: None,
            cancel: None,
            workspace: None,
            output_cap: None,
        }
    }

    /// Cap the tool timeout by the time left on the calling agent's deadline.
    /// An expired deadline returns a recoverable timeout before launch.
    pub fn effective_timeout(
        &self,
        name: &str,
        timeout: Option<Duration>,
    ) -> Result<Option<Duration>, ToolError> {
        let left = self
            .deadline
            .map(|end| end.saturating_duration_since(Instant::now()));
        match (timeout, left) {
            (_, Some(Duration::ZERO)) => Err(deadline_expired(name)),
            (Some(own), Some(left)) => Ok(Some(own.min(left))),
            (own, left) => Ok(own.or(left)),
        }
    }

    /// Shorten the invocation deadline to include work the tool requires before launch.
    pub(crate) fn cap_deadline(&mut self, timeout: Duration) -> Option<Instant> {
        if let Some(end) = Instant::now().checked_add(timeout) {
            self.deadline = Some(self.deadline.map_or(end, |current| current.min(end)));
        }
        self.deadline
    }

    fn pii_policy(&self) -> Option<&ResolvedMiddleware> {
        self.middleware.filter(|policy| policy.pii.is_some())
    }

    fn has_identity_protection(&self) -> bool {
        self.pii_policy().is_some() || self.redactor.is_some_and(|redactor| !redactor.is_noop())
    }

    fn check_effect_identity(&self, value: &str) -> Result<(), ToolError> {
        let decision = if let Some(policy) = self.pii_policy() {
            privacy::apply(
                Payload::Text(&mut value.to_owned()),
                Boundary::Identity,
                policy,
                self.redactor,
            )
        } else if self
            .redactor
            .is_some_and(|redactor| redactor.redact(value) != value)
        {
            Decision {
                disposition: Disposition::Blocked(BlockReason::Identity),
                rules: Vec::new(),
            }
        } else {
            return Ok(());
        };
        if matches!(decision.disposition, Disposition::Blocked(_)) {
            return Err(ToolError::PrivacyBlocked { decision });
        }
        Ok(())
    }
}

fn deadline_expired(name: &str) -> ToolError {
    ToolError::Recoverable {
        name: name.to_string(),
        kind: crate::error::RecoverableKind::Timeout,
        message: "not started: the calling agent's deadline has passed".to_string(),
    }
}

/// A recoverable timeout for a request which could not finish before its deadline.
pub(crate) fn request_timed_out(name: &str) -> ToolError {
    ToolError::Recoverable {
        name: name.to_owned(),
        kind: crate::error::RecoverableKind::Timeout,
        message: "request timed out".to_owned(),
    }
}

fn protect_jail_diagnostic(inv: &ToolInvocation<'_>, error: ToolError) -> ToolError {
    // Failed resolution can contain both the supplied alias and the unchecked canonical path.
    let protect_all = inv.pii_policy().is_some();
    match error {
        ToolError::Denied { code, reason } => ToolError::Denied {
            code,
            reason: if protect_all {
                "file path failed jail validation".into()
            } else {
                match inv.redactor {
                    Some(redactor) => redactor.redact(&reason).into_owned(),
                    None => reason,
                }
            },
        },
        ToolError::Invocation { name, source } => {
            let kind = source
                .downcast_ref::<std::io::Error>()
                .map_or(std::io::ErrorKind::Other, std::io::Error::kind);
            let source = if protect_all {
                Box::new(std::io::Error::new(kind, "file path resolution failed"))
            } else if let Some(redactor) = inv.redactor {
                let diagnostic = render_error_chain(source.as_ref());
                let safe = redactor.redact(&diagnostic);
                if safe == diagnostic {
                    source
                } else {
                    Box::new(std::io::Error::new(kind, safe.into_owned()))
                }
            } else {
                source
            };
            ToolError::Invocation { name, source }
        },
        ToolError::Recoverable {
            name,
            kind,
            message,
        } => ToolError::Recoverable {
            name,
            kind,
            message: if protect_all {
                "file path resolution failed".into()
            } else if let Some(redactor) = inv.redactor {
                redactor.redact(&message).into_owned()
            } else {
                message
            },
        },
        other => other,
    }
}

/// Borrow-scoped pointer to a single node's `state` buffer. Held for
/// the duration of a tool dispatch and released immediately after.
/// Created by `LoopAgent`; constructed nowhere else so the buffer
/// lifetime is controlled at one point in the crate.
///
/// The underlying `Mutex` is `std::sync::Mutex` rather than
/// `tokio::sync::Mutex` because the lock is taken only for the synchronous
/// read-modify-write inside `SetStateHandler::invoke` — never held across
/// an `.await`.
#[derive(Debug, Clone, Copy)]
pub struct StateHandle<'a> {
    pub(crate) buf: &'a Mutex<Value>,
}

impl<'a> StateHandle<'a> {
    /// Wrap a borrowed `Mutex<Value>` into a handle. `pub(crate)` so
    /// only the agent crate can mint a handle; writes are confined to
    /// `LoopAgent`-dispatched flows.
    pub(crate) fn new(buf: &'a Mutex<Value>) -> Self {
        Self { buf }
    }
}

#[cfg(test)]
static NO_BASH_ENV: BashEnv = BashEnv {
    set: std::collections::BTreeMap::new(),
    pass: Vec::new(),
};

#[cfg(test)]
impl<'a> ToolInvocation<'a> {
    /// Shorthand used by handler unit tests that do not care about run
    /// / node identity. Keeps test bodies from repeating the same four
    /// placeholder fields in every assertion.
    pub(crate) fn for_test(call_id: &'a str) -> Self {
        Self::new("run_test", "n", call_id, &NO_BASH_ENV)
    }

    /// Variant of `for_test` for handler tests that need to exercise
    /// the filesystem root-jail. Borrows a caller-owned `roots` slice
    /// so the test can build it from `tempfile::TempDir` paths.
    pub(crate) fn for_test_with_roots(call_id: &'a str, roots: &'a [Root]) -> Self {
        Self {
            roots,
            ..Self::for_test(call_id)
        }
    }
}

/// What a handler hands back to the loop: the text result plus any images
/// sent alongside it in the `ToolResult`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ToolOutput {
    /// The text result, capped and redacted by the loop like a plain `invoke` result.
    pub text: String,
    /// Images sent after the text, passed to the model whole.
    pub images: Vec<ImagePart>,
}

impl From<String> for ToolOutput {
    fn from(text: String) -> Self {
        Self {
            text,
            images: Vec::new(),
        }
    }
}

/// Every agent-callable tool implements this trait. The trait is object-safe
/// and used as `Arc<dyn ToolHandler>` in the executor's dispatch table.
///
/// Handlers must not check policy themselves — `LoopAgent` pre-clears the
/// call before invoking this. The `#[async_trait]` macro is required because
/// `async fn` in traits is not dyn-compatible without it (CLAUDE.md rule).
#[async_trait]
pub trait ToolHandler: Send + Sync {
    /// Canonical tool name, used as the key in `AgentPolicy.allowed_tools`
    /// and as the `"name"` field in the JSON schema presented to the LLM.
    ///
    /// Returns `&str` (elided lifetime tied to `&self`) rather than
    /// `&'static str` so subagent handlers — whose names are dynamic
    /// `subagent.<agent-name>` strings built at pipeline load — can
    /// return a field reference without leaking a `Box::leak` string.
    fn name(&self) -> &str;

    /// Human-readable description forwarded to the LLM as the tool's
    /// `"description"` field.
    fn description(&self) -> &str;

    /// JSON Schema object describing the arguments this tool accepts.
    /// Presented to the LLM via `OrnoChatTool.schema`.
    fn schema(&self) -> Value;

    /// Legacy effect class. The default requires mutation and network grants.
    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    /// Independent grants needed for dispatch. Override to combine context writes with other effects.
    fn effects(&self) -> ToolEffects {
        ToolEffects::from(self.effect())
    }

    /// Capabilities an embedder can register for static plan validation.
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name().to_owned(),
            effects: self.effects(),
            requires_jail: self.requires_jail(),
        }
    }

    /// JSON pointers to arguments whose values must remain unchanged by redaction.
    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        Vec::new()
    }

    /// Whether conventional path fields name destinations and must remain unchanged.
    fn protect_target_paths(&self) -> bool {
        false
    }

    /// Check a target's handler-specific representations before network authorization.
    fn check_argument_target(
        &self,
        _inv: &ToolInvocation<'_>,
        _args: &Value,
    ) -> Result<(), Decision> {
        Ok(())
    }

    /// Whether dispatch checks URL arguments against the caller's domain policy.
    fn gate_network_arguments(&self) -> bool {
        self.effects().network
    }

    /// Total request time, including network policy checks before invocation.
    /// The loop passes the resulting deadline to `invoke`.
    #[doc(hidden)]
    fn request_timeout(&self, _args: &Value) -> Option<Duration> {
        None
    }

    /// Whether a structured result must remain intact when applying privacy and output caps.
    fn structured_output(&self) -> bool {
        false
    }

    /// Whether model-facing compression must preserve this handler's output verbatim.
    fn skip_output_compression(&self) -> bool {
        false
    }

    /// Whether protected arguments must pass the handler's schema before invocation.
    #[doc(hidden)]
    fn validate_protected_arguments(&self) -> bool {
        false
    }

    /// Whether this handler needs the original arguments when only diagnostic redaction is set.
    #[doc(hidden)]
    fn preserve_arguments_without_pii(&self) -> bool {
        false
    }

    /// The delegated agent's name. Delegation observes cancellation cooperatively.
    #[doc(hidden)]
    fn delegated_agent(&self) -> Option<&str> {
        None
    }

    /// Returns `true` when this handler must only be invoked under a
    /// non-empty `roots` list. The agent loop refuses to start when any
    /// tool in `allowed_tools` returns `true` here and `policy.roots` is
    /// empty. Override this on every handler that performs filesystem I/O
    /// relative to `roots`; the default of `false` keeps third-party
    /// handlers compatible.
    fn requires_jail(&self) -> bool {
        false
    }

    /// Tool calls the invocation holds back for its own finish, beyond the
    /// call itself: a subagent with an `output_schema` needs one for `Respond`.
    fn reserved_tool_calls(&self) -> u32 {
        0
    }

    /// Execute the tool with the per-call `inv` context and JSON `args`.
    /// Returns the tool output as a plain string (forwarded as a
    /// `ToolResult` message in the next LLM turn).
    ///
    /// Must not check policy — callers are already cleared to call this.
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError>;

    /// The loop calls this entry point, which wraps [`Self::invoke`]'s text by default.
    /// Override it to return images or render useful text within `model_cap`. The loop caps the text.
    /// Per call: at most 20 images, each at most 5 MiB of base64, at most 20 MiB in total; over any
    /// bound, or on an invalid image, the loop turns the whole call into a tool error.
    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        _model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        self.invoke(inv, args).await.map(ToolOutput::from)
    }
}

#[cfg(test)]
mod builtin_table_tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn handlers_match_the_builtin_table() {
        let redactor = Arc::new(Redactor::new(&BTreeMap::new()));
        let handlers = builtin_handlers(&redactor, 1024, None);
        let actual: Vec<(&str, ToolEffect)> =
            handlers.iter().map(|h| (h.name(), h.effect())).collect();
        assert_eq!(actual, BUILTIN_TOOLS);
        let jailed: Vec<&str> = handlers
            .iter()
            .filter(|h| h.requires_jail())
            .map(|h| h.name())
            .collect();
        assert_eq!(jailed, JAILED_BUILTINS);
    }

    // U11 grouped repair 1 test region
    #[test]
    fn repair_u11_static_builtin_descriptors_match_live_dispatch() {
        let handlers = builtin_handlers(&Arc::default(), 1024, None);
        for handler in handlers {
            let actual = builtin_descriptor(handler.name()).expect("registered builtin");
            assert_eq!(actual, &handler.descriptor());
        }
        assert!(builtin_descriptor("not-a-builtin").is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn repair_u11_plan_validation_needs_no_tls_trust_store() {
        const EMPTY_TLS_TEST: &str = "ORNO_REPAIR_U11_EMPTY_TLS_STORE";
        if std::env::var_os(EMPTY_TLS_TEST).is_some() {
            let plan = serde_json::json!({
                "budget": {"max_agent_calls": 1, "timeout_secs": 10},
                "agents": {"offline": {
                    "provider": "openai",
                    "model": "fixture",
                    "allowed_tools": ["SetState"],
                    "policy": {
                        "max_iterations": 1,
                        "max_total_tokens": 1000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_context_writes": true,
                        "allow_mutations": false,
                        "allow_network": false
                    }
                }}
            });
            let parsed = crate::pipeline::PipelineSpec::from_plan_value(plan, &[])
                .expect("offline plan validation cannot depend on TLS initialization");
            assert_eq!(parsed.agents["offline"].allowed_tools, ["SetState"]);
            return;
        }

        // A subprocess keeps trust-store configuration and the builtin cache isolated.
        let empty = tempfile::tempdir().expect("empty certificate directory");
        let missing = empty.path().join("missing.pem");
        let out = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "tool::builtin_table_tests::repair_u11_plan_validation_needs_no_tls_trust_store",
                "--nocapture",
            ])
            .env(EMPTY_TLS_TEST, "1")
            .env("SSL_CERT_FILE", &missing)
            .env("SSL_CERT_DIR", empty.path())
            .output()
            .expect("isolated test process");
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "status: {}\nstdout: {}\nstderr: {}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
    }
    // End U11 grouped repair 1 test region
}

#[cfg(all(test, unix))]
mod mutation_privacy_tests {
    use std::fs;
    use std::io::{Read as _, Seek as _};
    #[cfg(target_os = "linux")]
    use std::mem::MaybeUninit;
    use std::os::unix::fs::symlink;

    use rstest::rstest;
    #[cfg(target_os = "linux")]
    use rustix::{fd::OwnedFd, fs::inotify, io::Errno};
    use serde_json::json;
    use tempfile::TempDir;
    use tracing::instrument::WithSubscriber as _;

    use super::*;
    use crate::middleware::MiddlewareConfig;

    const PRIVATE_NAME: &str = "synthetic-private-filename";

    #[cfg(target_os = "linux")]
    fn watch_file_io<'a>(
        target: &std::path::Path,
        buffer: &'a mut [MaybeUninit<u8>],
    ) -> inotify::Reader<'a, OwnedFd> {
        let watch =
            inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC).unwrap();
        inotify::add_watch(
            &watch,
            target,
            inotify::WatchFlags::OPEN | inotify::WatchFlags::ACCESS,
        )
        .unwrap();
        inotify::Reader::new(watch, buffer)
    }

    #[cfg(target_os = "linux")]
    fn assert_file_read(activity: &mut inotify::Reader<'_, OwnedFd>) {
        assert!(
            activity
                .next()
                .unwrap()
                .events()
                .contains(inotify::ReadFlags::OPEN)
        );
        assert!(
            activity
                .next()
                .unwrap()
                .events()
                .contains(inotify::ReadFlags::ACCESS)
        );
    }

    fn privacy_for_path(pattern: &str) -> ResolvedMiddleware {
        let config: MiddlewareConfig = serde_json::from_value(json!({
            "pii": {"recognizers": [{
                "id": "mutation_path",
                "kind": "regex",
                "pattern": pattern,
                "action": "redact"
            }]}
        }))
        .unwrap();
        config.resolve(None)
    }

    async fn invoke_with_trace(
        handler: &dyn ToolHandler,
        inv: ToolInvocation<'_>,
        path: &str,
    ) -> (Result<String, ToolError>, String) {
        let args = if handler.name() == "Write" {
            json!({"path": path, "content": "updated"})
        } else {
            json!({"path": path, "old_string": "original", "new_string": "updated"})
        };
        let mut trace = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
            .with_writer(trace.try_clone().unwrap())
            .finish();
        let result = async {
            tracing::trace!("mutation fixture active");
            handler.invoke(inv, args).await
        }
        .with_subscriber(subscriber)
        .await;
        trace.rewind().unwrap();
        let mut logs = String::new();
        trace.read_to_string(&mut logs).unwrap();
        assert!(logs.contains("mutation fixture active"));
        (result, logs)
    }

    #[rstest]
    #[case::write(&WriteHandler)]
    #[case::edit(&EditHandler)]
    #[tokio::test]
    async fn checks_jailed_symlink_target_before_mutation(#[case] handler: &dyn ToolHandler) {
        let root = TempDir::new().unwrap();
        let target = root.path().join(PRIVATE_NAME);
        fs::write(&target, "original").unwrap();
        symlink(&target, root.path().join("ordinary.txt")).unwrap();
        #[cfg(target_os = "linux")]
        let mut buffer = [MaybeUninit::uninit(); 64];
        #[cfg(target_os = "linux")]
        let mut activity = watch_file_io(&target, &mut buffer);
        let roots = [Root::rw(root.path())];
        let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
        let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
        inv.middleware = Some(&middleware);

        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        #[cfg(target_os = "linux")]
        assert!(matches!(activity.next(), Err(Errno::AGAIN)));
        assert_eq!(fs::read_to_string(&target).unwrap(), "original");
        // The verification read is also a positive control for the inode watch.
        #[cfg(target_os = "linux")]
        assert_file_read(&mut activity);
        let error = result.expect_err("the resolved target must be refused");
        assert!(matches!(error, ToolError::PrivacyBlocked { .. }));
        assert!(!error.to_string().contains(PRIVATE_NAME));
        assert!(!logs.contains(PRIVATE_NAME));

        let redactor = Redactor::new(&std::collections::BTreeMap::from([(
            "SYNTHETIC_PATH".to_owned(),
            PRIVATE_NAME.to_owned(),
        )]));
        let mut inv = ToolInvocation::for_test_with_roots("secret-only", &roots);
        inv.redactor = Some(&redactor);
        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
        assert!(!logs.contains(PRIVATE_NAME));
        assert_eq!(fs::read_to_string(&target).unwrap(), "original");

        let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        assert!(result.unwrap().contains(PRIVATE_NAME));
        assert!(logs.contains(PRIVATE_NAME));
        assert_eq!(fs::read_to_string(&target).unwrap(), "updated");
    }

    #[tokio::test]
    async fn write_checks_canonical_root_before_creating_parents() {
        let fixture = TempDir::new().unwrap();
        let target_root = fixture.path().join(PRIVATE_NAME);
        fs::create_dir(&target_root).unwrap();
        let root_alias = fixture.path().join("root-alias");
        symlink(&target_root, &root_alias).unwrap();
        let roots = [Root::rw(root_alias)];
        let middleware = privacy_for_path(&format!("{PRIVATE_NAME}/"));
        let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
        inv.middleware = Some(&middleware);

        let (result, logs) = invoke_with_trace(&WriteHandler, inv, "new-parent/ordinary.txt").await;
        assert!(!target_root.join("new-parent").exists());
        assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
        assert!(!logs.contains(PRIVATE_NAME));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn edit_checks_canonical_root_before_reading_original() {
        let fixture = TempDir::new().unwrap();
        let target_root = fixture.path().join(PRIVATE_NAME);
        fs::create_dir(&target_root).unwrap();
        let root_alias = fixture.path().join("root-alias");
        symlink(&target_root, &root_alias).unwrap();
        let target = target_root.join("ordinary.txt");
        fs::write(&target, [0xff]).unwrap();
        let mut buffer = [MaybeUninit::uninit(); 64];
        let mut activity = watch_file_io(&target, &mut buffer);
        let roots = [Root::rw(root_alias)];
        let middleware = privacy_for_path(&format!("{PRIVATE_NAME}/"));
        let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
        inv.middleware = Some(&middleware);

        let (result, logs) = invoke_with_trace(&EditHandler, inv, "ordinary.txt").await;
        assert!(matches!(activity.next(), Err(Errno::AGAIN)));
        assert!(matches!(result, Err(ToolError::PrivacyBlocked { .. })));
        assert!(!logs.contains(PRIVATE_NAME));

        let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
        let (result, _) = invoke_with_trace(&EditHandler, inv, "ordinary.txt").await;
        assert_file_read(&mut activity);
        assert!(matches!(
            result,
            Err(ToolError::Recoverable {
                kind: crate::error::RecoverableKind::InvalidData,
                ..
            })
        ));
        assert_eq!(fs::read(&target).unwrap(), [0xff]);
    }

    #[rstest]
    #[case::write(&WriteHandler)]
    #[case::edit(&EditHandler)]
    #[tokio::test]
    async fn protects_jail_failure_diagnostics(#[case] handler: &dyn ToolHandler) {
        let root = TempDir::new().unwrap();
        let directory = root.path().join(PRIVATE_NAME);
        fs::create_dir(&directory).unwrap();
        symlink(&directory, root.path().join("ordinary.txt")).unwrap();
        let roots = [Root::rw(root.path())];
        let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
        let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
        inv.middleware = Some(&middleware);

        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        let error = result.expect_err("the jail must reject a directory");
        assert!(matches!(error, ToolError::Denied { .. }));
        assert!(!error.to_string().contains(PRIVATE_NAME));
        assert!(!logs.contains(PRIVATE_NAME));
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0);

        let redactor = Redactor::new(&std::collections::BTreeMap::from([(
            "SYNTHETIC_PATH".to_owned(),
            PRIVATE_NAME.to_owned(),
        )]));
        let mut inv = ToolInvocation::for_test_with_roots("secret-only", &roots);
        inv.redactor = Some(&redactor);
        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        let error = result.expect_err("the jail must reject a directory");
        assert!(matches!(error, ToolError::Denied { .. }));
        assert!(!error.to_string().contains(PRIVATE_NAME));
        assert!(!logs.contains(PRIVATE_NAME));

        let inv = ToolInvocation::for_test_with_roots("mutation-off", &roots);
        let (result, _) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        let error = result.expect_err("the jail must reject a directory");
        assert!(matches!(error, ToolError::Denied { .. }));
        assert!(error.to_string().contains(PRIVATE_NAME));
        assert!(error.to_string().contains("not a regular file"));
    }

    #[rstest]
    #[case::write(&WriteHandler)]
    #[case::edit(&EditHandler)]
    #[tokio::test]
    async fn allows_unmatched_canonical_path(#[case] handler: &dyn ToolHandler) {
        let root = TempDir::new().unwrap();
        let target = root.path().join("ordinary.txt");
        fs::write(&target, "original").unwrap();
        let roots = [Root::rw(root.path())];
        let middleware = privacy_for_path(&format!("{PRIVATE_NAME}$"));
        let mut inv = ToolInvocation::for_test_with_roots("mutation-on", &roots);
        inv.middleware = Some(&middleware);

        let (result, logs) = invoke_with_trace(handler, inv, "ordinary.txt").await;
        assert!(result.unwrap().contains("ordinary.txt"));
        assert!(logs.contains("ordinary.txt"));
        assert_eq!(fs::read_to_string(target).unwrap(), "updated");
    }
}
