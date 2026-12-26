//! Per-call tool invocation context, timeout helpers, identity checks, and node state handle.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::control::{BudgetScope, CancelSignal};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Decision};
use crate::pipeline::{BashEnv, Root, SearchPolicy};
use crate::sandbox::SandboxSpec;
use crate::util::render_error_chain;

use super::DomainRules;

/// Per-call context threaded from `LoopAgent` into `ToolHandler::invoke`.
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

    pub(super) fn privacy(&self) -> ToolPrivacy<'a> {
        ToolPrivacy {
            middleware: self.middleware,
            redactor: self.redactor,
        }
    }

    pub(crate) fn pii_policy(&self) -> Option<&ResolvedMiddleware> {
        self.privacy().pii_policy()
    }
}

/// Privacy and secret-redaction view over a [`ToolInvocation`].
#[derive(Clone, Copy)]
pub(super) struct ToolPrivacy<'a> {
    middleware: Option<&'a ResolvedMiddleware>,
    redactor: Option<&'a Redactor>,
}

impl<'a> ToolPrivacy<'a> {
    pub(super) fn pii_policy(self) -> Option<&'a ResolvedMiddleware> {
        self.middleware.filter(|policy| policy.pii.is_some())
    }

    pub(super) fn active_redactor(self) -> Option<&'a Redactor> {
        self.redactor.filter(|redactor| !redactor.is_noop())
    }

    pub(super) fn has_identity_protection(self) -> bool {
        self.pii_policy().is_some() || self.active_redactor().is_some()
    }

    pub(super) fn check_identity_decision(self, value: &str) -> Result<(), Decision> {
        privacy::check_identity(value, self.middleware, self.redactor)
    }

    pub(super) fn check_identity(self, value: &str) -> Result<(), ToolError> {
        self.check_identity_decision(value)
            .map_err(|decision| ToolError::PrivacyBlocked { decision })
    }

    pub(super) fn protect_jail_diagnostic(self, error: ToolError) -> ToolError {
        // Failed resolution can contain both the supplied alias and the unchecked canonical path.
        let protect_all = self.pii_policy().is_some();
        match error {
            ToolError::Denied { code, reason } => ToolError::Denied {
                code,
                reason: if protect_all {
                    "file path failed jail validation".into()
                } else {
                    match self.redactor {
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
                } else if let Some(redactor) = self.redactor {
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
                } else if let Some(redactor) = self.redactor {
                    redactor.redact(&message).into_owned()
                } else {
                    message
                },
            },
            other => other,
        }
    }
}

pub(crate) fn deadline_expired(name: &str) -> ToolError {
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
