//! Node executor trait and shared wire types.
//!
//! `NodeRequest` and `NodeResponse` are the contracts every host call of a
//! script run flows through. Built-in and Rust custom executors implement
//! the same trait.

pub(crate) mod agent;
mod merge;
pub mod registry;
pub(crate) mod shell;
mod workspace;
pub(crate) mod worktree;

pub use agent::AgentExecutor;
pub use merge::{MergeDeps, MergeExecutor};
pub use registry::NodeRegistry;
pub use shell::{DEFAULT_MAX_NODE_OUTPUT_BYTES, ShellExecutor, ShellOutput};
pub use workspace::WorkspaceProvider;
pub use worktree::WorktreeExecutor;

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::agent::{BudgetScope, CancelSignal};
use crate::error::{NodeError, PipelineError};
use crate::llm::{Effort, EndpointOverride, OrnoChatMessage, StreamObserver};
use crate::pipeline::schema::{AgentConfig, AgentPolicy, Price, Root};
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxSpec, canonical_or_absolute, probe_fs};

/// Input to a node. `#[non_exhaustive]` so the variant list can grow.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeRequest {
    Agent(Box<AgentNodeRequest>),
    Shell(ShellNodeRequest),
    Worktree(WorktreeNodeRequest),
    Merge(Box<MergeNodeRequest>),
    /// A trusted executor registered by a Rust embedder.
    Custom(CustomNodeRequest),
}

/// Opaque JSON input to a Rust custom executor.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomNodeRequest {
    /// The bare name passed to [`NodeRegistry::register_custom`].
    pub name: String,
    /// The executor's application-specific input.
    pub payload: serde_json::Value,
}

impl CustomNodeRequest {
    pub(crate) fn validate_name(name: &str) -> Result<(), &'static str> {
        if matches!(name, "agent" | "cmd" | "shell" | "worktree" | "merge") {
            return Err("name is reserved for a built-in executor");
        }
        let mut bytes = name.bytes();
        if !bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic())
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        {
            return Err("name must match [A-Za-z][A-Za-z0-9_-]*");
        }
        Ok(())
    }
}

/// Runtime payload of an agent call. The runner resolves the agent's name
/// against the spec and materializes the policy and tool allowlist here, so
/// `AgentExecutor` never needs to touch the spec itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentNodeRequest {
    /// Name of the spec entry this call was built from, for diagnostics.
    pub agent: String,
    /// First user message sent to the agent loop.
    pub initial_prompt: String,
    /// Prior conversation the call continues; empty for a fresh one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<OrnoChatMessage>,
    /// System prompt. `None` when the agent config omits `system`.
    #[serde(default)]
    pub system: Option<String>,
    /// `LlmTransport` provider key (`openai`, `anthropic`, `ollama`,
    /// `openrouter`). Routed to a registered `genai::Client` in
    /// `GenAiTransport`.
    pub provider: String,
    /// Provider-side model identifier.
    pub model: String,
    /// Reasoning effort from the agent configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// Strictness knobs. Enforced inside the executor.
    pub policy: AgentPolicy,
    /// Tool allowlist. Names must match handlers registered on the
    /// driving `LoopAgent`; an unknown name terminates the agent loop.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// The agent's `output_schema`, forwarded so the loop can expose `Respond`.
    /// Boxed to keep `NodeRequest` below clippy's large-variant threshold.
    #[serde(default)]
    pub output_schema: Option<Box<serde_json::Value>>,
    /// Endpoint override; carries credentials, never serialized.
    #[serde(skip)]
    pub endpoint: Option<Arc<EndpointOverride>>,
    /// Model price, forwarded for cost metering.
    #[serde(default)]
    pub price: Option<Price>,
    /// Run-level budget this call is charged to, set by the JS runner.
    /// Runtime handle, never serialized.
    #[serde(skip)]
    pub parent_budget: Option<Arc<BudgetScope>>,
    /// End of this call's own timeout, set by the JS runner. Runtime-only, so
    /// request hashes and tapes do not change.
    #[serde(skip)]
    pub deadline: Option<Instant>,
    /// Worktree the call is bound to, set by [`Self::bind_workspace`]. Runtime-only, so
    /// request hashes and tapes do not change.
    #[serde(skip)]
    pub workspace: Option<PathBuf>,
    /// The caller's controls over this call. Runtime-only, so request hashes and tapes
    /// do not change.
    #[serde(skip)]
    pub controls: CallControls,
}

/// What the caller of one agent call can do to it while it runs. Only SDK and embedder
/// calls set these; a JS script call runs with the defaults.
#[derive(Clone, Default)]
pub struct CallControls {
    /// Ends the call as `cancelled` when fired.
    pub cancel: Option<CancelSignal>,
    /// Receives live model text when the call can stream.
    pub stream: Option<Arc<dyn StreamObserver>>,
}

impl fmt::Debug for CallControls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CallControls")
            .field("cancel", &self.cancel)
            .field("stream", &self.stream.is_some())
            .finish()
    }
}

impl AgentNodeRequest {
    /// The request for calling agent `name` with `prompt`, charged to
    /// `parent_budget`.
    ///
    /// Errors: `PipelineError::UnresolvedSecret` when a header still holds a
    /// secret reference.
    pub fn for_call(
        name: &str,
        prompt: String,
        cfg: &AgentConfig,
        parent_budget: Option<Arc<BudgetScope>>,
    ) -> Result<Self, PipelineError> {
        Ok(Self {
            agent: name.to_string(),
            initial_prompt: prompt,
            history: Vec::new(),
            system: cfg.system.clone(),
            provider: cfg.provider.clone(),
            model: cfg.model.clone(),
            effort: cfg.effort,
            policy: cfg.policy.clone(),
            allowed_tools: cfg.allowed_tools.clone(),
            output_schema: cfg.output_schema.clone().map(Box::new),
            endpoint: cfg.endpoint()?,
            price: cfg.price,
            parent_budget,
            deadline: None,
            workspace: None,
            controls: CallControls::default(),
        })
    }

    /// The same request continuing the conversation `history`.
    #[must_use]
    pub fn with_history(mut self, history: Vec<OrnoChatMessage>) -> Self {
        self.history = history;
        self
    }

    /// Point the call at a worktree: it becomes the working root, the
    /// `workspace` its `cmd.*` tools start in and, when the agent has a
    /// sandbox, a mount with its existing write policy. Other roots stay. Mounts under
    /// the old working root move to the same relative path in the worktree,
    /// so the call cannot write the main checkout.
    pub fn bind_workspace(&mut self, dir: &Path) {
        self.workspace = Some(dir.to_path_buf());
        let old_root = if let Some(first) = self.policy.roots.first_mut() {
            Some(std::mem::replace(first, Root::rw(dir)))
        } else {
            self.policy.roots.push(Root::rw(dir));
            None
        };
        if let Some(sandbox) = self.policy.sandbox.as_mut() {
            move_sandbox_into(sandbox, old_root.as_ref().map(Root::path), dir);
        }
    }
}

/// Rebase a command sandbox from the process directory into its worktree.
pub(crate) fn move_sandbox_from_current_dir(sandbox: &mut SandboxSpec, dir: &Path) {
    let here = probe_fs!(Probe::RebaseCurrentDir, at dir, std::env::current_dir()).ok();
    move_sandbox_into(sandbox, here.as_deref(), dir);
}

/// Make `dir` the sandbox's working tree. Mounts under `old_root`
/// (the directory the call would otherwise work in) move to the same
/// relative path in `dir`, so a bound call cannot write the main checkout.
/// A read-only sandbox mounts `dir` by its resolved identity when resolution succeeds.
pub(crate) fn move_sandbox_into(sandbox: &mut SandboxSpec, old_root: Option<&Path>, dir: &Path) {
    let read_only = sandbox.rw.is_empty();
    // Match the canonical identity Bash uses when it derives policy-root binds.
    let canonical_dir = if read_only {
        probe_fs!(Probe::RebaseWorkspace, at dir, dir.canonicalize()).ok()
    } else {
        None
    };
    let dir = canonical_dir.as_deref().unwrap_or(dir);
    if let Some(old_root) = old_root {
        // Mounts were canonicalized at run start; a root may still be relative.
        let old_root = canonical_or_absolute(
            old_root,
            probe_fs!(Probe::RebaseOldRoot, at dir, old_root.canonicalize()),
        );
        sandbox.rw = rebase_mounts(&sandbox.rw, &old_root, dir);
        sandbox.ro = rebase_mounts(&sandbox.ro, &old_root, dir);
    }
    let mounts = if read_only {
        &mut sandbox.ro
    } else {
        sandbox.ro.retain(|path| path != dir);
        &mut sandbox.rw
    };
    if !mounts.iter().any(|path| path == dir) {
        mounts.push(dir.to_path_buf());
    }
}

/// Moves mounts under `old_root` to the same place in `dir`, dropping those
/// the worktree lacks: bwrap refuses to mount a missing path.
fn rebase_mounts(mounts: &[PathBuf], old_root: &Path, dir: &Path) -> Vec<PathBuf> {
    mounts
        .iter()
        .filter_map(|path| match path.strip_prefix(old_root) {
            Ok(rel) if rel.as_os_str().is_empty() => Some(dir.to_path_buf()),
            Ok(rel) => Some(dir.join(rel))
                .filter(|moved| probe_fs!(Probe::RebaseMount, at moved, moved.exists())),
            Err(_) => Some(path.clone()),
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShellNodeRequest {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    /// Content piped into the child's stdin. `None` means the child sees a
    /// closed stdin (`Stdio::null()`); even an empty string is delivered, so
    /// the child sees a pipe that closes at EOF.
    #[serde(default)]
    pub stdin: Option<String>,
    /// Environment variable overrides applied after the executor clears the
    /// inherited env and restores its safe allowlist.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The call's time limit, set by the runner so the executor can kill the
    /// child itself and keep what it captured before the deadline.
    #[serde(skip)]
    pub timeout: Option<Duration>,
    /// Runs the command inside bubblewrap when set. The executor must have
    /// been built with `bwrap`; the run refuses to start otherwise.
    #[serde(default)]
    pub sandbox: Option<SandboxSpec>,
    /// Directory the child starts in; the process's own when `None`.
    #[serde(default)]
    pub cwd: Option<PathBuf>,
}

/// A `ctx.worktree.create` call. `name` is checked by the executor, not
/// trusted from the script.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorktreeNodeRequest {
    pub name: String,
    /// Any revision git resolves to a commit, such as `HEAD` or a branch.
    pub base: String,
}

/// A `ctx.merge` call. The runner has already checked each branch's worktree
/// against the run; the executor checks `into`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeNodeRequest {
    /// Branch to advance, without `refs/heads/`.
    pub into: String,
    /// Worktrees to merge, in order.
    pub branches: Vec<MergeBranch>,
    /// The declared command to run after each merge. Its directory is the
    /// staging worktree, which only the executor knows.
    #[serde(default)]
    pub verify: Option<ShellNodeRequest>,
    /// Commit message for every merge; `orno: merge <name>` when `None`.
    #[serde(default)]
    pub message: Option<String>,
}

/// One worktree in a merge queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MergeBranch {
    pub name: String,
    /// The worktree's directory.
    pub dir: PathBuf,
    /// The commit the worktree was made from.
    pub base_sha: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeResponse {
    pub node_id: String,
    pub output: serde_json::Value,
}

#[async_trait]
pub trait NodeExecutor: Send + Sync {
    /// Dispatch a single node. `run_id` is the ULID-prefixed run
    /// identifier — executors that emit their own events
    /// (`AgentExecutor` and `SubagentHandler`) need it to scope
    /// envelopes; shell and other non-emitting executors ignore it.
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError>;

    /// Run a shell request and return its captured output and status.
    /// Executors without typed shell support return an execution error.
    async fn run_shell(
        &self,
        _run_id: &str,
        id: &str,
        _request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        Err(NodeError::Execution {
            id: id.to_string(),
            source: std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "this executor does not support typed shell execution",
            )
            .into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn agent_request() -> AgentNodeRequest {
        let cfg: AgentConfig = serde_json::from_value(json!({
            "model": "gpt-5",
            "provider": "openai",
            "policy": {
                "max_iterations": 1,
                "max_total_tokens": 1000,
                "max_tool_calls": 0,
                "max_subagent_depth": 0,
                "allow_mutations": false,
                "allow_network": false,
                "max_parse_retries": 0,
            },
        }))
        .expect("a minimal agent config deserializes");
        AgentNodeRequest::for_call("coder", "go".into(), &cfg, None).expect("no secret headers")
    }

    #[test]
    fn agent_request_for_call_is_not_bound_to_a_workspace() {
        assert_eq!(agent_request().workspace, None);
    }

    #[test]
    fn bind_workspace_records_the_worktree_on_the_agent_request() {
        let mut request = agent_request();

        request.bind_workspace(Path::new("/wt/a"));

        assert_eq!(request.workspace, Some(PathBuf::from("/wt/a")));
    }

    // Request hashes and recordings are built from the serialized request.
    #[test]
    fn bound_workspace_stays_out_of_the_serialized_agent_request() {
        let mut request = agent_request();

        request.bind_workspace(Path::new("/wt/a"));

        let value = serde_json::to_value(&request).expect("request serializes");
        assert!(value.get("workspace").is_none(), "{value}");
    }
}
