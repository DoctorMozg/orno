//! Lifecycle event variants.
//!
//! The enum is re-exported from the parent module as
//! `crate::events::Event`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{LlmFailure, NodeFailure, RunFailure, ToolDenialCode, Usage};
use crate::llm::EffortResolution;

/// Presentation metadata on a top-level pipeline call.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
pub struct CallMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// Token and cost totals of a whole run, as `RunFinished` reports them.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunUsage {
    /// Prompt tokens across every agent call, subagents included.
    pub input_tokens: u64,
    /// Completion tokens across every agent call, subagents included.
    pub output_tokens: u64,
    /// Tokens charged to the run's token budget.
    pub total_tokens: u64,
    /// Part of `input_tokens` served from a provider cache; absent when none
    /// was reported or `pii` is set anywhere in the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    /// Part of `input_tokens` written to a provider cache; absent like `cache_read_tokens`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    /// Spend in USD; absent when no priced agent spent anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
}

/// How one queued branch fared in a `ctx.merge` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MergeStatus {
    /// The branch is in `into`; it was already, when git had nothing to add.
    Merged,
    /// Git could not combine the branch with `into`; `into` is unchanged.
    Conflict,
    /// The verify command failed on the merge; `into` is back where it was.
    VerifyFailed,
}

/// Lifecycle events emitted by the script runner. Stays append-only.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Event {
    /// Emitted once, before `run()` starts. `orno_version` is the version of
    /// the orno-core library that ran the pipeline.
    RunStarted {
        run_id: String,
        orno_version: String,
    },
    /// Emitted when a host call (`ctx.agent`, `ctx.cmd`, `ctx.worktree.create`,
    /// `ctx.merge`) starts.
    NodeStarted {
        run_id: String,
        node_id: String,
        /// `"agent"`, `"cmd"`, `"worktree"` or `"merge"`. Lets downstream consumers filter on kind
        /// without re-reading the pipeline.
        node_kind: String,
        #[serde(flatten)]
        metadata: CallMetadata,
    },
    /// Emitted when a host call settles, successfully or not.
    NodeFinished {
        run_id: String,
        node_id: String,
        /// `"agent"`, `"cmd"`, `"worktree"` or `"merge"`.
        node_kind: String,
        #[serde(flatten)]
        metadata: CallMetadata,
        ok: bool,
        /// Populated only when `ok: false`; encodes *why* the node
        /// failed so downstream tools (UIs, CI annotations, log
        /// pipelines) can surface a cause without parsing stderr.
        /// On `ok: true` this is `None` and serialized as `null`.
        /// `#[non_exhaustive]` on `NodeFailure` lets new variants
        /// land non-breakingly.
        failure: Option<NodeFailure>,
    },
    /// Emitted at the start of each agent iteration before the LLM
    /// transport is called. `iteration` is 0-based so a single-shot
    /// agent emits `iteration: 0`.
    AgentIterationStarted {
        run_id: String,
        node_id: String,
        /// Always `"agent"` today (only agent calls drive a
        /// `LoopAgent` iteration). Carried for symmetry with
        /// `NodeStarted` / `NodeFinished` and to keep filters
        /// uniform across the per-node and per-iteration envelopes.
        /// Added in `schema_version: 2`.
        node_kind: String,
        iteration: u32,
    },
    /// Emitted after each successful or denied tool call within an
    /// agent iteration. `input_excerpt` and `output_excerpt` are
    /// redacted and head-truncated at `body_excerpt_max_bytes` (same
    /// cap as `LlmRequestStarted` excerpts). On a denied
    /// call the `output_excerpt` carries the denial reason string.
    ToolCallRecorded {
        run_id: String,
        node_id: String,
        tool_name: String,
        call_id: String,
        input_excerpt: String,
        output_excerpt: String,
        /// Why the policy gate refused the call; absent when the tool ran.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason_code: Option<ToolDenialCode>,
    },
    /// Emitted immediately before the transport is called. Carries
    /// provider + model identifiers plus redacted head excerpts of the
    /// rendered prompt and optional system prompt. The excerpts are
    /// passed through the per-run `Redactor` so rendered `secrets.*`
    /// values never reach the wire, and bounded by the runner's
    /// `max_output_bytes` so a megabyte-long prompt
    /// does not flood the event log — the same cap used for
    /// `LlmFailure::ApiError.body_excerpt` and shell stderr tails.
    /// `system_excerpt` is `None` when the agent config declared no
    /// system prompt, distinct from an empty string.
    LlmRequestStarted {
        run_id: String,
        node_id: String,
        provider: String,
        model: String,
        prompt_excerpt: String,
        system_excerpt: Option<String>,
        /// The agent's effort and the level the transport sends for it; absent
        /// when the agent sets no effort.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effort: Option<EffortResolution>,
    },
    /// Emitted immediately after a successful transport call. Carries
    /// the normalized `finish_reason`, token usage, and a redacted
    /// head excerpt of the model's response so downstream tools can
    /// surface what the model actually produced without folding the
    /// unbounded `NodeResponse.output` payload. Excerpt redaction and
    /// truncation follow the same rules as `LlmRequestStarted`.
    LlmResponseReceived {
        run_id: String,
        node_id: String,
        finish_reason: Option<String>,
        usage: Option<Usage>,
        /// Separate provider observations, emitted only under opt-in policy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reported_usage: Option<crate::middleware::cache::ReportedUsage>,
        /// Cost of this call in USD; absent when the agent has no `price`
        /// or the provider reported no usage.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_usd: Option<f64>,
        content_excerpt: String,
    },
    /// Emitted when the transport call returned `Err` — paired with the
    /// preceding `LlmRequestStarted` so log pipelines can detect a
    /// dangling request without reconstructing it from a downstream
    /// `NodeFinished.failure`. Carries a typed `LlmFailure` so
    /// alerting can fire on auth or rate-limit classes specifically,
    /// not on the generic `ExecutorError` blob.
    LlmRequestFailed {
        run_id: String,
        node_id: String,
        provider: String,
        model: String,
        failure: LlmFailure,
    },
    /// Emitted after the last call settles. `failed_nodes` echoes the
    /// failed calls in the order they finished, so a single tail-line read
    /// of the stream summarizes the run's failure footprint. A run can be
    /// `ok: true` with a non-empty `failed_nodes`: the script caught those
    /// failures. `output` is what `run()` returned and `error` says why a
    /// failed run failed.
    RunFinished {
        run_id: String,
        ok: bool,
        failed_nodes: Vec<String>,
        /// JSON of the value `run()` resolved to; absent when it resolved to
        /// `undefined` or `null`, or the run failed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<serde_json::Value>,
        /// Why the run failed; absent on success and on interrupt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<RunFailure>,
        /// Paths of worktrees this run created and left in place: all of
        /// them when the run failed, or those whose removal failed.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        kept_worktrees: Vec<String>,
        /// Token and cost totals of every agent call, on failed runs too.
        usage: RunUsage,
    },
    /// Emitted by a `ctx.worktree.create` call once git has made the
    /// worktree. `path` is absolute; `base_sha` is the commit `base`
    /// resolved to, so a later move of `base` changes nothing.
    WorktreeCreated {
        run_id: String,
        node_id: String,
        name: String,
        path: String,
        branch: String,
        base: String,
        base_sha: String,
    },
    /// Emitted by a `ctx.merge` call once per queued branch, as that branch
    /// settles. `sha` is the head of `into` after a merged branch;
    /// `stderr_tail` is git's or the verify command's output for a branch
    /// that did not merge.
    MergeStep {
        run_id: String,
        node_id: String,
        into: String,
        branch: String,
        status: MergeStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stderr_tail: Option<String>,
    },
    /// Emitted at the start of a subagent dispatch, before the child
    /// `LoopAgent::run` is entered. `parent_node_id` is the
    /// call the caller is bound to; the child inherits it for its
    /// own event stream so a consumer filtering by `node_id` sees every
    /// turn the tree produced. `depth` is the child's depth
    /// (`caller_depth + 1`).
    SubagentStarted {
        run_id: String,
        parent_node_id: String,
        child_agent: String,
        depth: u32,
    },
    /// Emitted when a subagent dispatch returned successfully. Carries
    /// the child's final iteration count and cumulative token usage so
    /// the parent's audit trail records what the child loop cost
    /// without folding the child's `AgentOutput` into the wire format.
    SubagentCompleted {
        run_id: String,
        parent_node_id: String,
        child_agent: String,
        depth: u32,
        iterations: u32,
        total_tokens: u64,
    },
    /// Emitted when a subagent dispatch returned `AgentError`. The error
    /// is rendered with the full `Display` chain (`{:#}`) so downstream
    /// consumers see the cause without a follow-up query. The parent
    /// loop still feeds the failure back to its LLM as a denial-style
    /// `ToolResult` string under the effects strictness dimension; this event records the
    /// structured observability trail for the failure itself.
    SubagentFailed {
        run_id: String,
        parent_node_id: String,
        child_agent: String,
        depth: u32,
        error: String,
    },
    /// Emitted when the parent agent attempted a subagent dispatch while its
    /// `AgentPolicy.max_subagent_depth` (remaining levels) is 0. The child is never
    /// entered; the parent's loop receives a denial-style `ToolResult`
    /// string and continues.
    SubagentDepthExceeded {
        run_id: String,
        parent_node_id: String,
        attempted_child_agent: String,
        depth_attempted: u32,
        max_depth: u32,
    },
    /// Emitted once for every refused tool call. Policy-gate denials
    /// (effect flags, domain lists) are non-terminal: the denial string
    /// goes back to the model and a `ToolCallRecorded` carries it too.
    /// Terminal refusals (unlisted tool, handler `ToolError::Denied`) end
    /// the loop with `NodeFailure::ToolDenied`. `tool_name` is the
    /// declared name; `reason` is human detail, `reason_code` the stable one.
    ToolDenied {
        run_id: String,
        node_id: String,
        tool_name: String,
        reason: String,
        reason_code: ToolDenialCode,
        terminal: bool,
    },
    /// Emitted when a node's wall-clock budget (its timeout)
    /// elapsed before the executor returned. Paired with the
    /// matching `NodeFinished { failure: Some(NodeFailure::TimedOut)
    /// }` so downstream tools can surface the limit and the actual
    /// elapsed time. `limit_secs` echoes the declared budget;
    /// `elapsed_ms` is the measured wall-clock time to cancellation.
    NodeTimedOut {
        run_id: String,
        node_id: String,
        limit_secs: u64,
        elapsed_ms: u64,
    },
    /// Emitted before spawning an MCP server declared in
    /// `Pipeline.mcp_servers`. `transport` is `"stdio"` or `"http"`.
    McpServerStarting {
        run_id: String,
        server: String,
        transport: String,
    },
    /// Emitted after MCP `initialize` + `tools/list` complete.
    /// `tool_count` is the number of tools the server advertised.
    McpServerHandshaked {
        run_id: String,
        server: String,
        tool_count: u32,
    },
    /// Emitted immediately before a `tools/call` is issued. `input_excerpt`
    /// is the JSON arguments, redacted and head-truncated to the runner's
    /// `max_output_bytes` cap.
    McpToolCallSent {
        run_id: String,
        node_id: String,
        server: String,
        tool: String,
        call_id: String,
        input_excerpt: String,
    },
    /// Emitted immediately after a `tools/call` returns. `ok` discriminates
    /// MCP-protocol-reported tool errors from successes. `output_excerpt`
    /// is the content, redacted and head-truncated.
    McpToolCallCompleted {
        run_id: String,
        node_id: String,
        server: String,
        tool: String,
        call_id: String,
        ok: bool,
        output_excerpt: String,
    },
    /// Emitted before initiating a clean shutdown at run end.
    McpServerShuttingDown { run_id: String, server: String },
    /// Emitted after a clean shutdown completed (exit status on stdio,
    /// connection close on http).
    McpServerExited { run_id: String, server: String },
    /// Emitted when the server crashed mid-run. The owning agent
    /// terminates with a tool-call failure.
    McpServerCrashed {
        run_id: String,
        server: String,
        reason: String,
    },
    /// Emitted when a shell calls produced more bytes on
    /// `stdout` or `stderr` than the runner's
    /// `max_node_output_bytes` cap allows. The captured payload is
    /// head-truncated to the cap and the child continues running so it
    /// does not block on a full PIPE buffer; this envelope records
    /// that the captured stream is incomplete. `stream` is `"stdout"`
    /// or `"stderr"`. `total_bytes` reports the number of bytes the
    /// child wrote before exiting, the retained prefix included (so an
    /// observer sees how badly the cap was exceeded). `cap_bytes`
    /// echoes the runner's cap so a single envelope tells the full
    /// story without cross-referencing the run config. Added in
    /// `schema_version: 3`; `captured_bytes` was renamed to
    /// `total_bytes` in `schema_version: 4`.
    NodeOutputTruncated {
        run_id: String,
        node_id: String,
        /// Always `"cmd"` today, since only commands capture subprocess
        /// output; matches `node_kind` on the call's other envelopes.
        node_kind: String,
        /// `"stdout"` or `"stderr"`.
        stream: String,
        /// Total bytes the child wrote on this stream before exiting.
        /// Always `>= cap_bytes` when this event fires.
        total_bytes: u64,
        /// The cap that fired. Echoes
        /// `RunnerConfig.max_node_output_bytes` at the time of the
        /// run so a downstream tool can render the breach without
        /// re-reading the run config.
        cap_bytes: u64,
    },
    /// Emitted when an agent's conversation history went over
    /// `max_message_history_bytes` and the oldest turns were removed.
    /// `strategy` echoes the policy's `on_history_overflow`
    /// (`"truncate"` or `"summarize"`). With `"summarize"`, the
    /// summary call's own `llm_request_started` / `llm_response_received`
    /// pair comes just before this envelope, and `bytes_after` includes
    /// the summary. Sizes are the loop's byte estimate of the history,
    /// not provider tokens.
    HistoryCompacted {
        run_id: String,
        node_id: String,
        strategy: String,
        /// Messages removed from the history, a summary they were
        /// folded into not subtracted.
        evicted_messages: u64,
        bytes_before: u64,
        bytes_after: u64,
        /// The `max_message_history_bytes` that fired.
        cap_bytes: u64,
    },
}

/// The `node_id` (or `parent_node_id`) field of an event, borrowed the way
/// `$event` is; shared so the read and write accessors cannot drift.
macro_rules! node_id_field {
    ($event:expr) => {
        match $event {
            Self::NodeStarted { node_id, .. }
            | Self::NodeFinished { node_id, .. }
            | Self::AgentIterationStarted { node_id, .. }
            | Self::ToolCallRecorded { node_id, .. }
            | Self::LlmRequestStarted { node_id, .. }
            | Self::LlmResponseReceived { node_id, .. }
            | Self::LlmRequestFailed { node_id, .. }
            | Self::ToolDenied { node_id, .. }
            | Self::NodeTimedOut { node_id, .. }
            | Self::McpToolCallSent { node_id, .. }
            | Self::McpToolCallCompleted { node_id, .. }
            | Self::NodeOutputTruncated { node_id, .. }
            | Self::HistoryCompacted { node_id, .. }
            | Self::WorktreeCreated { node_id, .. }
            | Self::MergeStep { node_id, .. } => Some(node_id),
            Self::SubagentStarted { parent_node_id, .. }
            | Self::SubagentCompleted { parent_node_id, .. }
            | Self::SubagentFailed { parent_node_id, .. }
            | Self::SubagentDepthExceeded { parent_node_id, .. } => Some(parent_node_id),
            _ => None,
        }
    };
}

impl Event {
    /// The node an event belongs to; `None` for run-level events (run
    /// start and end, MCP server lifecycle). A subagent's events name the
    /// node of the call that dispatched it.
    #[must_use]
    pub fn node_id(&self) -> Option<&str> {
        node_id_field!(self).map(String::as_str)
    }

    /// Mutable access to the field [`Event::node_id`] reads.
    #[cfg(feature = "script")]
    pub(crate) fn node_id_mut(&mut self) -> Option<&mut String> {
        node_id_field!(self)
    }
}
