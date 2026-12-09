// Generated from schemas/events.schema.json by scripts/generate_event_types.py.
// Do not edit by hand; regenerate after changing the Rust `Event` enum.
import type { JsonValue } from "./protocol.js";

/**
 * Which budget dimension the agent exhausted. Carried on
 * `NodeFailure::BudgetExceeded` so downstream alerting can distinguish
 * a token-count breach from a tool-call-count breach.
 */
export type BudgetKind =
  | "tokens"
  | "tool_calls"
  | "cost"
  | "agent_calls"
  | "cmd_calls"
  | "wall_clock"
  | "worktrees";

/**
 * Requested reasoning effort, in increasing order. Each provider maps it
 * onto the settings the configured model supports.
 */
export type Effort =
  | "NONE"
  | "LOW"
  | "MEDIUM"
  | "HIGH"
  | "XHIGH"
  | "MAX";

/** How one queued branch fared in a `ctx.merge` call. */
export type MergeStatus =
  | "merged"
  | "conflict"
  | "verify_failed";

/**
 * Why a tool call was refused, serialized as the `reason_code` string on
 * `Event::ToolDenied` and `NodeFailure::ToolDenied`. Unlike the human
 * `reason`, these names are a stable API. For `EffectDisallowed` the
 * `reason` names the flag exactly: `allow_mutations=false`,
 * `allow_network=false` or `allow_context_writes=false`.
 */
export type ToolDenialCode =
  | "not_listed"
  | "effect_disallowed"
  | "domain_blocked"
  | "domain_not_allowed"
  | "scheme_not_permitted"
  | "blocked_address"
  | "dns_failed"
  | "outside_roots"
  | "read_only_root"
  | "invalid_path"
  | "symlink"
  | "no_roots"
  | "sandbox_unavailable"
  | "subagent_root_escape";

/** The effort a request asked for and the level the transport sends for it. */
export interface EffortResolution {
  /** The agent's configured effort. */
  readonly requested: Effort;
  /**
   * The level the transport selected for this model (`"none"`, `"minimal"`, `"low"`,
   * `"medium"`, `"high"`, `"xhigh"` or `"max"`); `None` leaves the endpoint default.
   */
  readonly resolved: string | null;
}

/**
 * HTTP 401/403 or pre-flight `RequiresApiKey` / `NoAuthData`.
 * Provider name is not duplicated here — the parent event
 * already carries it.
 */
export interface LlmFailureAuthFailed {
  readonly kind: "auth_failed";
}

/** HTTP 429. Callers may want to retry; v0.1 does not retry. */
export interface LlmFailureRateLimited {
  readonly kind: "rate_limited";
}

/** HTTP 404 on the chat endpoint. Usually a model-name typo. */
export interface LlmFailureModelNotFound {
  readonly kind: "model_not_found";
}

/**
 * Any other HTTP failure. `body_excerpt` is bounded by the
 * engine's `max_output_bytes` (the same cap that bounds shell
 * stderr tails) so a verbose provider error does not flood the
 * event log.
 */
export interface LlmFailureApiError {
  readonly kind: "api_error";
  readonly body_excerpt: string;
  readonly status: number;
}

/** Network/timeout/transport problem from the underlying client. */
export interface LlmFailureTransport {
  readonly kind: "transport";
  readonly error: string;
}

/** Pre-flight misconfiguration caught before any network call. */
export interface LlmFailureConfigError {
  readonly kind: "config_error";
  readonly message: string;
}

/** Provider returned a payload the adapter could not parse. */
export interface LlmFailureParseError {
  readonly kind: "parse_error";
  readonly message: string;
}

/**
 * Catch-all for legacy `LlmError` variants (`Rejected`,
 * `NotImplemented`) and any future `#[non_exhaustive]` additions
 * that have not yet earned a typed wire variant. Carries the
 * rendered error chain so the cause is not lost.
 */
export interface LlmFailureOther {
  readonly kind: "other";
  readonly message: string;
}

/**
 * No `NodeExecutor` was registered for the node's kind. A
 * configuration mismatch in the embedder's registry — never a
 * child-process or transport problem.
 * The field is `node_kind` (not `kind`) because `kind` is the
 * serde tag discriminator on this enum.
 */
export interface NodeFailureNoExecutorRegistered {
  readonly kind: "no_executor_registered";
  readonly node_kind: string;
}

/**
 * The executor returned `Err`. Covers process-spawn failures,
 * transport errors, and any other pre-output failure path the
 * executor surfaces. The error chain is rendered with `{:#}`.
 */
export interface NodeFailureExecutorError {
  readonly kind: "executor_error";
  readonly error: string;
}

/**
 * The executor returned `Ok`, but its payload signaled failure
 * (today, only shell with non-zero `exit_code`). `stderr_tail`
 * preserves the trailing window of captured stderr bounded by
 * `RunnerConfig.max_output_bytes`; a command call resolves in the
 * script with the unbounded `stderr`.
 *
 * On Unix, a process killed by a signal reports
 * `signal = Some(n)` (the signal number, e.g. `9` for SIGKILL,
 * `15` for SIGTERM) and `exit_code = None`. A normal non-zero
 * exit reports `exit_code = Some(n)` and `signal = None`. On
 * non-Unix targets `signal` is always `None`. The field was
 * added in `schema_version: 2`; older readers that don't know
 * about it can still match on `exit_code`.
 */
export interface NodeFailureNodePayloadFailure {
  readonly kind: "node_payload_failure";
  readonly exit_code: number | null;
  readonly signal: number | null;
  readonly stderr_tail: string | null;
}

/**
 * The agent exhausted `max_iterations` without reaching a `stop`
 * finish reason. The final LLM call returned a tool-call turn and
 * the loop could not continue. Emitted for
 * `AgentError::IterationLimitExceeded`.
 */
export interface NodeFailureIterationLimitExceeded {
  readonly kind: "iteration_limit_exceeded";
  readonly max_iterations: number;
}

/**
 * A running budget (`max_total_tokens` or `max_tool_calls`) was
 * exceeded. `budget_kind` discriminates which dimension breached.
 * The field is `budget_kind` (not `kind`) because `kind` is the
 * serde tag discriminator on this enum, mirroring the
 * `NoExecutorRegistered { node_kind }` convention above. Emitted for
 * `AgentError::BudgetExceeded`.
 */
export interface NodeFailureBudgetExceeded {
  readonly kind: "budget_exceeded";
  readonly budget_kind: BudgetKind;
}

/**
 * A tool refusal ended the agent loop: a tool missing from
 * `allowed_tools`, or a handler's terminal `ToolError::Denied` (path
 * jail, Bash `cwd` without roots, sandbox start, `WebFetch` URL check).
 * Effect and domain denials stay non-terminal and only appear as
 * `Event::ToolDenied`. `tool_name` is the declared name; `reason` is
 * redacted and head-truncated to the node output cap.
 */
export interface NodeFailureToolDenied {
  readonly kind: "tool_denied";
  readonly reason: string;
  readonly reason_code: ToolDenialCode;
  readonly tool_name: string;
}

/**
 * The agent's `output_schema` correction budget ran out without a
 * valid `Respond` call. `errors` are the last attempt's violations,
 * redacted and bounded. Emitted for `AgentError::OutputSchemaViolation`.
 */
export interface NodeFailureOutputSchemaViolation {
  readonly kind: "output_schema_violation";
  readonly errors: readonly string[];
}

/** Local privacy rules refused the requested operation. */
export interface NodeFailurePrivacyBlocked {
  readonly kind: "privacy_blocked";
}

/** The protected provider request could not fit its context window. */
export interface NodeFailureContextOverflow {
  readonly kind: "context_overflow";
  readonly reason: string;
}

/**
 * The node did not return before its timeout elapsed.
 * `limit_secs` echoes the declared budget; the preceding
 * `Event::NodeTimedOut` envelope carries the measured `elapsed_ms`.
 * A shell node also reports the tail of the stderr it wrote before
 * it was killed, bounded and redacted like `NodePayloadFailure`.
 */
export interface NodeFailureTimedOut {
  readonly kind: "timed_out";
  readonly limit_secs: number;
  readonly stderr_tail?: string | null;
}

/**
 * The call was still in flight when its run ended (budget breach,
 * uncaught throw, interrupt), so it was aborted. `reason` says why the
 * run ended.
 */
export interface NodeFailureCancelled {
  readonly kind: "cancelled";
  readonly reason: string;
}

/** Provider-reported token counts for cache telemetry. An absent count is unknown. */
export interface ReportedUsage {
  /** Input tokens served from the provider cache. */
  readonly cache_read_tokens: number | null;
  /** Input tokens written to the provider cache. */
  readonly cache_write_tokens: number | null;
  /** Logical input tokens, including cache reads and writes when reported separately. */
  readonly input_tokens: number | null;
  /** Output tokens reported by the provider. */
  readonly output_tokens: number | null;
}

/**
 * `run()` threw, or returned a rejected promise. `stack_tail` is the
 * last lines of the JS stack.
 */
export interface RunFailureException {
  readonly kind: "exception";
  readonly message: string;
  readonly stack_tail: string;
}

/**
 * A run-level `budget` limit was crossed; in-flight calls were aborted.
 * `budget_kind` follows the `NodeFailure::BudgetExceeded` convention.
 */
export interface RunFailureBudgetExceeded {
  readonly kind: "budget_exceeded";
  readonly budget_kind: BudgetKind;
}

/** `run()` resolved to a value that is not JSON-serializable. */
export interface RunFailureInvalidOutput {
  readonly kind: "invalid_output";
  readonly reason: string;
}

/** The script hit the VM's heap limit. */
export interface RunFailureMemoryLimit {
  readonly kind: "memory_limit";
  readonly limit_bytes: number;
}

/** The VM or the host failed for a reason that is not the script's fault. */
export interface RunFailureInternal {
  readonly kind: "internal";
  readonly message: string;
}

/**
 * A replayed run asked for a call its recording does not hold, or
 * holds with a different request.
 */
export interface RunFailureReplayMiss {
  readonly kind: "replay_miss";
  readonly node_id: string;
  readonly reason: string;
}

/** An MCP server failed to start or handshake, so `run()` never ran. */
export interface RunFailureMcpServerFailed {
  readonly kind: "mcp_server_failed";
  readonly reason: string;
  readonly server: string;
}

/** Token and cost totals of a whole run, as `RunFinished` reports them. */
export interface RunUsage {
  /**
   * Part of `input_tokens` served from a provider cache; absent when none
   * was reported or `pii` is set anywhere in the run.
   */
  readonly cache_read_tokens?: number | null;
  /** Part of `input_tokens` written to a provider cache; absent like `cache_read_tokens`. */
  readonly cache_write_tokens?: number | null;
  /** Spend in USD; absent when no priced agent spent anything. */
  readonly cost_usd?: number | null;
  /** Prompt tokens across every agent call, subagents included. */
  readonly input_tokens: number;
  /** Completion tokens across every agent call, subagents included. */
  readonly output_tokens: number;
  /** Tokens charged to the run's token budget. */
  readonly total_tokens: number;
}

/** Token counts for one LLM call. */
export interface Usage {
  /** Part of `input_tokens` served from the provider cache, when reported. */
  readonly cache_read_tokens?: number | null;
  /**
   * Part of `cache_write_tokens` written with the one-hour TTL, when the
   * provider reports the split.
   */
  readonly cache_write_1h_tokens?: number | null;
  /** Part of `input_tokens` written to the provider cache, when reported. */
  readonly cache_write_tokens?: number | null;
  /** Tokens in the request. Reads the pre-3.0 name `prompt_tokens` so old tapes replay. */
  readonly input_tokens: number;
  /** Tokens in the reply. Reads the pre-3.0 name `completion_tokens`. */
  readonly output_tokens: number;
  /** Sum charged against the token budget. */
  readonly total_tokens: number;
}

/**
 * Why an LLM transport call failed. Carried on
 * `Event::LlmRequestFailed` so downstream alerting can branch on
 * failure class (auth, rate-limit, model-not-found, …) without
 * regex-matching the human-readable error chain on
 * `NodeFailure::ExecutorError`. Mirrors the typed variants of
 * `crate::error::LlmError`; new error kinds get matching variants
 * here, with `Other` as the catch-all so non-matching inputs degrade
 * to a string rather than disappearing.
 */
export type LlmFailure =
  | LlmFailureAuthFailed
  | LlmFailureRateLimited
  | LlmFailureModelNotFound
  | LlmFailureApiError
  | LlmFailureTransport
  | LlmFailureConfigError
  | LlmFailureParseError
  | LlmFailureOther;

/**
 * Why a node finished with `ok: false`. Carried on
 * `Event::NodeFinished` so downstream consumers see the cause without
 * reconstructing it from stderr or `tracing` JSON. Agent strictness
 * terminations (`IterationLimitExceeded`, `BudgetExceeded`, `ToolDenied`)
 * get typed variants; every other agent error is an `ExecutorError`.
 */
export type NodeFailure =
  | NodeFailureNoExecutorRegistered
  | NodeFailureExecutorError
  | NodeFailureNodePayloadFailure
  | NodeFailureIterationLimitExceeded
  | NodeFailureBudgetExceeded
  | NodeFailureToolDenied
  | NodeFailureOutputSchemaViolation
  | NodeFailurePrivacyBlocked
  | NodeFailureContextOverflow
  | NodeFailureTimedOut
  | NodeFailureCancelled;

/**
 * Why a JS run finished with `ok: false`. Carried on `Event::RunFinished`
 * so a reader of the last line sees the cause without the node events.
 * Free-text fields are redacted and bounded.
 */
export type RunFailure =
  | RunFailureException
  | RunFailureBudgetExceeded
  | RunFailureInvalidOutput
  | RunFailureMemoryLimit
  | RunFailureInternal
  | RunFailureReplayMiss
  | RunFailureMcpServerFailed;

/**
 * Emitted once, before `run()` starts. `orno_version` is the version of
 * the orno-core library that ran the pipeline.
 */
export interface RunStartedEvent {
  readonly type: "run_started";
  readonly orno_version: string;
  readonly run_id: string;
}

/**
 * Emitted when a host call (`ctx.agent`, `ctx.cmd`, `ctx.worktree.create`,
 * `ctx.merge`) starts.
 */
export interface NodeStartedEvent {
  readonly type: "node_started";
  readonly label?: string | null;
  readonly node_id: string;
  /**
   * `"agent"`, `"cmd"`, `"worktree"` or `"merge"`. Lets downstream consumers filter on kind
   * without re-reading the pipeline.
   */
  readonly node_kind: string;
  readonly phase?: string | null;
  readonly run_id: string;
}

/** Emitted when a host call settles, successfully or not. */
export interface NodeFinishedEvent {
  readonly type: "node_finished";
  /**
   * Populated only when `ok: false`; encodes *why* the node
   * failed so downstream tools (UIs, CI annotations, log
   * pipelines) can surface a cause without parsing stderr.
   * On `ok: true` this is `None` and serialized as `null`.
   * `#[non_exhaustive]` on `NodeFailure` lets new variants
   * land non-breakingly.
   */
  readonly failure: NodeFailure | null;
  readonly label?: string | null;
  readonly node_id: string;
  /** `"agent"`, `"cmd"`, `"worktree"` or `"merge"`. */
  readonly node_kind: string;
  readonly ok: boolean;
  readonly phase?: string | null;
  readonly run_id: string;
}

/**
 * Emitted at the start of each agent iteration before the LLM
 * transport is called. `iteration` is 0-based so a single-shot
 * agent emits `iteration: 0`.
 */
export interface AgentIterationStartedEvent {
  readonly type: "agent_iteration_started";
  readonly iteration: number;
  readonly node_id: string;
  /**
   * Always `"agent"` today (only agent calls drive a
   * `LoopAgent` iteration). Carried for symmetry with
   * `NodeStarted` / `NodeFinished` and to keep filters
   * uniform across the per-node and per-iteration envelopes.
   * Added in `schema_version: 2`.
   */
  readonly node_kind: string;
  readonly run_id: string;
}

/**
 * Emitted after each successful or denied tool call within an
 * agent iteration. `input_excerpt` and `output_excerpt` are
 * redacted and head-truncated at `body_excerpt_max_bytes` (same
 * cap as `LlmRequestStarted` excerpts). On a denied
 * call the `output_excerpt` carries the denial reason string.
 */
export interface ToolCallRecordedEvent {
  readonly type: "tool_call_recorded";
  readonly call_id: string;
  readonly input_excerpt: string;
  readonly node_id: string;
  readonly output_excerpt: string;
  /** Why the policy gate refused the call; absent when the tool ran. */
  readonly reason_code?: ToolDenialCode | null;
  readonly run_id: string;
  readonly tool_name: string;
}

/**
 * Emitted immediately before the transport is called. Carries
 * provider + model identifiers plus redacted head excerpts of the
 * rendered prompt and optional system prompt. The excerpts are
 * passed through the per-run `Redactor` so rendered `secrets.*`
 * values never reach the wire, and bounded by the runner's
 * `max_output_bytes` so a megabyte-long prompt
 * does not flood the event log — the same cap used for
 * `LlmFailure::ApiError.body_excerpt` and shell stderr tails.
 * `system_excerpt` is `None` when the agent config declared no
 * system prompt, distinct from an empty string.
 */
export interface LlmRequestStartedEvent {
  readonly type: "llm_request_started";
  /**
   * The agent's effort and the level the transport sends for it; absent
   * when the agent sets no effort.
   */
  readonly effort?: EffortResolution | null;
  readonly model: string;
  readonly node_id: string;
  readonly prompt_excerpt: string;
  readonly provider: string;
  readonly run_id: string;
  readonly system_excerpt: string | null;
}

/**
 * Emitted immediately after a successful transport call. Carries
 * the normalized `finish_reason`, token usage, and a redacted
 * head excerpt of the model's response so downstream tools can
 * surface what the model actually produced without folding the
 * unbounded `NodeResponse.output` payload. Excerpt redaction and
 * truncation follow the same rules as `LlmRequestStarted`.
 */
export interface LlmResponseReceivedEvent {
  readonly type: "llm_response_received";
  readonly content_excerpt: string;
  /**
   * Cost of this call in USD; absent when the agent has no `price`
   * or the provider reported no usage.
   */
  readonly cost_usd?: number | null;
  readonly finish_reason: string | null;
  readonly node_id: string;
  /** Separate provider observations, emitted only under opt-in policy. */
  readonly reported_usage?: ReportedUsage | null;
  readonly run_id: string;
  readonly usage: Usage | null;
}

/**
 * Emitted when the transport call returned `Err` — paired with the
 * preceding `LlmRequestStarted` so log pipelines can detect a
 * dangling request without reconstructing it from a downstream
 * `NodeFinished.failure`. Carries a typed `LlmFailure` so
 * alerting can fire on auth or rate-limit classes specifically,
 * not on the generic `ExecutorError` blob.
 */
export interface LlmRequestFailedEvent {
  readonly type: "llm_request_failed";
  readonly failure: LlmFailure;
  readonly model: string;
  readonly node_id: string;
  readonly provider: string;
  readonly run_id: string;
}

/**
 * Emitted after the last call settles. `failed_nodes` echoes the
 * failed calls in the order they finished, so a single tail-line read
 * of the stream summarizes the run's failure footprint. A run can be
 * `ok: true` with a non-empty `failed_nodes`: the script caught those
 * failures. `output` is what `run()` returned and `error` says why a
 * failed run failed.
 */
export interface RunFinishedEvent {
  readonly type: "run_finished";
  /** Why the run failed; absent on success and on interrupt. */
  readonly error?: RunFailure | null;
  readonly failed_nodes: readonly string[];
  /**
   * Paths of worktrees this run created and left in place: all of
   * them when the run failed, or those whose removal failed.
   */
  readonly kept_worktrees?: readonly string[];
  readonly ok: boolean;
  /**
   * JSON of the value `run()` resolved to; absent when it resolved to
   * `undefined` or `null`, or the run failed.
   */
  readonly output?: JsonValue;
  readonly run_id: string;
  /** Token and cost totals of every agent call, on failed runs too. */
  readonly usage: RunUsage;
}

/**
 * Emitted by a `ctx.worktree.create` call once git has made the
 * worktree. `path` is absolute; `base_sha` is the commit `base`
 * resolved to, so a later move of `base` changes nothing.
 */
export interface WorktreeCreatedEvent {
  readonly type: "worktree_created";
  readonly base: string;
  readonly base_sha: string;
  readonly branch: string;
  readonly name: string;
  readonly node_id: string;
  readonly path: string;
  readonly run_id: string;
}

/**
 * Emitted by a `ctx.merge` call once per queued branch, as that branch
 * settles. `sha` is the head of `into` after a merged branch;
 * `stderr_tail` is git's or the verify command's output for a branch
 * that did not merge.
 */
export interface MergeStepEvent {
  readonly type: "merge_step";
  readonly branch: string;
  readonly into: string;
  readonly node_id: string;
  readonly run_id: string;
  readonly sha?: string | null;
  readonly status: MergeStatus;
  readonly stderr_tail?: string | null;
}

/**
 * Emitted at the start of a subagent dispatch, before the child
 * `LoopAgent::run` is entered. `parent_node_id` is the
 * call the caller is bound to; the child inherits it for its
 * own event stream so a consumer filtering by `node_id` sees every
 * turn the tree produced. `depth` is the child's depth
 * (`caller_depth + 1`).
 */
export interface SubagentStartedEvent {
  readonly type: "subagent_started";
  readonly child_agent: string;
  readonly depth: number;
  readonly parent_node_id: string;
  readonly run_id: string;
}

/**
 * Emitted when a subagent dispatch returned successfully. Carries
 * the child's final iteration count and cumulative token usage so
 * the parent's audit trail records what the child loop cost
 * without folding the child's `AgentOutput` into the wire format.
 */
export interface SubagentCompletedEvent {
  readonly type: "subagent_completed";
  readonly child_agent: string;
  readonly depth: number;
  readonly iterations: number;
  readonly parent_node_id: string;
  readonly run_id: string;
  readonly total_tokens: number;
}

/**
 * Emitted when a subagent dispatch returned `AgentError`. The error
 * is rendered with the full `Display` chain (`{:#}`) so downstream
 * consumers see the cause without a follow-up query. The parent
 * loop still feeds the failure back to its LLM as a denial-style
 * `ToolResult` string under the effects strictness dimension; this event records the
 * structured observability trail for the failure itself.
 */
export interface SubagentFailedEvent {
  readonly type: "subagent_failed";
  readonly child_agent: string;
  readonly depth: number;
  readonly error: string;
  readonly parent_node_id: string;
  readonly run_id: string;
}

/**
 * Emitted when the parent agent attempted a subagent dispatch while its
 * `AgentPolicy.max_subagent_depth` (remaining levels) is 0. The child is never
 * entered; the parent's loop receives a denial-style `ToolResult`
 * string and continues.
 */
export interface SubagentDepthExceededEvent {
  readonly type: "subagent_depth_exceeded";
  readonly attempted_child_agent: string;
  readonly depth_attempted: number;
  readonly max_depth: number;
  readonly parent_node_id: string;
  readonly run_id: string;
}

/**
 * Emitted once for every refused tool call. Policy-gate denials
 * (effect flags, domain lists) are non-terminal: the denial string
 * goes back to the model and a `ToolCallRecorded` carries it too.
 * Terminal refusals (unlisted tool, handler `ToolError::Denied`) end
 * the loop with `NodeFailure::ToolDenied`. `tool_name` is the
 * declared name; `reason` is human detail, `reason_code` the stable one.
 */
export interface ToolDeniedEvent {
  readonly type: "tool_denied";
  readonly node_id: string;
  readonly reason: string;
  readonly reason_code: ToolDenialCode;
  readonly run_id: string;
  readonly terminal: boolean;
  readonly tool_name: string;
}

/**
 * Emitted when a node's wall-clock budget (its timeout)
 * elapsed before the executor returned. Paired with the
 * matching `NodeFinished { failure: Some(NodeFailure::TimedOut)
 * }` so downstream tools can surface the limit and the actual
 * elapsed time. `limit_secs` echoes the declared budget;
 * `elapsed_ms` is the measured wall-clock time to cancellation.
 */
export interface NodeTimedOutEvent {
  readonly type: "node_timed_out";
  readonly elapsed_ms: number;
  readonly limit_secs: number;
  readonly node_id: string;
  readonly run_id: string;
}

/**
 * Emitted before spawning an MCP server declared in
 * `Pipeline.mcp_servers`. `transport` is `"stdio"` or `"http"`.
 */
export interface McpServerStartingEvent {
  readonly type: "mcp_server_starting";
  readonly run_id: string;
  readonly server: string;
  readonly transport: string;
}

/**
 * Emitted after MCP `initialize` + `tools/list` complete.
 * `tool_count` is the number of tools the server advertised.
 */
export interface McpServerHandshakedEvent {
  readonly type: "mcp_server_handshaked";
  readonly run_id: string;
  readonly server: string;
  readonly tool_count: number;
}

/**
 * Emitted immediately before a `tools/call` is issued. `input_excerpt`
 * is the JSON arguments, redacted and head-truncated to the runner's
 * `max_output_bytes` cap.
 */
export interface McpToolCallSentEvent {
  readonly type: "mcp_tool_call_sent";
  readonly call_id: string;
  readonly input_excerpt: string;
  readonly node_id: string;
  readonly run_id: string;
  readonly server: string;
  readonly tool: string;
}

/**
 * Emitted immediately after a `tools/call` returns. `ok` discriminates
 * MCP-protocol-reported tool errors from successes. `output_excerpt`
 * is the content, redacted and head-truncated.
 */
export interface McpToolCallCompletedEvent {
  readonly type: "mcp_tool_call_completed";
  readonly call_id: string;
  readonly node_id: string;
  readonly ok: boolean;
  readonly output_excerpt: string;
  readonly run_id: string;
  readonly server: string;
  readonly tool: string;
}

/** Emitted before initiating a clean shutdown at run end. */
export interface McpServerShuttingDownEvent {
  readonly type: "mcp_server_shutting_down";
  readonly run_id: string;
  readonly server: string;
}

/**
 * Emitted after a clean shutdown completed (exit status on stdio,
 * connection close on http).
 */
export interface McpServerExitedEvent {
  readonly type: "mcp_server_exited";
  readonly run_id: string;
  readonly server: string;
}

/**
 * Emitted when the server crashed mid-run. The owning agent
 * terminates with a tool-call failure.
 */
export interface McpServerCrashedEvent {
  readonly type: "mcp_server_crashed";
  readonly reason: string;
  readonly run_id: string;
  readonly server: string;
}

/**
 * Emitted when a shell calls produced more bytes on
 * `stdout` or `stderr` than the runner's
 * `max_node_output_bytes` cap allows. The captured payload is
 * head-truncated to the cap and the child continues running so it
 * does not block on a full PIPE buffer; this envelope records
 * that the captured stream is incomplete. `stream` is `"stdout"`
 * or `"stderr"`. `total_bytes` reports the number of bytes the
 * child wrote before exiting, the retained prefix included (so an
 * observer sees how badly the cap was exceeded). `cap_bytes`
 * echoes the runner's cap so a single envelope tells the full
 * story without cross-referencing the run config. Added in
 * `schema_version: 3`; `captured_bytes` was renamed to
 * `total_bytes` in `schema_version: 4`.
 */
export interface NodeOutputTruncatedEvent {
  readonly type: "node_output_truncated";
  /**
   * The cap that fired. Echoes
   * `RunnerConfig.max_node_output_bytes` at the time of the
   * run so a downstream tool can render the breach without
   * re-reading the run config.
   */
  readonly cap_bytes: number;
  readonly node_id: string;
  /**
   * Always `"cmd"` today, since only commands capture subprocess
   * output; matches `node_kind` on the call's other envelopes.
   */
  readonly node_kind: string;
  readonly run_id: string;
  /** `"stdout"` or `"stderr"`. */
  readonly stream: string;
  /**
   * Total bytes the child wrote on this stream before exiting.
   * Always `>= cap_bytes` when this event fires.
   */
  readonly total_bytes: number;
}

/**
 * Emitted when an agent's conversation history went over
 * `max_message_history_bytes` and the oldest turns were removed.
 * `strategy` echoes the policy's `on_history_overflow`
 * (`"truncate"` or `"summarize"`). With `"summarize"`, the
 * summary call's own `llm_request_started` / `llm_response_received`
 * pair comes just before this envelope, and `bytes_after` includes
 * the summary. Sizes are the loop's byte estimate of the history,
 * not provider tokens.
 */
export interface HistoryCompactedEvent {
  readonly type: "history_compacted";
  readonly bytes_after: number;
  readonly bytes_before: number;
  /** The `max_message_history_bytes` that fired. */
  readonly cap_bytes: number;
  /**
   * Messages removed from the history, a summary they were
   * folded into not subtracted.
   */
  readonly evicted_messages: number;
  readonly node_id: string;
  readonly run_id: string;
  readonly strategy: string;
}

/** Every event type this SDK version knows. */
export type KnownEvent =
  | RunStartedEvent
  | NodeStartedEvent
  | NodeFinishedEvent
  | AgentIterationStartedEvent
  | ToolCallRecordedEvent
  | LlmRequestStartedEvent
  | LlmResponseReceivedEvent
  | LlmRequestFailedEvent
  | RunFinishedEvent
  | WorktreeCreatedEvent
  | MergeStepEvent
  | SubagentStartedEvent
  | SubagentCompletedEvent
  | SubagentFailedEvent
  | SubagentDepthExceededEvent
  | ToolDeniedEvent
  | NodeTimedOutEvent
  | McpServerStartingEvent
  | McpServerHandshakedEvent
  | McpToolCallSentEvent
  | McpToolCallCompletedEvent
  | McpServerShuttingDownEvent
  | McpServerExitedEvent
  | McpServerCrashedEvent
  | NodeOutputTruncatedEvent
  | HistoryCompactedEvent;

export type EventType = KnownEvent["type"];

/** Every `type` in {@link KnownEvent}, for runtime checks. */
export const EVENT_TYPES: readonly EventType[] = [
  "run_started",
  "node_started",
  "node_finished",
  "agent_iteration_started",
  "tool_call_recorded",
  "llm_request_started",
  "llm_response_received",
  "llm_request_failed",
  "run_finished",
  "worktree_created",
  "merge_step",
  "subagent_started",
  "subagent_completed",
  "subagent_failed",
  "subagent_depth_exceeded",
  "tool_denied",
  "node_timed_out",
  "mcp_server_starting",
  "mcp_server_handshaked",
  "mcp_tool_call_sent",
  "mcp_tool_call_completed",
  "mcp_server_shutting_down",
  "mcp_server_exited",
  "mcp_server_crashed",
  "node_output_truncated",
  "history_compacted",
];

/** Narrow an envelope's open `event` to the generated type for `type`. */
export function isEvent<T extends EventType>(
  event: { readonly type: string }, type: T,
): event is Extract<KnownEvent, { readonly type: T }> {
  return event.type === type;
}
