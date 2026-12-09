"""Generated from schemas/events.schema.json by scripts/generate_event_types.py.

Do not edit by hand; regenerate after changing the Rust `Event` enum.
"""

from collections.abc import Mapping
from typing import (
    TYPE_CHECKING,
    Literal,
    NotRequired,
    TypeAlias,
    TypedDict,
    TypeGuard,
    overload,
)

if TYPE_CHECKING:
    from ._types import JsonValue

__all__ = [
    "AgentIterationStartedEvent",
    "BudgetKind",
    "Effort",
    "EffortResolution",
    "EventType",
    "HistoryCompactedEvent",
    "KnownEvent",
    "LlmFailure",
    "LlmFailureApiError",
    "LlmFailureAuthFailed",
    "LlmFailureConfigError",
    "LlmFailureModelNotFound",
    "LlmFailureOther",
    "LlmFailureParseError",
    "LlmFailureRateLimited",
    "LlmFailureTransport",
    "LlmRequestFailedEvent",
    "LlmRequestStartedEvent",
    "LlmResponseReceivedEvent",
    "McpServerCrashedEvent",
    "McpServerExitedEvent",
    "McpServerHandshakedEvent",
    "McpServerShuttingDownEvent",
    "McpServerStartingEvent",
    "McpToolCallCompletedEvent",
    "McpToolCallSentEvent",
    "MergeStatus",
    "MergeStepEvent",
    "NodeFailure",
    "NodeFailureBudgetExceeded",
    "NodeFailureCancelled",
    "NodeFailureContextOverflow",
    "NodeFailureExecutorError",
    "NodeFailureIterationLimitExceeded",
    "NodeFailureNoExecutorRegistered",
    "NodeFailureNodePayloadFailure",
    "NodeFailureOutputSchemaViolation",
    "NodeFailurePrivacyBlocked",
    "NodeFailureTimedOut",
    "NodeFailureToolDenied",
    "NodeFinishedEvent",
    "NodeOutputTruncatedEvent",
    "NodeStartedEvent",
    "NodeTimedOutEvent",
    "ReportedUsage",
    "RunFailure",
    "RunFailureBudgetExceeded",
    "RunFailureException",
    "RunFailureInternal",
    "RunFailureInvalidOutput",
    "RunFailureMcpServerFailed",
    "RunFailureMemoryLimit",
    "RunFailureReplayMiss",
    "RunFinishedEvent",
    "RunStartedEvent",
    "RunUsage",
    "SubagentCompletedEvent",
    "SubagentDepthExceededEvent",
    "SubagentFailedEvent",
    "SubagentStartedEvent",
    "ToolCallRecordedEvent",
    "ToolDenialCode",
    "ToolDeniedEvent",
    "Usage",
    "WorktreeCreatedEvent",
    "is_event",
]


BudgetKind: TypeAlias = Literal[
    "tokens",
    "tool_calls",
    "cost",
    "agent_calls",
    "cmd_calls",
    "wall_clock",
    "worktrees",
]


MergeStatus: TypeAlias = Literal["merged", "conflict", "verify_failed"]


ToolDenialCode: TypeAlias = Literal[
    "not_listed",
    "effect_disallowed",
    "domain_blocked",
    "domain_not_allowed",
    "scheme_not_permitted",
    "blocked_address",
    "dns_failed",
    "outside_roots",
    "invalid_path",
    "symlink",
    "no_roots",
    "sandbox_unavailable",
    "subagent_root_escape",
]


class Effort(TypedDict):
    """Requested reasoning effort, in increasing order. Each provider maps it
    onto the settings the configured model supports.
    """

    pass


class EffortResolution(TypedDict):
    """The effort a request asked for and the level the transport sends for it."""

    requested: Effort
    resolved: str | None


class LlmFailureAuthFailed(TypedDict):
    """HTTP 401/403 or pre-flight `RequiresApiKey` / `NoAuthData`.
    Provider name is not duplicated here — the parent event
    already carries it.
    """

    kind: Literal["auth_failed"]


class LlmFailureRateLimited(TypedDict):
    """HTTP 429. Callers may want to retry; v0.1 does not retry."""

    kind: Literal["rate_limited"]


class LlmFailureModelNotFound(TypedDict):
    """HTTP 404 on the chat endpoint. Usually a model-name typo."""

    kind: Literal["model_not_found"]


class LlmFailureApiError(TypedDict):
    """Any other HTTP failure. `body_excerpt` is bounded by the
    engine's `max_output_bytes` (the same cap that bounds shell
    stderr tails) so a verbose provider error does not flood the
    event log.
    """

    kind: Literal["api_error"]
    body_excerpt: str
    status: int


class LlmFailureTransport(TypedDict):
    """Network/timeout/transport problem from the underlying client."""

    kind: Literal["transport"]
    error: str


class LlmFailureConfigError(TypedDict):
    """Pre-flight misconfiguration caught before any network call."""

    kind: Literal["config_error"]
    message: str


class LlmFailureParseError(TypedDict):
    """Provider returned a payload the adapter could not parse."""

    kind: Literal["parse_error"]
    message: str


class LlmFailureOther(TypedDict):
    """Catch-all for legacy `LlmError` variants (`Rejected`,
    `NotImplemented`) and any future `#[non_exhaustive]` additions
    that have not yet earned a typed wire variant. Carries the
    rendered error chain so the cause is not lost.
    """

    kind: Literal["other"]
    message: str


class NodeFailureNoExecutorRegistered(TypedDict):
    """No `NodeExecutor` was registered for the node's kind. A
    configuration mismatch in the embedder's registry — never a
    child-process or transport problem.
    The field is `node_kind` (not `kind`) because `kind` is the
    serde tag discriminator on this enum.
    """

    kind: Literal["no_executor_registered"]
    node_kind: str


class NodeFailureExecutorError(TypedDict):
    """The executor returned `Err`. Covers process-spawn failures,
    transport errors, and any other pre-output failure path the
    executor surfaces. The error chain is rendered with `{:#}`.
    """

    kind: Literal["executor_error"]
    error: str


class NodeFailureNodePayloadFailure(TypedDict):
    """The executor returned `Ok`, but its payload signaled failure
    (today, only shell with non-zero `exit_code`). `stderr_tail`
    preserves the trailing window of captured stderr bounded by
    `RunnerConfig.max_output_bytes`; a command call resolves in the
    script with the unbounded `stderr`.

    On Unix, a process killed by a signal reports
    `signal = Some(n)` (the signal number, e.g. `9` for SIGKILL,
    `15` for SIGTERM) and `exit_code = None`. A normal non-zero
    exit reports `exit_code = Some(n)` and `signal = None`. On
    non-Unix targets `signal` is always `None`. The field was
    added in `schema_version: 2`; older readers that don't know
    about it can still match on `exit_code`.
    """

    kind: Literal["node_payload_failure"]
    exit_code: int | None
    signal: int | None
    stderr_tail: str | None


class NodeFailureIterationLimitExceeded(TypedDict):
    """The agent exhausted `max_iterations` without reaching a `stop`
    finish reason. The final LLM call returned a tool-call turn and
    the loop could not continue. Emitted for
    `AgentError::IterationLimitExceeded`.
    """

    kind: Literal["iteration_limit_exceeded"]
    max_iterations: int


class NodeFailureBudgetExceeded(TypedDict):
    """A running budget (`max_total_tokens` or `max_tool_calls`) was
    exceeded. `budget_kind` discriminates which dimension breached.
    The field is `budget_kind` (not `kind`) because `kind` is the
    serde tag discriminator on this enum, mirroring the
    `NoExecutorRegistered { node_kind }` convention above. Emitted for
    `AgentError::BudgetExceeded`.
    """

    kind: Literal["budget_exceeded"]
    budget_kind: BudgetKind


class NodeFailureToolDenied(TypedDict):
    """A tool refusal ended the agent loop: a tool missing from
    `allowed_tools`, or a handler's terminal `ToolError::Denied` (path
    jail, Bash `cwd` without roots, sandbox start, `WebFetch` URL check).
    Effect and domain denials stay non-terminal and only appear as
    `Event::ToolDenied`. `tool_name` is the declared name; `reason` is
    redacted and head-truncated to the node output cap.
    """

    kind: Literal["tool_denied"]
    reason: str
    reason_code: ToolDenialCode
    tool_name: str


class NodeFailureOutputSchemaViolation(TypedDict):
    """The agent's `output_schema` correction budget ran out without a
    valid `Respond` call. `errors` are the last attempt's violations,
    redacted and bounded. Emitted for `AgentError::OutputSchemaViolation`.
    """

    kind: Literal["output_schema_violation"]
    errors: list[str]


class NodeFailurePrivacyBlocked(TypedDict):
    """Local privacy rules refused the requested operation."""

    kind: Literal["privacy_blocked"]


class NodeFailureContextOverflow(TypedDict):
    """The protected provider request could not fit its context window."""

    kind: Literal["context_overflow"]
    reason: str


class NodeFailureTimedOut(TypedDict):
    """The node did not return before its timeout elapsed.
    `limit_secs` echoes the declared budget; the preceding
    `Event::NodeTimedOut` envelope carries the measured `elapsed_ms`.
    A shell node also reports the tail of the stderr it wrote before
    it was killed, bounded and redacted like `NodePayloadFailure`.
    """

    kind: Literal["timed_out"]
    limit_secs: int
    stderr_tail: NotRequired[str | None]


class NodeFailureCancelled(TypedDict):
    """The call was still in flight when its run ended (budget breach,
    uncaught throw, interrupt), so it was aborted. `reason` says why the
    run ended.
    """

    kind: Literal["cancelled"]
    reason: str


class ReportedUsage(TypedDict):
    """Provider-reported token counts for cache telemetry. An absent count is unknown."""

    cache_read_tokens: int | None
    cache_write_tokens: int | None
    input_tokens: int | None
    output_tokens: int | None


class RunFailureException(TypedDict):
    """`run()` threw, or returned a rejected promise. `stack_tail` is the
    last lines of the JS stack.
    """

    kind: Literal["exception"]
    message: str
    stack_tail: str


class RunFailureBudgetExceeded(TypedDict):
    """A run-level `budget` limit was crossed; in-flight calls were aborted.
    `budget_kind` follows the `NodeFailure::BudgetExceeded` convention.
    """

    kind: Literal["budget_exceeded"]
    budget_kind: BudgetKind


class RunFailureInvalidOutput(TypedDict):
    """`run()` resolved to a value that is not JSON-serializable."""

    kind: Literal["invalid_output"]
    reason: str


class RunFailureMemoryLimit(TypedDict):
    """The script hit the VM's heap limit."""

    kind: Literal["memory_limit"]
    limit_bytes: int


class RunFailureInternal(TypedDict):
    """The VM or the host failed for a reason that is not the script's fault."""

    kind: Literal["internal"]
    message: str


class RunFailureReplayMiss(TypedDict):
    """A replayed run asked for a call its recording does not hold, or
    holds with a different request.
    """

    kind: Literal["replay_miss"]
    node_id: str
    reason: str


class RunFailureMcpServerFailed(TypedDict):
    """An MCP server failed to start or handshake, so `run()` never ran."""

    kind: Literal["mcp_server_failed"]
    reason: str
    server: str


class RunUsage(TypedDict):
    """Token and cost totals of a whole run, as `RunFinished` reports them."""

    cache_read_tokens: NotRequired[int | None]
    cache_write_tokens: NotRequired[int | None]
    cost_usd: NotRequired[float | None]
    input_tokens: int
    output_tokens: int
    total_tokens: int


class Usage(TypedDict):
    """Token counts for one LLM call."""

    cache_read_tokens: NotRequired[int | None]
    cache_write_1h_tokens: NotRequired[int | None]
    cache_write_tokens: NotRequired[int | None]
    input_tokens: int
    output_tokens: int
    total_tokens: int


LlmFailure: TypeAlias = (
    LlmFailureAuthFailed
    | LlmFailureRateLimited
    | LlmFailureModelNotFound
    | LlmFailureApiError
    | LlmFailureTransport
    | LlmFailureConfigError
    | LlmFailureParseError
    | LlmFailureOther
)


NodeFailure: TypeAlias = (
    NodeFailureNoExecutorRegistered
    | NodeFailureExecutorError
    | NodeFailureNodePayloadFailure
    | NodeFailureIterationLimitExceeded
    | NodeFailureBudgetExceeded
    | NodeFailureToolDenied
    | NodeFailureOutputSchemaViolation
    | NodeFailurePrivacyBlocked
    | NodeFailureContextOverflow
    | NodeFailureTimedOut
    | NodeFailureCancelled
)


RunFailure: TypeAlias = (
    RunFailureException
    | RunFailureBudgetExceeded
    | RunFailureInvalidOutput
    | RunFailureMemoryLimit
    | RunFailureInternal
    | RunFailureReplayMiss
    | RunFailureMcpServerFailed
)


class RunStartedEvent(TypedDict):
    """Emitted once, before `run()` starts. `orno_version` is the version of
    the orno-core library that ran the pipeline.
    """

    type: Literal["run_started"]
    orno_version: str
    run_id: str


class NodeStartedEvent(TypedDict):
    """Emitted when a host call (`ctx.agent`, `ctx.cmd`, `ctx.worktree.create`,
    `ctx.merge`) starts.
    """

    type: Literal["node_started"]
    label: NotRequired[str | None]
    node_id: str
    node_kind: str
    phase: NotRequired[str | None]
    run_id: str


class NodeFinishedEvent(TypedDict):
    """Emitted when a host call settles, successfully or not."""

    type: Literal["node_finished"]
    failure: NodeFailure | None
    label: NotRequired[str | None]
    node_id: str
    node_kind: str
    ok: bool
    phase: NotRequired[str | None]
    run_id: str


class AgentIterationStartedEvent(TypedDict):
    """Emitted at the start of each agent iteration before the LLM
    transport is called. `iteration` is 0-based so a single-shot
    agent emits `iteration: 0`.
    """

    type: Literal["agent_iteration_started"]
    iteration: int
    node_id: str
    node_kind: str
    run_id: str


class ToolCallRecordedEvent(TypedDict):
    """Emitted after each successful or denied tool call within an
    agent iteration. `input_excerpt` and `output_excerpt` are
    redacted and head-truncated at `body_excerpt_max_bytes` (same
    cap as `LlmRequestStarted` excerpts). On a denied
    call the `output_excerpt` carries the denial reason string.
    """

    type: Literal["tool_call_recorded"]
    call_id: str
    input_excerpt: str
    node_id: str
    output_excerpt: str
    reason_code: NotRequired[ToolDenialCode | None]
    run_id: str
    tool_name: str


class LlmRequestStartedEvent(TypedDict):
    """Emitted immediately before the transport is called. Carries
    provider + model identifiers plus redacted head excerpts of the
    rendered prompt and optional system prompt. The excerpts are
    passed through the per-run `Redactor` so rendered `secrets.*`
    values never reach the wire, and bounded by the runner's
    `max_output_bytes` so a megabyte-long prompt
    does not flood the event log — the same cap used for
    `LlmFailure::ApiError.body_excerpt` and shell stderr tails.
    `system_excerpt` is `None` when the agent config declared no
    system prompt, distinct from an empty string.
    """

    type: Literal["llm_request_started"]
    effort: NotRequired[EffortResolution | None]
    model: str
    node_id: str
    prompt_excerpt: str
    provider: str
    run_id: str
    system_excerpt: str | None


class LlmResponseReceivedEvent(TypedDict):
    """Emitted immediately after a successful transport call. Carries
    the normalized `finish_reason`, token usage, and a redacted
    head excerpt of the model's response so downstream tools can
    surface what the model actually produced without folding the
    unbounded `NodeResponse.output` payload. Excerpt redaction and
    truncation follow the same rules as `LlmRequestStarted`.
    """

    type: Literal["llm_response_received"]
    content_excerpt: str
    cost_usd: NotRequired[float | None]
    finish_reason: str | None
    node_id: str
    reported_usage: NotRequired[ReportedUsage | None]
    run_id: str
    usage: Usage | None


class LlmRequestFailedEvent(TypedDict):
    """Emitted when the transport call returned `Err` — paired with the
    preceding `LlmRequestStarted` so log pipelines can detect a
    dangling request without reconstructing it from a downstream
    `NodeFinished.failure`. Carries a typed `LlmFailure` so
    alerting can fire on auth or rate-limit classes specifically,
    not on the generic `ExecutorError` blob.
    """

    type: Literal["llm_request_failed"]
    failure: LlmFailure
    model: str
    node_id: str
    provider: str
    run_id: str


class RunFinishedEvent(TypedDict):
    """Emitted after the last call settles. `failed_nodes` echoes the
    failed calls in the order they finished, so a single tail-line read
    of the stream summarizes the run's failure footprint. A run can be
    `ok: true` with a non-empty `failed_nodes`: the script caught those
    failures. `output` is what `run()` returned and `error` says why a
    failed run failed.
    """

    type: Literal["run_finished"]
    error: NotRequired[RunFailure | None]
    failed_nodes: list[str]
    kept_worktrees: NotRequired[list[str]]
    ok: bool
    output: NotRequired["JsonValue"]
    run_id: str
    usage: RunUsage


class WorktreeCreatedEvent(TypedDict):
    """Emitted by a `ctx.worktree.create` call once git has made the
    worktree. `path` is absolute; `base_sha` is the commit `base`
    resolved to, so a later move of `base` changes nothing.
    """

    type: Literal["worktree_created"]
    base: str
    base_sha: str
    branch: str
    name: str
    node_id: str
    path: str
    run_id: str


class MergeStepEvent(TypedDict):
    """Emitted by a `ctx.merge` call once per queued branch, as that branch
    settles. `sha` is the head of `into` after a merged branch;
    `stderr_tail` is git's or the verify command's output for a branch
    that did not merge.
    """

    type: Literal["merge_step"]
    branch: str
    into: str
    node_id: str
    run_id: str
    sha: NotRequired[str | None]
    status: MergeStatus
    stderr_tail: NotRequired[str | None]


class SubagentStartedEvent(TypedDict):
    """Emitted at the start of a subagent dispatch, before the child
    `LoopAgent::run` is entered. `parent_node_id` is the
    call the caller is bound to; the child inherits it for its
    own event stream so a consumer filtering by `node_id` sees every
    turn the tree produced. `depth` is the child's depth
    (`caller_depth + 1`).
    """

    type: Literal["subagent_started"]
    child_agent: str
    depth: int
    parent_node_id: str
    run_id: str


class SubagentCompletedEvent(TypedDict):
    """Emitted when a subagent dispatch returned successfully. Carries
    the child's final iteration count and cumulative token usage so
    the parent's audit trail records what the child loop cost
    without folding the child's `AgentOutput` into the wire format.
    """

    type: Literal["subagent_completed"]
    child_agent: str
    depth: int
    iterations: int
    parent_node_id: str
    run_id: str
    total_tokens: int


class SubagentFailedEvent(TypedDict):
    """Emitted when a subagent dispatch returned `AgentError`. The error
    is rendered with the full `Display` chain (`{:#}`) so downstream
    consumers see the cause without a follow-up query. The parent
    loop still feeds the failure back to its LLM as a denial-style
    `ToolResult` string under the effects strictness dimension; this event records the
    structured observability trail for the failure itself.
    """

    type: Literal["subagent_failed"]
    child_agent: str
    depth: int
    error: str
    parent_node_id: str
    run_id: str


class SubagentDepthExceededEvent(TypedDict):
    """Emitted when the parent agent attempted a subagent dispatch while its
    `AgentPolicy.max_subagent_depth` (remaining levels) is 0. The child is never
    entered; the parent's loop receives a denial-style `ToolResult`
    string and continues.
    """

    type: Literal["subagent_depth_exceeded"]
    attempted_child_agent: str
    depth_attempted: int
    max_depth: int
    parent_node_id: str
    run_id: str


class ToolDeniedEvent(TypedDict):
    """Emitted once for every refused tool call. Policy-gate denials
    (effect flags, domain lists) are non-terminal: the denial string
    goes back to the model and a `ToolCallRecorded` carries it too.
    Terminal refusals (unlisted tool, handler `ToolError::Denied`) end
    the loop with `NodeFailure::ToolDenied`. `tool_name` is the
    declared name; `reason` is human detail, `reason_code` the stable one.
    """

    type: Literal["tool_denied"]
    node_id: str
    reason: str
    reason_code: ToolDenialCode
    run_id: str
    terminal: bool
    tool_name: str


class NodeTimedOutEvent(TypedDict):
    """Emitted when a node's wall-clock budget (its timeout)
    elapsed before the executor returned. Paired with the
    matching `NodeFinished { failure: Some(NodeFailure::TimedOut)
    }` so downstream tools can surface the limit and the actual
    elapsed time. `limit_secs` echoes the declared budget;
    `elapsed_ms` is the measured wall-clock time to cancellation.
    """

    type: Literal["node_timed_out"]
    elapsed_ms: int
    limit_secs: int
    node_id: str
    run_id: str


class McpServerStartingEvent(TypedDict):
    """Emitted before spawning an MCP server declared in
    `Pipeline.mcp_servers`. `transport` is `"stdio"` or `"http"`.
    """

    type: Literal["mcp_server_starting"]
    run_id: str
    server: str
    transport: str


class McpServerHandshakedEvent(TypedDict):
    """Emitted after MCP `initialize` + `tools/list` complete.
    `tool_count` is the number of tools the server advertised.
    """

    type: Literal["mcp_server_handshaked"]
    run_id: str
    server: str
    tool_count: int


class McpToolCallSentEvent(TypedDict):
    """Emitted immediately before a `tools/call` is issued. `input_excerpt`
    is the JSON arguments, redacted and head-truncated to the runner's
    `max_output_bytes` cap.
    """

    type: Literal["mcp_tool_call_sent"]
    call_id: str
    input_excerpt: str
    node_id: str
    run_id: str
    server: str
    tool: str


class McpToolCallCompletedEvent(TypedDict):
    """Emitted immediately after a `tools/call` returns. `ok` discriminates
    MCP-protocol-reported tool errors from successes. `output_excerpt`
    is the content, redacted and head-truncated.
    """

    type: Literal["mcp_tool_call_completed"]
    call_id: str
    node_id: str
    ok: bool
    output_excerpt: str
    run_id: str
    server: str
    tool: str


class McpServerShuttingDownEvent(TypedDict):
    """Emitted before initiating a clean shutdown at run end."""

    type: Literal["mcp_server_shutting_down"]
    run_id: str
    server: str


class McpServerExitedEvent(TypedDict):
    """Emitted after a clean shutdown completed (exit status on stdio,
    connection close on http).
    """

    type: Literal["mcp_server_exited"]
    run_id: str
    server: str


class McpServerCrashedEvent(TypedDict):
    """Emitted when the server crashed mid-run. The owning agent
    terminates with a tool-call failure.
    """

    type: Literal["mcp_server_crashed"]
    reason: str
    run_id: str
    server: str


class NodeOutputTruncatedEvent(TypedDict):
    """Emitted when a shell calls produced more bytes on
    `stdout` or `stderr` than the runner's
    `max_node_output_bytes` cap allows. The captured payload is
    head-truncated to the cap and the child continues running so it
    does not block on a full PIPE buffer; this envelope records
    that the captured stream is incomplete. `stream` is `"stdout"`
    or `"stderr"`. `total_bytes` reports the number of bytes the
    child wrote before exiting, the retained prefix included (so an
    observer sees how badly the cap was exceeded). `cap_bytes`
    echoes the runner's cap so a single envelope tells the full
    story without cross-referencing the run config. Added in
    `schema_version: 3`; `captured_bytes` was renamed to
    `total_bytes` in `schema_version: 4`.
    """

    type: Literal["node_output_truncated"]
    cap_bytes: int
    node_id: str
    node_kind: str
    run_id: str
    stream: str
    total_bytes: int


class HistoryCompactedEvent(TypedDict):
    """Emitted when an agent's conversation history went over
    `max_message_history_bytes` and the oldest turns were removed.
    `strategy` echoes the policy's `on_history_overflow`
    (`"truncate"` or `"summarize"`). With `"summarize"`, the
    summary call's own `llm_request_started` / `llm_response_received`
    pair comes just before this envelope, and `bytes_after` includes
    the summary. Sizes are the loop's byte estimate of the history,
    not provider tokens.
    """

    type: Literal["history_compacted"]
    bytes_after: int
    bytes_before: int
    cap_bytes: int
    evicted_messages: int
    node_id: str
    run_id: str
    strategy: str


KnownEvent: TypeAlias = (
    RunStartedEvent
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
    | HistoryCompactedEvent
)


EventType: TypeAlias = Literal[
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
]


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["run_started"]
) -> TypeGuard[RunStartedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["node_started"]
) -> TypeGuard[NodeStartedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["node_finished"]
) -> TypeGuard[NodeFinishedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["agent_iteration_started"]
) -> TypeGuard[AgentIterationStartedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["tool_call_recorded"]
) -> TypeGuard[ToolCallRecordedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["llm_request_started"]
) -> TypeGuard[LlmRequestStartedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["llm_response_received"]
) -> TypeGuard[LlmResponseReceivedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["llm_request_failed"]
) -> TypeGuard[LlmRequestFailedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["run_finished"]
) -> TypeGuard[RunFinishedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["worktree_created"]
) -> TypeGuard[WorktreeCreatedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["merge_step"]
) -> TypeGuard[MergeStepEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["subagent_started"]
) -> TypeGuard[SubagentStartedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["subagent_completed"]
) -> TypeGuard[SubagentCompletedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["subagent_failed"]
) -> TypeGuard[SubagentFailedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["subagent_depth_exceeded"]
) -> TypeGuard[SubagentDepthExceededEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["tool_denied"]
) -> TypeGuard[ToolDeniedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["node_timed_out"]
) -> TypeGuard[NodeTimedOutEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_server_starting"]
) -> TypeGuard[McpServerStartingEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_server_handshaked"]
) -> TypeGuard[McpServerHandshakedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_tool_call_sent"]
) -> TypeGuard[McpToolCallSentEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_tool_call_completed"]
) -> TypeGuard[McpToolCallCompletedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_server_shutting_down"]
) -> TypeGuard[McpServerShuttingDownEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_server_exited"]
) -> TypeGuard[McpServerExitedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["mcp_server_crashed"]
) -> TypeGuard[McpServerCrashedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["node_output_truncated"]
) -> TypeGuard[NodeOutputTruncatedEvent]: ...


@overload
def is_event(
    event: Mapping[str, object], event_type: Literal["history_compacted"]
) -> TypeGuard[HistoryCompactedEvent]: ...


def is_event(event: Mapping[str, object], event_type: EventType) -> bool:
    """Narrow an envelope's open ``event`` mapping to the generated type."""
    return event.get("type") == event_type
