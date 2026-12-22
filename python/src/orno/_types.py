"""Public pipeline configuration and result types."""

import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import (
    Generic,
    Literal,
    NotRequired,
    TypeAlias,
    TypeGuard,
    TypedDict,
    TypeVar,
)

from ._events import Effort, EffortResolution, MergeStatus, ReportedUsage, RunUsage

JsonValue: TypeAlias = (
    "str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]"
)
# Mapping also admits TypedDict while preserving the callback's exact return type.
OutputValue: TypeAlias = (
    str | int | float | bool | None | Sequence[object] | Mapping[str, object]
)
OutputT = TypeVar("OutputT", bound=OutputValue)

SecretRef = TypedDict("SecretRef", {"$secret": str, "prefix": NotRequired[str]})
SecretValue: TypeAlias = str | SecretRef


class SandboxSpec(TypedDict):
    network: bool
    ro: NotRequired[list[str]]
    rw: NotRequired[list[str]]


RootMode: TypeAlias = Literal["ro", "rw"]


class RootEntry(TypedDict):
    path: str
    mode: RootMode


# A bare path is an `rw` root.
Root: TypeAlias = str | RootEntry


class SearchPolicy(TypedDict):
    """How Grep and Glob walk the roots; defaults are hidden=False, respect_ignore=True."""

    hidden: NotRequired[bool]
    respect_ignore: NotRequired[bool]


# `pass` is a keyword, hence the functional form. `set` values may be secret handles.
BashEnv = TypedDict(
    "BashEnv",
    {"set": NotRequired[dict[str, SecretValue]], "pass": NotRequired[list[str]]},
)


class AgentPolicy(TypedDict):
    max_iterations: int
    max_total_tokens: int
    max_output_tokens: NotRequired[int]
    max_tool_calls: int
    max_subagent_depth: int
    allow_mutations: bool
    allow_network: bool
    max_parse_retries: NotRequired[int]
    on_tool_denied: NotRequired[Literal["fail", "feedback"]]
    on_unknown_tool: NotRequired[Literal["fail", "feedback"]]
    max_output_corrections: NotRequired[int | None]
    on_iteration_limit: NotRequired[Literal["fail", "wrap_up"]]
    max_cost_usd: NotRequired[float | None]
    max_tool_output_bytes: NotRequired[int | None]
    allow_context_writes: NotRequired[bool]
    allowed_domains: NotRequired[list[str]]
    blocked_domains: NotRequired[list[str]]
    roots: NotRequired[list[Root]]
    search: NotRequired[SearchPolicy]
    bash_env: NotRequired[BashEnv]
    max_message_history_bytes: NotRequired[int | None]
    on_history_overflow: NotRequired[Literal["truncate", "summarize"]]
    unconfined_shell: NotRequired[bool]
    sandbox: NotRequired[SandboxSpec | None]


class Price(TypedDict):
    input_usd_per_mtok: float
    output_usd_per_mtok: float
    cache_read_usd_per_mtok: NotRequired[float]
    cache_write_usd_per_mtok: NotRequired[float]  # 5-minute TTL; unset: input price
    cache_write_1h_usd_per_mtok: NotRequired[float]  # 1-hour TTL; unset: input price


class RetryPolicy(TypedDict):
    """LLM call retries; defaults are 3 attempts, 500 ms base and 8000 ms max delay."""

    max_attempts: int
    base_delay_ms: int
    max_delay_ms: int


DeclaredEffect: TypeAlias = Literal[
    "read_only", "network", "mutations", "mutations_and_network"
]


class ToggleMiddlewareSettings(TypedDict):
    """Enable a middleware control that takes no additional options."""


class ContextBudgetSettings(TypedDict):
    window_tokens: int
    completion_reserve: int
    tools: NotRequired[list[str]]


PrivacyAction: TypeAlias = Literal["redact", "block"]


class PiiFieldRule(TypedDict):
    id: str
    pointer: str
    action: PrivacyAction


class BuiltinPiiRecognizer(TypedDict):
    id: str
    kind: Literal["email", "luhn"]
    action: PrivacyAction


class RegexPiiRecognizer(TypedDict):
    id: str
    kind: Literal["regex"]
    action: PrivacyAction
    pattern: str


PiiRecognizer: TypeAlias = BuiltinPiiRecognizer | RegexPiiRecognizer


class PiiSettings(TypedDict, total=False):
    fields: list[PiiFieldRule]
    recognizers: list[PiiRecognizer]


class PromptCacheSettings(TypedDict, total=False):
    ttl: Literal["5m", "1h"]


class MiddlewareConfig(TypedDict, total=False):
    """Omission inherits defaults, an object enables a control, and False disables it."""

    command_filter: ToggleMiddlewareSettings | Literal[False]
    compression: ToggleMiddlewareSettings | Literal[False]
    context_budget: ContextBudgetSettings | Literal[False]
    pii: PiiSettings | Literal[False]
    cache_telemetry: ToggleMiddlewareSettings | Literal[False]
    prompt_cache: PromptCacheSettings | Literal[False]


class AgentConfig(TypedDict):
    model: str
    provider: str
    policy: AgentPolicy
    effort: NotRequired[Effort | None]
    system: NotRequired[str | None]
    # Omitted equals []: the model gets no tools, and any tool call ends the call.
    allowed_tools: NotRequired[list[str]]
    output_schema: NotRequired[dict[str, JsonValue] | None]
    base_url: NotRequired[str | None]
    headers: NotRequired[dict[str, SecretValue]]
    price: NotRequired[Price | None]
    retry: NotRequired[RetryPolicy]
    middleware: NotRequired[MiddlewareConfig]


class CommandTool(TypedDict):
    """Offers a command to agents as `cmd.<name>`; effect defaults to mutations_and_network."""

    description: str
    effect: NotRequired[DeclaredEffect]
    allow_args: NotRequired[bool]


class CommandSpec(TypedDict):
    argv: list[str]
    env: NotRequired[dict[str, SecretValue]]
    timeout_secs: NotRequired[int | None]
    sandbox: NotRequired[SandboxSpec | None]
    tool: NotRequired[CommandTool]


class CallbackToolSpec(TypedDict):
    """A tool served by a function passed to `orno.run(..., tools=...)`; agents call `callback.<name>`."""

    description: str
    input_schema: dict[str, JsonValue]
    effect: DeclaredEffect
    timeout_secs: NotRequired[int | None]


class McpBearerAuth(TypedDict):
    kind: Literal["bearer"]
    token: SecretValue


class McpBasicAuth(TypedDict):
    kind: Literal["basic"]
    user: str
    password: SecretValue


class McpNoAuth(TypedDict):
    kind: Literal["none"]


class McpStdioConfig(TypedDict):
    transport: Literal["stdio"]
    command: list[str]
    env: NotRequired[dict[str, SecretValue]]
    # Seconds per tools/call; default mcp_defaults.call_timeout_secs, else 30.
    call_timeout_secs: NotRequired[int | None]
    startup_timeout_secs: NotRequired[int | None]
    effect: NotRequired[DeclaredEffect]


class McpHttpConfig(TypedDict):
    transport: Literal["http"]
    url: str
    headers: NotRequired[dict[str, SecretValue]]
    auth: NotRequired[McpBearerAuth | McpBasicAuth | McpNoAuth | None]
    # Seconds per tools/call; default mcp_defaults.call_timeout_secs, else 30.
    call_timeout_secs: NotRequired[int | None]
    startup_timeout_secs: NotRequired[int | None]
    effect: NotRequired[DeclaredEffect]


class SpecBudget(TypedDict):
    max_agent_calls: int
    timeout_secs: int
    max_cmd_calls: NotRequired[int | None]
    max_total_tokens: NotRequired[int | None]
    max_cost_usd: NotRequired[float | None]


class McpDefaults(TypedDict, total=False):
    call_timeout_secs: int | None  # for servers without their own, default 30


class GitSpec(TypedDict):
    repo: str
    max_worktrees: int
    merge_into: NotRequired[list[str]]


class PlanSpec(TypedDict):
    """Configuration returned by the synchronous plan callback."""

    budget: SpecBudget
    agents: NotRequired[dict[str, AgentConfig]]
    commands: NotRequired[dict[str, CommandSpec]]
    callback_tools: NotRequired[dict[str, CallbackToolSpec]]
    mcp_servers: NotRequired[dict[str, McpStdioConfig | McpHttpConfig]]
    git: NotRequired[GitSpec | None]
    middleware: NotRequired[MiddlewareConfig]
    retry: NotRequired[RetryPolicy]
    mcp_defaults: NotRequired[McpDefaults]


class EventEnvelope(TypedDict):
    """A structured event emitted by the Rust runner."""

    schema_version: int
    seq: int
    timestamp: str
    event: Mapping[str, JsonValue]


@dataclass(frozen=True, slots=True)
class RunInfo:
    id: str


@dataclass(frozen=True, slots=True)
class PlanContext:
    env: Mapping[str, str]
    run: RunInfo


@dataclass(frozen=True, slots=True)
class RunResult(Generic[OutputT]):
    run_id: str
    output: OutputT
    usage: RunUsage


@dataclass(frozen=True, slots=True)
class CommandResult:
    ok: bool
    exit_code: int | None
    signal: int | None
    timed_out: bool
    stdout: str
    stderr: str


@dataclass(frozen=True, slots=True)
class TokenUsage:
    input_tokens: int
    output_tokens: int
    cost_usd: float | None
    # The charged count after the cache-read discount; None when replaying a 2.3 tape.
    total_tokens: int | None
    # None under middleware.pii or when the provider reported no cache use.
    cache_read_tokens: int | None
    cache_write_tokens: int | None


def is_reported_usage(value: object) -> TypeGuard[ReportedUsage]:
    """Narrow the optional reported_usage value of an LLM response event."""
    if not isinstance(value, dict):
        return False
    for key in ReportedUsage.__required_keys__:
        if key not in value:
            return False
        count = value[key]
        if count is not None and (type(count) is not int or not 0 <= count < (1 << 32)):
            return False
    return True


def _is_count(value: object) -> bool:
    return type(value) is int and value >= 0


def is_run_usage(value: object) -> TypeGuard[RunUsage]:
    """Check the usage of a ``run_finished`` event: counts and cost are non-negative."""
    if not isinstance(value, dict):
        return False
    if not all(
        _is_count(value.get(key))
        for key in ("input_tokens", "output_tokens", "total_tokens")
    ):
        return False
    if not all(
        value.get(key) is None or _is_count(value[key])
        for key in ("cache_read_tokens", "cache_write_tokens")
    ):
        return False
    cost: object = value.get("cost_usd")
    if cost is None:
        return True
    if isinstance(cost, bool) or not isinstance(cost, int | float):
        return False
    return 0 <= cost <= sys.float_info.max


class ImagePart(TypedDict):
    """An inline image: a media type such as ``image/png`` and its base64 data."""

    media_type: str
    data: str


class UserMessage(TypedDict):
    role: Literal["user"]
    content: str
    images: NotRequired[list[ImagePart]]


class RawBlock(TypedDict):
    """A provider block orno does not model, sent back only to the same provider."""

    provider: str
    model: str
    data: JsonValue


class AssistantMessage(TypedDict):
    """reasoning is the provider's, sent back with the reply."""

    role: Literal["assistant"]
    content: str
    reasoning: NotRequired[list[JsonValue]]
    raw: NotRequired[list[RawBlock]]


class ChatToolCall(TypedDict):
    call_id: str
    fn_name: str
    fn_arguments: JsonValue


class ToolCallsMessage(TypedDict):
    """Each call needs its tool_result right after; content is prose sent with the calls."""

    role: Literal["tool_calls"]
    calls: list[ChatToolCall]
    content: NotRequired[str]
    reasoning: NotRequired[list[JsonValue]]
    raw: NotRequired[list[RawBlock]]


class ToolResultMessage(TypedDict):
    role: Literal["tool_result"]
    call_id: str
    content: str
    images: NotRequired[list[ImagePart]]


ChatMessage: TypeAlias = (
    UserMessage | AssistantMessage | ToolCallsMessage | ToolResultMessage
)


@dataclass(frozen=True, slots=True)
class AgentResult:
    text: str
    json: JsonValue
    state: Mapping[str, JsonValue]
    usage: TokenUsage
    # None when the agent sets no effort.
    effort: EffortResolution | None
    finish_reason: str | None
    # The messages this call added; empty when the executor or recording has none.
    transcript: tuple[ChatMessage, ...]


@dataclass(frozen=True, slots=True)
class Worktree:
    name: str
    path: str
    branch: str
    base: str
    base_sha: str


@dataclass(frozen=True, slots=True)
class MergeBranchResult:
    name: str
    status: MergeStatus
    sha: str | None
    stderr_tail: str | None


@dataclass(frozen=True, slots=True)
class MergeResult:
    into: str
    head_sha: str
    results: tuple[MergeBranchResult, ...]


class WorkerTimeoutDetails(TypedDict):
    """``OrnoError.details`` of kind ``worker_timeout``; seconds count from spawn."""

    kind: Literal["worker_timeout"]
    phase: Literal["handshake", "run"]
    elapsed_secs: float
    timeout_secs: float
    budget_secs: NotRequired[float]
    margin_secs: NotRequired[float]


class OrnoError(RuntimeError):
    """The native runner rejected a run or a call.

    A call error's ``details`` hold its ``node_id`` and node failure fields; a run
    error's hold the run failure fields and ``spend``, the run's ``RunUsage``.
    """

    def __init__(
        self,
        message: str,
        *,
        kind: str | None = None,
        details: Mapping[str, JsonValue] | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.details = details


def secret(name: str, *, prefix: str | None = None) -> SecretRef:
    """Reference an engine secret declared in the run options."""
    if not isinstance(name, str) or not name:
        raise ValueError("secret() needs a nonempty name")
    if prefix is None:
        return {"$secret": name}
    if not isinstance(prefix, str):
        raise TypeError("secret() prefix must be a string")
    return {"$secret": name, "prefix": prefix}
