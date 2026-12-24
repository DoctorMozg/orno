"""Public pipeline configuration and result types."""

import sys
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import (
    Generic,
    Literal,
    NotRequired,
    Protocol,
    TypeAlias,
    TypeGuard,
    TypedDict,
    TypeVar,
)

from ._events import EffortResolution, MergeStatus, ReportedUsage, RunUsage

JsonValue: TypeAlias = (
    "str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]"
)


class _ListOutput(Protocol):
    # The sort signature distinguishes lists from binary sequences without invariance.
    def sort(self, *, key: Callable[[object], int]) -> None: ...
    def __iter__(self) -> Iterator[object]: ...


# Mapping also admits TypedDict while preserving the callback's exact return type.
OutputValue: TypeAlias = (
    str
    | int
    | float
    | bool
    | None
    | _ListOutput
    | tuple[object, ...]
    | Mapping[str, object]
)
OutputT = TypeVar("OutputT", bound=OutputValue)

# BEGIN GENERATED pipeline types
Effort: TypeAlias = Literal["NONE", "LOW", "MEDIUM", "HIGH", "XHIGH", "MAX"]


class Price(TypedDict):
    cache_read_usd_per_mtok: NotRequired[float | None]
    cache_write_1h_usd_per_mtok: NotRequired[float | None]
    cache_write_usd_per_mtok: NotRequired[float | None]
    input_usd_per_mtok: float
    output_usd_per_mtok: float


class RetryPolicy(TypedDict):
    base_delay_ms: int
    max_attempts: int
    max_delay_ms: int


DenialRecovery: TypeAlias = Literal["fail", "feedback"]

OnHistoryOverflow: TypeAlias = Literal["truncate", "summarize"]

OnIterationLimit: TypeAlias = Literal["fail", "wrap_up"]


class SandboxSpec(TypedDict):
    network: bool
    ro: NotRequired[list[str]]
    rw: NotRequired[list[str]]


class SearchPolicy(TypedDict):
    hidden: NotRequired[bool]
    respect_ignore: NotRequired[bool]


class CacheTelemetrySettings(TypedDict):
    pass


DisabledMiddleware: TypeAlias = Literal[False]

CacheTtl: TypeAlias = Literal["5m", "1h"]

DeclaredEffect: TypeAlias = Literal[
    "read_only",
    "network",
    "mutations",
    "mutations_and_network",
]


class CommandFilterSettings(TypedDict):
    pass


class CompressionSettings(TypedDict):
    pass


class ContextBudgetSettings(TypedDict):
    completion_reserve: int
    tools: NotRequired[list[str]]
    window_tokens: int


PrivacyAction: TypeAlias = Literal["redact", "block"]


class GitSpec(TypedDict):
    max_worktrees: int
    merge_into: NotRequired[list[str]]
    repo: str


JwtAlgorithm: TypeAlias = Literal["RS256", "RS384", "RS512", "ES256", "ES384"]


class McpDefaults(TypedDict):
    call_timeout_secs: NotRequired[int | None]


class SpecBudget(TypedDict):
    max_agent_calls: int
    max_cmd_calls: NotRequired[int | None]
    max_cost_usd: NotRequired[float | None]
    max_total_tokens: NotRequired[int | None]
    timeout_secs: int


RootMode: TypeAlias = Literal["ro", "rw"]

SecretRef = TypedDict(
    "SecretRef",
    {
        "$secret": str,
        "prefix": NotRequired[str | None],
    },
)

CacheTelemetrySettingsDeclaration: TypeAlias = (
    CacheTelemetrySettings | DisabledMiddleware
)


class PromptCacheSettings(TypedDict):
    ttl: NotRequired[CacheTtl]


class CallbackToolSpec(TypedDict):
    description: str
    effect: DeclaredEffect
    input_schema: dict[str, JsonValue]
    timeout_secs: NotRequired[int | None]


class CommandTool(TypedDict):
    allow_args: NotRequired[bool]
    description: str
    effect: NotRequired[DeclaredEffect]


CommandFilterSettingsDeclaration: TypeAlias = CommandFilterSettings | DisabledMiddleware

CompressionSettingsDeclaration: TypeAlias = CompressionSettings | DisabledMiddleware

ContextBudgetSettingsDeclaration: TypeAlias = ContextBudgetSettings | DisabledMiddleware


class PiiFieldRule(TypedDict):
    action: PrivacyAction
    id: str
    pointer: str


class EmailPiiRecognizer(TypedDict):
    kind: Literal["email"]
    action: PrivacyAction
    id: str


class LuhnPiiRecognizer(TypedDict):
    kind: Literal["luhn"]
    action: PrivacyAction
    id: str


class RegexPiiRecognizer(TypedDict):
    kind: Literal["regex"]
    action: PrivacyAction
    id: str
    pattern: str


BuiltinPiiRecognizer: TypeAlias = EmailPiiRecognizer | LuhnPiiRecognizer

PiiRecognizer: TypeAlias = BuiltinPiiRecognizer | RegexPiiRecognizer


class RootEntry(TypedDict):
    mode: RootMode
    path: str


SecretValue: TypeAlias = SecretRef | str

PromptCacheSettingsDeclaration: TypeAlias = PromptCacheSettings | DisabledMiddleware


class PiiSettings(TypedDict):
    fields: NotRequired[list[PiiFieldRule]]
    recognizers: NotRequired[list[PiiRecognizer]]


Root: TypeAlias = str | RootEntry

BashEnv = TypedDict(
    "BashEnv",
    {
        "pass": NotRequired[list[str]],
        "set": NotRequired[dict[str, SecretValue]],
    },
)


class CommandSpec(TypedDict):
    argv: list[str]
    env: NotRequired[dict[str, SecretValue]]
    sandbox: NotRequired[SandboxSpec | None]
    timeout_secs: NotRequired[int | None]
    tool: NotRequired[CommandTool]


class McpBearerAuth(TypedDict):
    kind: Literal["bearer"]
    token: SecretValue


class McpBasicAuth(TypedDict):
    kind: Literal["basic"]
    password: SecretValue
    user: str


class McpOAuthClientSecretAuth(TypedDict):
    kind: Literal["oauth_client_secret"]
    client_id: str
    client_secret: SecretValue
    resource: NotRequired[str | None]
    scopes: NotRequired[list[str]]


class McpOAuthPrivateKeyJwtAuth(TypedDict):
    kind: Literal["oauth_private_key_jwt"]
    algorithm: JwtAlgorithm
    audience: NotRequired[str | None]
    client_id: str
    private_key: SecretValue
    resource: NotRequired[str | None]
    scopes: NotRequired[list[str]]


class McpNoAuth(TypedDict):
    kind: Literal["none"]


McpAuthConfig: TypeAlias = (
    McpBearerAuth
    | McpBasicAuth
    | McpOAuthClientSecretAuth
    | McpOAuthPrivateKeyJwtAuth
    | McpNoAuth
)

PiiSettingsDeclaration: TypeAlias = PiiSettings | DisabledMiddleware


class AgentPolicy(TypedDict):
    allow_context_writes: NotRequired[bool]
    allow_mutations: bool
    allow_network: bool
    allowed_domains: NotRequired[list[str]]
    bash_env: NotRequired[BashEnv]
    blocked_domains: NotRequired[list[str]]
    max_cost_usd: NotRequired[float | None]
    max_iterations: int
    max_message_history_bytes: NotRequired[int | None]
    max_output_corrections: NotRequired[int | None]
    max_output_tokens: NotRequired[int | None]
    max_parse_retries: NotRequired[int]
    max_subagent_depth: int
    max_tool_calls: int
    max_tool_output_bytes: NotRequired[int | None]
    max_total_tokens: int
    on_history_overflow: NotRequired[OnHistoryOverflow]
    on_iteration_limit: NotRequired[OnIterationLimit]
    on_tool_denied: NotRequired[DenialRecovery]
    on_unknown_tool: NotRequired[DenialRecovery]
    roots: NotRequired[list[Root]]
    sandbox: NotRequired[SandboxSpec | None]
    search: NotRequired[SearchPolicy]
    unconfined_shell: NotRequired[bool]


class McpStdioConfig(TypedDict):
    transport: Literal["stdio"]
    call_timeout_secs: NotRequired[int | None]
    command: list[str]
    effect: NotRequired[DeclaredEffect]
    env: NotRequired[dict[str, SecretValue]]
    startup_timeout_secs: NotRequired[int | None]


class McpHttpConfig(TypedDict):
    transport: Literal["http"]
    auth: NotRequired[McpAuthConfig | None]
    call_timeout_secs: NotRequired[int | None]
    effect: NotRequired[DeclaredEffect]
    headers: NotRequired[dict[str, SecretValue]]
    startup_timeout_secs: NotRequired[int | None]
    url: str


McpServerConfig: TypeAlias = McpStdioConfig | McpHttpConfig


class MiddlewareConfig(TypedDict):
    cache_telemetry: NotRequired[CacheTelemetrySettingsDeclaration]
    command_filter: NotRequired[CommandFilterSettingsDeclaration]
    compression: NotRequired[CompressionSettingsDeclaration]
    context_budget: NotRequired[ContextBudgetSettingsDeclaration]
    pii: NotRequired[PiiSettingsDeclaration]
    prompt_cache: NotRequired[PromptCacheSettingsDeclaration]


class AgentConfig(TypedDict):
    allowed_tools: NotRequired[list[str]]
    base_url: NotRequired[str | None]
    effort: NotRequired[Effort | None]
    headers: NotRequired[dict[str, SecretValue]]
    middleware: NotRequired[MiddlewareConfig]
    model: str
    output_schema: NotRequired[dict[str, JsonValue] | None]
    policy: AgentPolicy
    price: NotRequired[Price | None]
    provider: str
    retry: NotRequired[RetryPolicy | None]
    system: NotRequired[str | None]


class PlanSpec(TypedDict):
    agents: NotRequired[dict[str, AgentConfig]]
    budget: SpecBudget
    callback_tools: NotRequired[dict[str, CallbackToolSpec]]
    commands: NotRequired[dict[str, CommandSpec]]
    git: NotRequired[GitSpec | None]
    mcp_defaults: NotRequired[McpDefaults | None]
    mcp_servers: NotRequired[dict[str, McpServerConfig]]
    middleware: NotRequired[MiddlewareConfig]
    retry: NotRequired[RetryPolicy | None]
    workflow: NotRequired[str | None]


ToggleMiddlewareSettings: TypeAlias = (
    CacheTelemetrySettings | CommandFilterSettings | CompressionSettings
)
# END GENERATED pipeline types


# Runtime types for contexts, transcripts, results, and errors.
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


ImageMediaType: TypeAlias = Literal[
    "image/png", "image/jpeg", "image/gif", "image/webp"
]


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


class ReasoningText(TypedDict):
    type: Literal["text"]
    text: str


class ReasoningSignature(TypedDict):
    type: Literal["signature"]
    signature: str


class ReasoningBlock(TypedDict):
    type: Literal["block"]
    data: JsonValue


ReasoningPart: TypeAlias = ReasoningText | ReasoningSignature | ReasoningBlock


class AssistantMessage(TypedDict):
    """reasoning is the provider's, sent back with the reply."""

    role: Literal["assistant"]
    content: str
    reasoning: NotRequired[list[JsonValue] | list[ReasoningPart]]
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
    reasoning: NotRequired[list[JsonValue] | list[ReasoningPart]]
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


RefusalKind: TypeAlias = Literal[
    "invalid_options",
    "tape_io",
    "tape_format",
    "tape_identity",
    "tape_privacy",
    "plan_invalid",
    "preflight_failed",
]


class RefusalErrorDetails(TypedDict):
    """``OrnoError.details`` for a pre-start SDK refusal."""

    kind: RefusalKind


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
        self.details: Mapping[str, JsonValue] | None = (
            MappingProxyType(dict(details)) if details is not None else None
        )


def secret(name: str, *, prefix: str | None = None) -> SecretRef:
    """Reference an engine secret declared in the run options."""
    if not isinstance(name, str) or not name:
        raise ValueError("secret() needs a nonempty name")
    if prefix is None:
        return {"$secret": name}
    if not isinstance(prefix, str):
        raise TypeError("secret() prefix must be a string")
    return {"$secret": name, "prefix": prefix}
