"""Typed call factories for an Orno run."""

import inspect
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from types import MappingProxyType, MethodType
from typing import Protocol, TypeVar, Unpack, cast, get_args

from ._protocol import (
    CallMetadata,
    CallRequest,
    DeltaCallback as DeltaCallback,
    Dispatch,
    HostKind,
    StreamDelta as StreamDelta,
    field,
    json_object,
    optional_field,
)
from ._events import Effort, EffortResolution, MergeStatus
from ._types import (
    AgentResult,
    ChatMessage,
    CommandResult,
    JsonValue,
    MergeBranchResult,
    MergeResult,
    OrnoError,
    OutputValue,
    PlanContext,
    PlanSpec,
    TokenUsage,
    Worktree,
)


class ExecutionOptions(CallMetadata, total=False):
    timeout_secs: int
    workspace: Worktree


class CommandOptions(ExecutionOptions, total=False):
    stdin: str
    env: Mapping[str, str]


class AgentOptions(ExecutionOptions, total=False):
    input: OutputValue
    history: Sequence[ChatMessage]
    on_delta: DeltaCallback


class WorktreeOptions(CallMetadata, total=False):
    base: str


class MergeOptions(CallMetadata, total=False):
    verify: str
    message: str


class CommandCall(Protocol):
    async def __call__(
        self, args: Sequence[str] = (), **options: Unpack[CommandOptions]
    ) -> CommandResult: ...


class AgentCall(Protocol):
    async def __call__(
        self, prompt: str, **options: Unpack[AgentOptions]
    ) -> AgentResult: ...


class WorktreeCall(Protocol):
    async def __call__(
        self, name: str, **options: Unpack[WorktreeOptions]
    ) -> Worktree: ...


class MergeCall(Protocol):
    async def __call__(
        self, into: str, branches: Sequence[Worktree], **options: Unpack[MergeOptions]
    ) -> MergeResult: ...


@dataclass(frozen=True, slots=True)
class WorktreeContext:
    create: WorktreeCall


@dataclass(frozen=True, slots=True)
class RunContext(PlanContext):
    agent: Mapping[str, AgentCall]
    cmd: Mapping[str, CommandCall]
    worktree: WorktreeContext | None = None
    merge: MergeCall | None = None


def _request(
    kind: HostKind, name: str, payload: Mapping[str, object], metadata: CallMetadata
) -> CallRequest:
    request: CallRequest = {"kind": kind, "name": name, "payload": payload}
    if "phase" in metadata:
        request["phase"] = metadata["phase"]
    if "label" in metadata:
        request["label"] = metadata["label"]
    return request


def _execution_payload(options: ExecutionOptions) -> dict[str, object]:
    payload: dict[str, object] = {}
    if "timeout_secs" in options:
        timeout = options["timeout_secs"]
        if type(timeout) is not int or not 0 < timeout < (1 << 64):
            raise ValueError("timeout_secs must be a positive 64-bit integer")
        payload["timeout_secs"] = timeout
    if "workspace" in options:
        worktree = options["workspace"]
        payload["workspace"] = {"name": worktree.name, "path": worktree.path}
    return payload


def _merge_branch_result(value: JsonValue) -> MergeBranchResult:
    branch = json_object(value, "merge branch result")
    status = field(branch, "status", str)
    if status not in ("merged", "conflict", "verify_failed"):
        raise OrnoError("Orno sent an invalid merge status")
    return MergeBranchResult(
        name=field(branch, "name", str),
        status=cast(MergeStatus, status),
        sha=optional_field(branch, "sha", str),
        stderr_tail=optional_field(branch, "stderr_tail", str),
    )


def _transcript_text(message: Mapping[str, JsonValue], key: str, where: str) -> None:
    if not isinstance(message.get(key), str):
        raise OrnoError(f"Orno sent a {where} without a string {key!r}")


def _transcript_calls(message: Mapping[str, JsonValue], where: str) -> None:
    calls = message.get("calls")
    if not isinstance(calls, list):
        raise OrnoError(f"Orno sent a {where} without a 'calls' list")
    for index, value in enumerate(calls):
        call_where = f"{where}.calls[{index}]"
        call = json_object(value, call_where)
        _transcript_text(call, "call_id", call_where)
        _transcript_text(call, "fn_name", call_where)
        if "fn_arguments" not in call:
            raise OrnoError(f"Orno sent a {call_where} without 'fn_arguments'")
    if "content" in message:
        _transcript_text(message, "content", where)
    _transcript_reasoning(message, where)


def _transcript_reasoning(message: Mapping[str, JsonValue], where: str) -> None:
    if "reasoning" in message and not isinstance(message["reasoning"], list):
        raise OrnoError(f"Orno sent a {where} whose 'reasoning' is not a list")


def _transcript_raw(message: Mapping[str, JsonValue], where: str) -> None:
    if "raw" not in message:
        return
    raw = message["raw"]
    if not isinstance(raw, list):
        raise OrnoError(f"Orno sent a {where} whose 'raw' is not a list")
    for index, value in enumerate(raw):
        block_where = f"{where}.raw[{index}]"
        block = json_object(value, block_where)
        _transcript_text(block, "provider", block_where)
        _transcript_text(block, "model", block_where)
        if "data" not in block:
            raise OrnoError(f"Orno sent a {block_where} without 'data'")


def _chat_message(value: JsonValue, where: str) -> ChatMessage:
    message = json_object(value, where)
    match message.get("role"):
        case "user":
            _transcript_text(message, "content", where)
        case "assistant":
            _transcript_text(message, "content", where)
            _transcript_reasoning(message, where)
            _transcript_raw(message, where)
        case "tool_calls":
            _transcript_calls(message, where)
            _transcript_raw(message, where)
        case "tool_result":
            _transcript_text(message, "call_id", where)
            _transcript_text(message, "content", where)
        case _:
            raise OrnoError(f"Orno sent a {where} with an unknown role")
    return cast(ChatMessage, message)


def _transcript(value: JsonValue) -> tuple[ChatMessage, ...]:
    # Custom executors and older recordings return no transcript.
    if value is None:
        return ()
    if not isinstance(value, list):
        raise OrnoError("Orno sent a transcript that is not a list")
    return tuple(
        _chat_message(message, f"transcript[{index}]")
        for index, message in enumerate(value)
    )


def _effort(value: JsonValue) -> EffortResolution | None:
    # The engine omits effort when the agent sets none.
    if value is None:
        return None
    effort = json_object(value, "effort")
    requested = effort.get("requested")
    resolved = effort.get("resolved")
    if requested not in get_args(Effort) or not (
        resolved is None or isinstance(resolved, str)
    ):
        raise OrnoError(f"Orno sent an invalid effort {value!r}")
    return {"requested": cast(Effort, requested), "resolved": resolved}


def _check_on_delta(on_delta: object) -> DeltaCallback:
    if not callable(on_delta):
        raise TypeError("on_delta must be callable")
    target: object = on_delta
    while isinstance(target, (partial, MethodType)):
        target = target.func if isinstance(target, partial) else target.__func__
    # Deltas are delivered inline from the read loop, which cannot await or iterate them.
    for function in (target, type(target).__call__, type(on_delta).__call__):
        if inspect.iscoroutinefunction(function):
            raise TypeError(
                "on_delta must be a regular function, not a coroutine function"
            )
        if inspect.isgeneratorfunction(function) or inspect.isasyncgenfunction(
            function
        ):
            raise TypeError("on_delta must be a regular function, not a generator")
    return cast(DeltaCallback, on_delta)


class _Calls:
    def __init__(self, dispatch: Dispatch) -> None:
        self._dispatch = dispatch

    def command(self, name: str) -> CommandCall:
        async def invoke(
            args: Sequence[str] = (), **options: Unpack[CommandOptions]
        ) -> CommandResult:
            arguments = list(args)
            if isinstance(args, (str, bytes)) or not all(
                isinstance(arg, str) for arg in arguments
            ):
                raise TypeError("args must be a sequence of strings")
            payload = _execution_payload(options)
            payload["args"] = arguments
            if "stdin" in options:
                payload["stdin"] = options["stdin"]
            if "env" in options:
                payload["env"] = dict(options["env"])
            value = await self._dispatch(_request("cmd", name, payload, options))
            result = json_object(value, "command result")
            return CommandResult(
                ok=field(result, "ok", bool),
                exit_code=optional_field(result, "exit_code", int),
                signal=optional_field(result, "signal", int),
                timed_out=field(result, "timed_out", bool),
                stdout=field(result, "stdout", str),
                stderr=field(result, "stderr", str),
            )

        return invoke

    def agent(self, name: str) -> AgentCall:
        async def invoke(prompt: str, **options: Unpack[AgentOptions]) -> AgentResult:
            on_delta = (
                _check_on_delta(options["on_delta"]) if "on_delta" in options else None
            )
            payload = _execution_payload(options)
            payload["prompt"] = prompt
            if "input" in options:
                payload["input"] = options["input"]
            if "history" in options:
                payload["history"] = list(options["history"])
            value = await self._dispatch(
                _request("agent", name, payload, options), on_delta=on_delta
            )
            result = json_object(value, "agent result")
            usage = json_object(result.get("usage"), "token usage")
            cost = usage.get("cost_usd")
            if cost is not None and (
                isinstance(cost, bool) or not isinstance(cost, (int, float))
            ):
                raise OrnoError("Orno sent an invalid cost")
            return AgentResult(
                text=field(result, "text", str),
                json=result.get("json"),
                state=MappingProxyType(json_object(result.get("state"), "agent state")),
                usage=TokenUsage(
                    input_tokens=field(usage, "input_tokens", int),
                    output_tokens=field(usage, "output_tokens", int),
                    cost_usd=cost,
                    total_tokens=optional_field(usage, "total_tokens", int),
                    cache_read_tokens=optional_field(usage, "cache_read_tokens", int),
                    cache_write_tokens=optional_field(usage, "cache_write_tokens", int),
                ),
                effort=_effort(result.get("effort")),
                finish_reason=optional_field(result, "finish_reason", str),
                transcript=_transcript(result.get("transcript")),
            )

        return invoke

    async def worktree(self, name: str, **options: Unpack[WorktreeOptions]) -> Worktree:
        payload = {"name": name, "base": options.get("base", "HEAD")}
        value = await self._dispatch(_request("worktree", "worktree", payload, options))
        result = json_object(value, "worktree")
        return Worktree(
            name=field(result, "name", str),
            path=field(result, "path", str),
            branch=field(result, "branch", str),
            base=field(result, "base", str),
            base_sha=field(result, "base_sha", str),
        )

    async def merge(
        self, into: str, branches: Sequence[Worktree], **options: Unpack[MergeOptions]
    ) -> MergeResult:
        payload: dict[str, object] = {
            "into": into,
            "branches": [
                {"name": branch.name, "path": branch.path, "base_sha": branch.base_sha}
                for branch in branches
            ],
        }
        if "verify" in options:
            payload["verify"] = options["verify"]
        if "message" in options:
            payload["message"] = options["message"]
        value = await self._dispatch(_request("merge", "merge", payload, options))
        result = json_object(value, "merge result")
        results = result.get("results")
        if not isinstance(results, list):
            raise OrnoError("Orno sent invalid merge results")
        return MergeResult(
            into=field(result, "into", str),
            head_sha=field(result, "head_sha", str),
            results=tuple(_merge_branch_result(branch) for branch in results),
        )


CallT = TypeVar("CallT")


class _CallTable(Mapping[str, CallT]):
    """Read-only calls by name; a miss names the declared ones in plan order."""

    __slots__ = ("_calls", "_kind")

    def __init__(self, kind: str, calls: dict[str, CallT]) -> None:
        self._kind = kind
        self._calls = calls

    def __getitem__(self, name: str) -> CallT:
        try:
            return self._calls[name]
        except KeyError:
            declared = ", ".join(self._calls) or "none"
            raise KeyError(
                f"unknown {self._kind} {name!r}; declared: {declared}"
            ) from None

    def __iter__(self) -> Iterator[str]:
        return iter(self._calls)

    def __len__(self) -> int:
        return len(self._calls)


def create_run_context(
    base: PlanContext,
    plan: PlanSpec,
    dispatch: Dispatch,
) -> RunContext:
    calls = _Calls(dispatch)
    git = plan.get("git") is not None
    return RunContext(
        env=base.env,
        run=base.run,
        cmd=_CallTable(
            "command", {name: calls.command(name) for name in plan.get("commands", {})}
        ),
        agent=_CallTable(
            "agent", {name: calls.agent(name) for name in plan.get("agents", {})}
        ),
        worktree=WorktreeContext(calls.worktree) if git else None,
        merge=calls.merge if git else None,
    )
