"""Typed call factories for an Orno run."""

import inspect
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from types import MethodType
from typing import Protocol, TypeVar, Unpack, cast

from ._protocol import (
    CallMetadata,
    CallRequest,
    DeltaCallback as DeltaCallback,
    Dispatch,
    HostKind,
    StreamDelta as StreamDelta,
)
from ._results import (
    decode_agent_result,
    decode_command_result,
    decode_merge_result,
    decode_worktree,
)
from ._types import (
    AgentResult,
    ChatMessage,
    CommandResult,
    MergeResult,
    OutputValue,
    PlanContext,
    PlanSpec,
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
            return decode_command_result(value)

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
            return decode_agent_result(value)

        return invoke

    async def worktree(self, name: str, **options: Unpack[WorktreeOptions]) -> Worktree:
        payload = {"name": name, "base": options.get("base", "HEAD")}
        value = await self._dispatch(_request("worktree", "worktree", payload, options))
        return decode_worktree(value)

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
        return decode_merge_result(value)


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
