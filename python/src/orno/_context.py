"""Typed call factories for an Orno run."""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Protocol, Unpack, cast

from ._protocol import (
    CallMetadata,
    CallRequest,
    HostKind,
    field,
    json_object,
    optional_field,
)
from ._events import MergeStatus
from ._types import (
    AgentResult,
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


class _Calls:
    def __init__(self, dispatch: Callable[[CallRequest], Awaitable[JsonValue]]) -> None:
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
            payload = _execution_payload(options)
            payload["prompt"] = prompt
            if "input" in options:
                payload["input"] = options["input"]
            value = await self._dispatch(_request("agent", name, payload, options))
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
                ),
                finish_reason=optional_field(result, "finish_reason", str),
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


def create_run_context(
    base: PlanContext,
    plan: PlanSpec,
    dispatch: Callable[[CallRequest], Awaitable[JsonValue]],
) -> RunContext:
    calls = _Calls(dispatch)
    git = plan.get("git") is not None
    return RunContext(
        env=base.env,
        run=base.run,
        cmd=MappingProxyType(
            {name: calls.command(name) for name in plan.get("commands", {})}
        ),
        agent=MappingProxyType(
            {name: calls.agent(name) for name in plan.get("agents", {})}
        ),
        worktree=WorktreeContext(calls.worktree) if git else None,
        merge=calls.merge if git else None,
    )
