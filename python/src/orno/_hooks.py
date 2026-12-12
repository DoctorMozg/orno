"""Loop hooks for the native worker."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from traceback import walk_tb
from typing import TYPE_CHECKING, Literal, TypeAlias, TypedDict, cast

from ._types import ChatToolCall, JsonValue, OrnoError, RawBlock, ToolResultMessage

if TYPE_CHECKING:
    from ._protocol import Hook

_LOG = logging.getLogger(__name__)


class HookAbort(Exception):
    """Abort the agent call with a reason returned to the caller."""

    def __init__(self, reason: str) -> None:
        if not isinstance(reason, str):
            raise TypeError("HookAbort reason must be a string")
        super().__init__(reason)
        self.reason: str = reason


@dataclass(frozen=True, slots=True)
class HookContext:
    """The root node and the agent iteration that reached a hook."""

    node_id: str
    agent_name: str
    depth: int
    iteration: int


LlmCallKind: TypeAlias = Literal["turn", "summary", "other"]


@dataclass(frozen=True, slots=True)
class AssistantTurn:
    """The model response before any of its tool calls run."""

    content: str
    calls: tuple[ChatToolCall, ...]
    reasoning: tuple[JsonValue, ...]
    raw: tuple[RawBlock, ...]


class LoopHooks(TypedDict, total=False):
    """Handlers that allow by returning and abort by raising HookAbort."""

    before_llm_call: Callable[[HookContext, LlmCallKind], None | Awaitable[None]]
    before_dispatch: Callable[[HookContext, AssistantTurn], None | Awaitable[None]]
    after_result: Callable[
        [HookContext, ChatToolCall, ToolResultMessage], None | Awaitable[None]
    ]


def _hook_map(hooks: object) -> LoopHooks:
    if hooks is None:
        return {}
    if not isinstance(hooks, Mapping):
        raise TypeError(f"hooks must be a mapping, got {type(hooks).__name__}")
    checked: dict[str, object] = {}
    for name, handler in cast(Mapping[object, object], hooks).items():
        if not isinstance(name, str) or name not in LoopHooks.__optional_keys__:
            raise ValueError(f"unknown hook {name!r}")
        if not callable(handler):
            raise TypeError(f"hook {name!r} must be callable")
        checked[name] = handler
    return cast(LoopHooks, checked)


def _exception_reason(error: BaseException) -> str:
    try:
        message = str(error)
    except (Exception, asyncio.CancelledError):
        message = "exception message unavailable"
    return "".join((type(error).__name__, ": ", message))


def _hook_failure_locations(error: BaseException) -> str:
    try:
        return " -> ".join(
            f"{frame.f_code.co_name}:{line}"
            for frame, line in walk_tb(error.__traceback__)
        )
    except (Exception, asyncio.CancelledError):
        return "unavailable"


def _warn_hook_failure(kind: str, locations: str) -> None:
    try:
        _LOG.warning(
            "Hook %r raised. The agent call is aborted. Traceback: %s", kind, locations
        )
    except (Exception, asyncio.CancelledError):
        # A failure in diagnostics must preserve the abort reply.
        return


class _HookRunner:
    def __init__(
        self,
        hooks: LoopHooks,
        send: Callable[[Mapping[str, object]], Awaitable[None]],
    ) -> None:
        self._hooks = hooks
        self._send = send
        self._tasks: set[asyncio.Task[None]] = set()
        self._stopped = False

    def start(self, frame: Hook) -> None:
        kind = frame["hook"]
        if kind not in self._hooks:
            raise OrnoError(
                f"Orno requested the unregistered hook {kind!r}",
                kind="protocol",
                details={"kind": "protocol"},
            )
        task = asyncio.create_task(self._answer(frame))
        self._tasks.add(task)
        task.add_done_callback(self._task_done)

    def _task_done(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            _LOG.warning("Could not complete an SDK hook reply")

    async def _answer(self, frame: Hook) -> None:
        context = frame["context"]
        reason: str | None = None
        failure_locations: str | None = None
        try:
            if frame["hook"] == "before_llm_call":
                result = self._hooks["before_llm_call"](context, frame["llm_call"])
            elif frame["hook"] == "before_dispatch":
                result = self._hooks["before_dispatch"](context, frame["turn"])
            else:
                result = self._hooks["after_result"](
                    context, frame["call"], frame["result"]
                )
            if inspect.isawaitable(result):
                await result
        except HookAbort as exc:
            reason = exc.reason
        except (Exception, asyncio.CancelledError) as exc:
            # A cancelled handler fails closed while the worker still needs an answer.
            if self._stopped and isinstance(exc, asyncio.CancelledError):
                raise
            reason = _exception_reason(exc)
            failure_locations = _hook_failure_locations(exc)
        if failure_locations is not None:
            # A logging failure must not chain to the original hook exception.
            _warn_hook_failure(frame["hook"], failure_locations)
        if self._stopped:
            return
        reply: dict[str, int | str] = {"type": "hook_result", "id": frame["id"]}
        if reason is not None:
            # The worker accepts Unicode scalars; preserve lone surrogates as text.
            reply["abort"] = str.encode(reason, "utf-8", "backslashreplace").decode()
        try:
            await self._send(reply)
        except OrnoError:
            _LOG.debug("Orno ended before hook %r answered", frame["hook"])

    def stop(self) -> None:
        self._stopped = True
        for task in self._tasks:
            task.cancel()

    async def wait(self, timeout: float) -> None:
        if not self._tasks:
            return
        _, pending = await asyncio.wait(self._tasks, timeout=timeout)
        if pending:
            _LOG.warning(
                "%d SDK hook task(s) did not finish during shutdown", len(pending)
            )
