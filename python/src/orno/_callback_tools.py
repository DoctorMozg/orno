"""Callback tool validation, adaptation, and task execution server."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import TypeAlias, cast

from ._protocol import ToolCall, encode_frame
from ._types import JsonValue, OrnoError, PlanSpec

_LOG = logging.getLogger("orno._run")


@dataclass(frozen=True, slots=True)
class CallbackToolContext:
    """The agent node that requested a callback tool."""

    agent_node_id: str


# JsonValue is a recursive string alias, so the return union stays a forward reference.
_ArgsOnlyCallbackTool: TypeAlias = Callable[
    [dict[str, JsonValue]], "JsonValue | Awaitable[JsonValue]"
]
_ContextCallbackTool: TypeAlias = Callable[
    [dict[str, JsonValue], CallbackToolContext], "JsonValue | Awaitable[JsonValue]"
]
CallbackToolFn: TypeAlias = _ArgsOnlyCallbackTool | _ContextCallbackTool


def adapt_tool(handler: CallbackToolFn) -> _ContextCallbackTool:
    try:
        signature = inspect.signature(handler)
    except (TypeError, ValueError):
        # Some built-ins expose no signature. Keep their original calling convention.
        signature = None
    if signature is not None:
        try:
            signature.bind({})
        except TypeError:
            signature.bind({}, CallbackToolContext(""))
            return cast(_ContextCallbackTool, handler)

    args_only = cast(_ArgsOnlyCallbackTool, handler)

    def invoke(
        args: dict[str, JsonValue], _context: CallbackToolContext
    ) -> "JsonValue | Awaitable[JsonValue]":
        return args_only(args)

    return invoke


def tool_map(tools: object) -> Mapping[str, _ContextCallbackTool]:
    if not isinstance(tools, Mapping):
        raise TypeError(
            f"tools must map callback tool names to functions, got {type(tools).__name__}"
        )
    checked: dict[str, _ContextCallbackTool] = {}
    for name, handler in cast(Mapping[object, object], tools).items():
        if not isinstance(name, str):
            raise TypeError(f"tool names must be strings, got {type(name).__name__}")
        if not callable(handler):
            raise TypeError(f"tool {name!r} must be callable")
        checked[name] = adapt_tool(cast(CallbackToolFn, handler))
    return MappingProxyType(checked)


def check_tools(spec: PlanSpec, tools: Mapping[str, _ContextCallbackTool]) -> None:
    """Every declared callback tool needs a handler, and every handler a declaration."""
    declared_tools = spec.get("callback_tools")
    declared = set(declared_tools) if isinstance(declared_tools, dict) else set()
    missing = sorted(declared - set(tools))
    extra = sorted(set(tools) - declared)
    if not missing and not extra:
        return
    problems = []
    if missing:
        problems.append(f"no handler in tools= for callback_tools {missing}")
    if extra:
        problems.append(f"tools= handlers {extra} have no callback_tools declaration")
    raise ValueError("The tools do not match the plan: " + "; ".join(problems))


class _ToolServer:
    """Runs host callback tools requested by the worker and tracks their tasks."""

    def __init__(self, write: Callable[[bytes], Awaitable[None]]) -> None:
        self._write = write
        self._tools: Mapping[str, _ContextCallbackTool] = MappingProxyType({})
        self._tasks: set[asyncio.Task[None]] = set()

    def configure(self, tools: Mapping[str, _ContextCallbackTool]) -> None:
        self._tools = tools

    def start(self, call: ToolCall) -> None:
        task = asyncio.create_task(self._call_tool(call))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def cancel_pending(self) -> list[asyncio.Task[None]]:
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        return tasks

    async def _call_tool(self, call: ToolCall) -> None:
        name = call["tool"]
        try:
            candidate = self._tools[name](
                call["args"], CallbackToolContext(call["agent_node_id"])
            )
            content = await candidate if isinstance(candidate, Awaitable) else candidate
            reply = encode_frame(
                {
                    "type": "tool_result",
                    "id": call["id"],
                    "ok": True,
                    "content": content,
                }
            )
        except Exception as exc:
            _LOG.warning(
                "Callback tool %r raised; the model receives the error",
                name,
                exc_info=True,
            )
            reply = encode_frame(
                {
                    "type": "tool_result",
                    "id": call["id"],
                    "ok": False,
                    "content": f"{type(exc).__name__}: {exc}",
                }
            )
        try:
            await self._write(reply)
        except OrnoError:
            _LOG.debug("Orno ended before callback tool %r answered", name)
