"""Option validation and normalization for `orno.run()`."""

from __future__ import annotations

import inspect
import math
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal, TypeAlias, cast

from ._callback_tools import CallbackToolFn, _ContextCallbackTool, tool_map
from ._context import RunContext
from ._hooks import LoopHooks, _hook_map
from ._types import EventEnvelope, OrnoError, OutputT, PlanContext, PlanSpec
from ._worker import PathInput

Plan: TypeAlias = Callable[[PlanContext], PlanSpec]
RunCallback: TypeAlias = Callable[[RunContext], OutputT | Awaitable[OutputT]]
EventCallback: TypeAlias = Callable[[EventEnvelope], None]
EventErrorPolicy: TypeAlias = Literal["log", "raise"]


@dataclass(frozen=True, slots=True)
class _Options:
    env: Mapping[str, str]
    secrets: Mapping[str, str]
    limits: Mapping[str, int]
    on_event: EventCallback | None
    on_event_error: EventErrorPolicy
    timeout_secs: float | None
    tools: Mapping[str, _ContextCallbackTool]
    hooks: LoopHooks
    replay: bool
    tools_explicit: bool


def secret_map(secrets: object) -> dict[str, str]:
    """Copy and check the secrets; messages name a bad secret, never its value."""
    if not isinstance(secrets, Mapping):
        raise TypeError(
            f"secrets must map secret names to values, got {type(secrets).__name__}"
        )
    checked: dict[str, str] = {}
    for name, value in cast(Mapping[object, object], secrets).items():
        if not isinstance(name, str):
            raise TypeError(f"secret names must be strings, got {type(name).__name__}")
        if not name:
            raise ValueError("a secret name is empty")
        if "=" in name:
            raise ValueError(f"secret name {name!r} contains '='")
        if not isinstance(value, str):
            raise TypeError(
                f"secret {name!r} must have a string value, got {type(value).__name__}"
            )
        checked[name] = value
    return checked


def check_on_event(on_event: EventCallback | None, policy: object) -> None:
    if policy not in ("log", "raise"):
        raise ValueError(f"on_event_error must be 'log' or 'raise', got {policy!r}")
    if on_event is None:
        return
    if not callable(on_event):
        raise TypeError("on_event must be callable")
    # Events are delivered inline from the read loop, which cannot await them.
    if inspect.iscoroutinefunction(on_event) or inspect.iscoroutinefunction(
        type(on_event).__call__
    ):
        raise TypeError("on_event must be a regular function, not a coroutine function")


def cwd_path(cwd: object) -> str | None:
    if cwd is None:
        return None
    if isinstance(cwd, bool) or not isinstance(cwd, (str, os.PathLike)):
        raise TypeError(
            f"cwd must be a str or str-backed PathLike, got {type(cwd).__name__}"
        )
    raw: object = os.fspath(cwd)
    if not isinstance(raw, str):
        raise TypeError(
            f"cwd must be a str or str-backed PathLike, got {type(raw).__name__}"
        )
    return raw


def tape_path(name: str, value: object) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, os.PathLike)):
        raise TypeError(
            f"{name} path must be a str or str-backed PathLike, "
            f"got {type(value).__name__}"
        )
    raw: object = os.fspath(value)
    if not isinstance(raw, str):
        raise TypeError(
            f"{name} path must be a str or str-backed PathLike, "
            f"got {type(raw).__name__}"
        )
    if not raw.strip() or "\x00" in raw:
        raise OrnoError(
            f"{name} path must be a non-empty path without NUL bytes",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    return raw


def tape_args(
    record: object,
    replay: object,
    resume: object,
    cwd: str | None,
) -> tuple[str, ...]:
    record_path = None if record is None else tape_path("record", record)
    replay_path = None if replay is None else tape_path("replay", replay)
    resume_path = None if resume is None else tape_path("resume", resume)
    if replay_path is not None and record_path is not None:
        raise OrnoError(
            "replay cannot be combined with record",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    if replay_path is not None and resume_path is not None:
        raise OrnoError(
            "replay cannot be combined with resume",
            kind="invalid_options",
            details={"kind": "invalid_options"},
        )
    if record_path is not None and resume_path is not None:
        base = os.path.abspath(cwd) if cwd is not None else os.getcwd()
        if os.path.normpath(os.path.join(base, record_path)) == os.path.normpath(
            os.path.join(base, resume_path)
        ):
            raise OrnoError(
                "record and resume paths must be different files",
                kind="invalid_options",
                details={"kind": "invalid_options"},
            )
    args: list[str] = []
    if record_path is not None:
        args.append(f"--record={record_path}")
    if replay_path is not None:
        args.append(f"--replay={replay_path}")
    if resume_path is not None:
        args.append(f"--resume={resume_path}")
    if not args:
        return ()
    return ("--host", "python", *args)


def parse_options(
    *,
    cwd: PathInput | None,
    env: Mapping[str, str] | None,
    secrets: Mapping[str, str] | None,
    on_event: EventCallback | None,
    on_event_error: EventErrorPolicy,
    timeout_secs: float | None,
    max_parallel: int | None,
    excerpt_bytes: int | None,
    max_node_output_bytes: int | None,
    tools: Mapping[str, CallbackToolFn] | None,
    hooks: LoopHooks | None,
    record: PathInput | None,
    replay: PathInput | None,
    resume: PathInput | None,
) -> tuple[str | None, tuple[str, ...], _Options]:
    resolved_cwd = cwd_path(cwd)
    worker_args = tape_args(record, replay, resume, resolved_cwd)
    secret_values = secret_map(MappingProxyType({}) if secrets is None else secrets)
    check_on_event(on_event, on_event_error)
    if timeout_secs is not None and (
        isinstance(timeout_secs, bool)
        or not isinstance(timeout_secs, int | float)
        or not math.isfinite(timeout_secs)
        or timeout_secs <= 0
    ):
        raise ValueError(
            f"timeout_secs must be a positive number of seconds, got {timeout_secs!r}"
        )
    # The worker checks the ranges, exactly as for the matching `orno run` flags.
    limits = {
        name: value
        for name, value in (
            ("max_parallel", max_parallel),
            ("excerpt_bytes", excerpt_bytes),
            ("max_node_output_bytes", max_node_output_bytes),
        )
        if value is not None
    }
    tool_handlers = tool_map(MappingProxyType({}) if tools is None else tools)
    options = _Options(
        env=MappingProxyType(dict(env or {})),
        secrets=MappingProxyType(secret_values),
        limits=MappingProxyType(limits),
        on_event=on_event,
        on_event_error=on_event_error,
        timeout_secs=timeout_secs,
        tools=tool_handlers,
        hooks=_hook_map(hooks),
        replay=replay is not None,
        tools_explicit=tools is not None,
    )
    return resolved_cwd, worker_args, options
