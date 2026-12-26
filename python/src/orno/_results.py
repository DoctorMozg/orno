"""Reply decoding for command, agent, worktree, and merge calls."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import cast, get_args

from ._events import Effort, EffortResolution, MergeStatus
from ._protocol import field, json_object, optional_field
from ._types import (
    AgentResult,
    ChatMessage,
    CommandResult,
    JsonValue,
    MergeBranchResult,
    MergeResult,
    OrnoError,
    TokenUsage,
    Worktree,
)


def merge_branch_result(value: JsonValue) -> MergeBranchResult:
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


def chat_message(value: JsonValue, where: str) -> ChatMessage:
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


def transcript(value: JsonValue) -> tuple[ChatMessage, ...]:
    # Custom executors and older recordings return no transcript.
    if value is None:
        return ()
    if not isinstance(value, list):
        raise OrnoError("Orno sent a transcript that is not a list")
    return tuple(
        chat_message(message, f"transcript[{index}]")
        for index, message in enumerate(value)
    )


def effort(value: JsonValue) -> EffortResolution | None:
    # The engine omits effort when the agent sets none.
    if value is None:
        return None
    effort_obj = json_object(value, "effort")
    requested = effort_obj.get("requested")
    resolved = effort_obj.get("resolved")
    if requested not in get_args(Effort) or not (
        resolved is None or isinstance(resolved, str)
    ):
        raise OrnoError(f"Orno sent an invalid effort {value!r}")
    return {"requested": cast(Effort, requested), "resolved": resolved}


def decode_command_result(value: JsonValue) -> CommandResult:
    result = json_object(value, "command result")
    return CommandResult(
        ok=field(result, "ok", bool),
        exit_code=optional_field(result, "exit_code", int),
        signal=optional_field(result, "signal", int),
        timed_out=field(result, "timed_out", bool),
        stdout=field(result, "stdout", str),
        stderr=field(result, "stderr", str),
    )


def decode_agent_result(value: JsonValue) -> AgentResult:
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
        effort=effort(result.get("effort")),
        finish_reason=optional_field(result, "finish_reason", str),
        transcript=transcript(result.get("transcript")),
    )


def decode_worktree(value: JsonValue) -> Worktree:
    result = json_object(value, "worktree")
    return Worktree(
        name=field(result, "name", str),
        path=field(result, "path", str),
        branch=field(result, "branch", str),
        base=field(result, "base", str),
        base_sha=field(result, "base_sha", str),
    )


def decode_merge_result(value: JsonValue) -> MergeResult:
    result = json_object(value, "merge result")
    results = result.get("results")
    if not isinstance(results, list):
        raise OrnoError("Orno sent invalid merge results")
    return MergeResult(
        into=field(result, "into", str),
        head_sha=field(result, "head_sha", str),
        results=tuple(merge_branch_result(branch) for branch in results),
    )
