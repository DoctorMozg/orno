"""Characterization and unit tests for internal Python SDK seams."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from typing import cast

import pytest

from orno import (
    HookContext,
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
)
from orno._deadline import _RunDeadline
from orno._options import parse_options
from orno._protocol import EngineFrame, decode_frame, encode_frame
from orno._results import (
    chat_message,
    decode_agent_result,
    decode_command_result,
    decode_merge_result,
    decode_worktree,
    effort,
    transcript,
)
from orno._session import _Session


class _FakeTransport:
    """In-memory WorkerTransport driving `_Session` with zero subprocesses."""

    def __init__(self, incoming: list[EngineFrame | None]) -> None:
        self._incoming: asyncio.Queue[EngineFrame | None] = asyncio.Queue()
        for frame in incoming:
            self._incoming.put_nowait(frame)
        self.sent: list[dict[str, JsonValue]] = []
        self.disconnected = False
        self.closed = False

    def push(self, frame: EngineFrame | None) -> None:
        self._incoming.put_nowait(frame)

    def elapsed(self) -> float:
        return 0.1

    async def read(self) -> EngineFrame | None:
        return await self._incoming.get()

    async def send(self, frame: Mapping[str, object]) -> None:
        await self.write(encode_frame(frame))

    def send_nowait(self, frame: Mapping[str, object]) -> None:
        self.enqueue(encode_frame(frame))

    def enqueue(self, frame: bytes) -> None:
        for line in frame.splitlines():
            self.sent.append(cast(dict[str, JsonValue], json.loads(line)))

    async def drain(self) -> None:
        await asyncio.sleep(0)

    async def write(self, frame: bytes) -> None:
        self.enqueue(frame)
        await self.drain()

    def disconnect(self) -> None:
        self.disconnected = True

    async def close(self) -> int | None:
        self.closed = True
        return 0

    def failure_message(self, status: int | None) -> str:
        return f"fake worker exited with {status}"


def _minimal_run_finished() -> EngineFrame:
    return decode_frame(
        json.dumps(
            {
                "type": "event",
                "event": {
                    "schema_version": 10,
                    "seq": 1,
                    "timestamp": "2026-12-26T00:00:00Z",
                    "event": {
                        "type": "run_finished",
                        "run_id": "run_fake",
                        "ok": True,
                        "failed_nodes": [],
                        "usage": {
                            "input_tokens": 0,
                            "output_tokens": 0,
                            "total_tokens": 0,
                            "cache_read_tokens": 0,
                            "cache_write_tokens": 0,
                            "cost_usd": 0.0,
                            "llm_calls": 0,
                        },
                    },
                },
            }
        ).encode()
    )


def test_session_characterizes_tool_call_and_hook_after_per_call_cancel() -> None:
    """Characterizes current Python SDK behavior (S9): unlike TS, Python does not
    filter late `tool_call` or `hook` frames by cancelled node ID."""
    tool_calls: list[str] = []
    hook_calls: list[str] = []

    def lookup(args: dict[str, JsonValue]) -> JsonValue:
        tool_calls.append(str(args.get("q")))
        return "answer"

    def before_llm(ctx: HookContext, _kind: str) -> None:
        hook_calls.append(ctx.node_id)

    transport = _FakeTransport(
        [
            decode_frame(
                json.dumps(
                    {
                        "type": "ready",
                        "run_id": "run_fake",
                        "version": "3.0.0",
                        "protocol": 1,
                        "capabilities": ["cancel", "deltas", "hooks", "tape"],
                    }
                ).encode()
            ),
            decode_frame(json.dumps({"type": "started"}).encode()),
        ]
    )

    _, _, options = parse_options(
        cwd=None,
        env=None,
        secrets=None,
        on_event=None,
        on_event_error="log",
        timeout_secs=5.0,
        max_parallel=None,
        excerpt_bytes=None,
        max_node_output_bytes=None,
        tools={"lookup": lookup},
        hooks={"before_llm_call": before_llm},
        record=None,
        replay=None,
        resume=None,
    )

    def plan(_ctx: PlanContext) -> PlanSpec:
        return {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {
                "helper": {
                    "model": "m",
                    "provider": "openai",
                    "policy": {
                        "max_iterations": 1,
                        "max_total_tokens": 100,
                        "max_tool_calls": 0,
                        "max_subagent_depth": 0,
                        "allow_mutations": False,
                        "allow_network": False,
                    },
                }
            },
            "callback_tools": {
                "lookup": {
                    "description": "lookup",
                    "input_schema": {"type": "object"},
                    "effect": "read_only",
                }
            },
        }

    async def callback(ctx: RunContext) -> str:
        task = asyncio.create_task(ctx.agent["helper"]("hello"))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # Push late tool_call and hook frames for helper#1 after per-call cancel.
        transport.push(
            decode_frame(
                json.dumps(
                    {
                        "type": "tool_call",
                        "id": 10,
                        "tool": "lookup",
                        "args": {"q": "late"},
                        "agent_node_id": "helper#1",
                    }
                ).encode()
            )
        )
        transport.push(
            decode_frame(
                json.dumps(
                    {
                        "type": "hook",
                        "id": 11,
                        "hook": "before_llm_call",
                        "node_id": "helper#1",
                        "agent_name": "helper",
                        "depth": 0,
                        "iteration": 0,
                        "llm_call": "turn",
                    }
                ).encode()
            )
        )
        transport.push(
            decode_frame(
                json.dumps(
                    {
                        "type": "reply",
                        "id": 1,
                        "ok": False,
                        "value": {
                            "kind": "cancelled",
                            "message": "cancelled",
                            "node_id": "helper#1",
                        },
                    }
                ).encode()
            )
        )
        # Let reader dispatch the late frames before finish stops hooks.
        for _ in range(5):
            await asyncio.sleep(0)
        transport.push(_minimal_run_finished())
        transport.push(
            decode_frame(json.dumps({"type": "finished", "ok": True}).encode())
        )
        return "done"

    result = asyncio.run(
        _Session(transport, options.hooks).run(plan, callback, options)
    )
    assert result.output == "done"
    assert any(
        frame.get("type") == "cancel" and frame.get("id") == 1
        for frame in transport.sent
    )
    # Current Python behavior dispatches both late frames without node-level filtering.
    assert tool_calls == ["late"]
    assert hook_calls == ["helper#1"]


def test_run_deadline_ignores_non_int_budget_timeout_secs() -> None:
    """Characterizes Python's int-only budget.timeout_secs check (vs TS number)."""
    spec = cast(PlanSpec, {"budget": {"max_agent_calls": 1, "timeout_secs": 1.5}})
    deadline = _RunDeadline.arm(spec, requested=None, armed_at=0.0)
    assert deadline.budget is None
    assert deadline.timeout == 60


@pytest.mark.parametrize(
    ("kwargs", "exc_type", "kind"),
    [
        ({"cwd": 123}, TypeError, None),
        ({"secrets": ["not-a-map"]}, TypeError, None),
        ({"secrets": {"": "v"}}, ValueError, None),
        ({"secrets": {"A=B": "v"}}, ValueError, None),
        ({"on_event_error": "ignore"}, ValueError, None),
        ({"on_event": "not-callable"}, TypeError, None),
        ({"timeout_secs": 0}, ValueError, None),
        ({"timeout_secs": True}, ValueError, None),
        ({"tools": {"t": 42}}, TypeError, None),
        ({"hooks": {"unknown_hook": lambda: None}}, ValueError, None),
        ({"record": "   "}, OrnoError, "invalid_options"),
        ({"record": "a.ndjson", "replay": "b.ndjson"}, OrnoError, "invalid_options"),
        ({"replay": "a.ndjson", "resume": "b.ndjson"}, OrnoError, "invalid_options"),
        (
            {"record": "same.ndjson", "resume": "./same.ndjson"},
            OrnoError,
            "invalid_options",
        ),
    ],
)
def test_parse_options_error_taxonomy(
    kwargs: dict[str, object], exc_type: type[Exception], kind: str | None
) -> None:
    defaults: dict[str, object] = {
        "cwd": None,
        "env": None,
        "secrets": None,
        "on_event": None,
        "on_event_error": "log",
        "timeout_secs": None,
        "max_parallel": None,
        "excerpt_bytes": None,
        "max_node_output_bytes": None,
        "tools": None,
        "hooks": None,
        "record": None,
        "replay": None,
        "resume": None,
    }
    defaults.update(kwargs)
    with pytest.raises(exc_type) as exc_info:
        parse_options(**defaults)  # type: ignore[arg-type]
    if kind is not None:
        assert isinstance(exc_info.value, OrnoError)
        assert exc_info.value.kind == kind


def test_chat_message_characterizes_transcript_strictness() -> None:
    """Characterizes current `_results.chat_message` strictness before any merge
    with `_hook_frames._tool_result`: extra keys and unvalidated `images` survive."""
    tool_result = chat_message(
        {"role": "tool_result", "call_id": "c1", "content": "ok", "images": "raw"},
        "transcript[0]",
    )
    assert tool_result["role"] == "tool_result"
    assert cast(dict[str, object], tool_result)["images"] == "raw"

    tool_calls = chat_message(
        {
            "role": "tool_calls",
            "calls": [
                {
                    "call_id": "c1",
                    "fn_name": "read",
                    "fn_arguments": {},
                    "extra_key": True,
                }
            ],
        },
        "transcript[1]",
    )
    assert tool_calls["role"] == "tool_calls"
    calls = cast(list[dict[str, object]], cast(dict[str, object], tool_calls)["calls"])
    assert calls[0]["extra_key"] is True


def test_decode_worktree_and_merge_result_paths() -> None:
    wt = decode_worktree(
        {
            "name": "worker",
            "path": "/tmp/wt",
            "branch": "orno/worker",
            "base": "HEAD",
            "base_sha": "abc123",
        }
    )
    assert (wt.name, wt.path, wt.branch, wt.base, wt.base_sha) == (
        "worker",
        "/tmp/wt",
        "orno/worker",
        "HEAD",
        "abc123",
    )

    merged = decode_merge_result(
        {
            "into": "main",
            "head_sha": "def456",
            "results": [
                {"name": "worker", "status": "merged", "sha": "def456"},
                {
                    "name": "other",
                    "status": "verify_failed",
                    "stderr_tail": "test failed",
                },
            ],
        }
    )
    assert merged.into == "main"
    assert merged.head_sha == "def456"
    assert len(merged.results) == 2
    assert merged.results[0].status == "merged"
    assert merged.results[0].sha == "def456"
    assert merged.results[1].status == "verify_failed"
    assert merged.results[1].stderr_tail == "test failed"

    with pytest.raises(OrnoError, match="invalid merge results"):
        decode_merge_result({"into": "main", "head_sha": "abc", "results": "bad"})
    with pytest.raises(OrnoError, match="invalid merge status"):
        decode_merge_result(
            {
                "into": "main",
                "head_sha": "abc",
                "results": [{"name": "w", "status": "unknown"}],
            }
        )


def test_decode_results_validation_errors() -> None:
    cmd = decode_command_result(
        {
            "ok": True,
            "exit_code": 0,
            "signal": None,
            "timed_out": False,
            "stdout": "hi",
            "stderr": "",
        }
    )
    assert cmd.ok and cmd.stdout == "hi"

    assert transcript(None) == ()
    assert effort(None) is None
    assert effort({"requested": "HIGH", "resolved": "high"}) == {
        "requested": "HIGH",
        "resolved": "high",
    }

    with pytest.raises(OrnoError, match="transcript that is not a list"):
        transcript("bad")
    with pytest.raises(OrnoError, match="invalid effort"):
        effort({"requested": "bogus", "resolved": None})
    with pytest.raises(OrnoError, match="invalid cost"):
        decode_agent_result(
            {
                "text": "ok",
                "state": {},
                "usage": {"input_tokens": 1, "output_tokens": 2, "cost_usd": True},
            }
        )
    with pytest.raises(OrnoError, match="unknown role"):
        chat_message({"role": "system", "content": "nope"}, "transcript[0]")
    with pytest.raises(OrnoError, match="without a 'calls' list"):
        chat_message({"role": "tool_calls", "calls": "bad"}, "transcript[0]")
    with pytest.raises(OrnoError, match="without 'fn_arguments'"):
        chat_message(
            {
                "role": "tool_calls",
                "calls": [{"call_id": "1", "fn_name": "read"}],
            },
            "transcript[0]",
        )
    with pytest.raises(OrnoError, match="'reasoning' is not a list"):
        chat_message(
            {"role": "assistant", "content": "hi", "reasoning": "bad"},
            "transcript[0]",
        )
    with pytest.raises(OrnoError, match="'raw' is not a list"):
        chat_message(
            {"role": "assistant", "content": "hi", "raw": "bad"},
            "transcript[0]",
        )
    with pytest.raises(OrnoError, match="without 'data'"):
        chat_message(
            {
                "role": "assistant",
                "content": "hi",
                "raw": [{"provider": "openai", "model": "m"}],
            },
            "transcript[0]",
        )
