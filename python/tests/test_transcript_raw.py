import asyncio
import json

import pytest

from orno import (
    AgentResult,
    AssistantMessage,
    ChatMessage,
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RawBlock,
    RunContext,
    RunInfo,
    ToolCallsMessage,
)
from orno._context import create_run_context
from orno._protocol import CallRequest, DeltaCallback

PLAN: PlanSpec = {
    "budget": {"max_agent_calls": 2, "timeout_secs": 5},
    "agents": {
        "review": {
            "model": "claude-sonnet-4-5",
            "provider": "anthropic",
            "policy": {
                "max_iterations": 2,
                "max_total_tokens": 1000,
                "max_tool_calls": 1,
                "max_subagent_depth": 0,
                "allow_network": False,
                "allow_mutations": False,
                "max_parse_retries": 0,
            },
        }
    },
}


def _search_block() -> dict[str, JsonValue]:
    return {
        "provider": "anthropic",
        "model": "claude-sonnet-4-5",
        "data": {
            "type": "server_tool_use",
            "id": "srvtoolu_01",
            "name": "web_search",
            "input": {"query": "release date"},
        },
    }


def _raw_transcript() -> list[JsonValue]:
    return [
        {"role": "user", "content": "When do we ship?"},
        {
            "role": "tool_calls",
            "calls": [
                {
                    "call_id": "c1",
                    "fn_name": "Read",
                    "fn_arguments": {"path": "notes.txt"},
                }
            ],
            "raw": [_search_block()],
        },
        {"role": "tool_result", "call_id": "c1", "content": "ship on Friday"},
        {
            "role": "assistant",
            "content": "Friday.",
            "raw": [
                {
                    "provider": "anthropic",
                    "model": "claude-sonnet-4-5",
                    "data": {"type": "web_search_tool_result", "content": []},
                }
            ],
        },
    ]


class _FakeDispatch:
    """Answers agent calls with queued transcripts and keeps every request."""

    def __init__(self) -> None:
        self.requests: list[CallRequest] = []
        self.transcripts: list[JsonValue] = []

    async def __call__(
        self, request: CallRequest, *, on_delta: DeltaCallback | None = None
    ) -> JsonValue:
        self.requests.append(request)
        return {
            "text": "done",
            "json": None,
            "state": {},
            "usage": {"input_tokens": 3, "output_tokens": 1},
            "finish_reason": "stop",
            "transcript": self.transcripts.pop(0),
        }

    def payload(self, index: int) -> JsonValue:
        # Compare what would cross the wire to the worker, which is JSON.
        decoded: JsonValue = json.loads(json.dumps(self.requests[index]["payload"]))
        return decoded


def _with_raw(position: int, raw: JsonValue) -> list[JsonValue]:
    transcript = _raw_transcript()
    message = transcript[position]
    assert isinstance(message, dict)
    message["raw"] = raw
    return transcript


class TestTranscriptRaw:
    @pytest.fixture
    def dispatch(self) -> _FakeDispatch:
        return _FakeDispatch()

    @pytest.fixture
    def ctx(self, dispatch: _FakeDispatch) -> RunContext:
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_test"))
        return create_run_context(base, PLAN, dispatch)

    def _ask(
        self, ctx: RunContext, prompt: str, history: list[ChatMessage] | None = None
    ) -> AgentResult:
        if history is None:
            return asyncio.run(ctx.agent["review"](prompt))
        return asyncio.run(ctx.agent["review"](prompt, history=history))

    def test_result_keeps_raw_blocks_unchanged(
        self, ctx: RunContext, dispatch: _FakeDispatch
    ) -> None:
        dispatch.transcripts.append(_raw_transcript())
        result = self._ask(ctx, "When do we ship?")
        assert list(result.transcript) == _raw_transcript()

    def test_transcript_as_history_sends_raw_blocks_unchanged(
        self, ctx: RunContext, dispatch: _FakeDispatch
    ) -> None:
        dispatch.transcripts.extend([_raw_transcript(), []])
        first = self._ask(ctx, "When do we ship?")
        self._ask(ctx, "", list(first.transcript))
        payload = dispatch.payload(1)
        assert isinstance(payload, dict)
        assert payload["history"] == _raw_transcript()

    def test_typed_raw_blocks_are_sent_as_history(
        self, ctx: RunContext, dispatch: _FakeDispatch
    ) -> None:
        block: RawBlock = {
            "provider": "anthropic",
            "model": "claude-sonnet-4-5",
            "data": {"type": "server_tool_use", "id": "srvtoolu_01"},
        }
        calls: ToolCallsMessage = {
            "role": "tool_calls",
            "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {}}],
            "raw": [block],
        }
        answer: AssistantMessage = {
            "role": "assistant",
            "content": "Friday.",
            "raw": [block],
        }
        dispatch.transcripts.append([])
        self._ask(
            ctx,
            "and then?",
            [
                calls,
                {"role": "tool_result", "call_id": "c1", "content": "ok"},
                answer,
            ],
        )
        payload = dispatch.payload(0)
        assert isinstance(payload, dict)
        history = payload["history"]
        assert isinstance(history, list)
        assert history[0] == calls
        assert history[2] == answer

    @pytest.mark.parametrize(
        ("position", "raw"),
        [
            pytest.param(1, {"provider": "anthropic"}, id="tool-calls-raw-object"),
            pytest.param(3, "server_tool_use", id="assistant-raw-string"),
            pytest.param(1, ["server_tool_use"], id="entry-not-an-object"),
            pytest.param(
                3,
                [{"model": "claude-sonnet-4-5", "data": {}}],
                id="entry-without-provider",
            ),
            pytest.param(
                1,
                [{"provider": "anthropic", "model": "claude-sonnet-4-5"}],
                id="entry-without-data",
            ),
            pytest.param(
                3,
                [{"provider": "anthropic", "model": 4, "data": {}}],
                id="entry-with-non-string-model",
            ),
        ],
    )
    def test_malformed_raw_names_the_message_position(
        self,
        ctx: RunContext,
        dispatch: _FakeDispatch,
        position: int,
        raw: JsonValue,
    ) -> None:
        dispatch.transcripts.append(_with_raw(position, raw))
        with pytest.raises(OrnoError, match=rf"transcript\[{position}\]"):
            self._ask(ctx, "When do we ship?")
