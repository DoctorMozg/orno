import asyncio
import json
import os
from pathlib import Path
from typing import cast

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
    StreamDelta,
    ToolCallsMessage,
    run,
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


TOOL_REASONING: list[JsonValue] = [
    {"type": "text", "text": "I should open the notes"},
    {"type": "signature", "signature": "sig-tool"},
]
FINAL_REASONING: list[JsonValue] = [
    {"type": "text", "text": "the notes say Friday"},
    {"type": "signature", "signature": "sig-final"},
]
PROSE = "Let me read the notes first."
ANSWER = "Готово ✓ — ship on Friday"


def _reasoned_transcript() -> list[JsonValue]:
    transcript = _raw_transcript()
    calls = transcript[1]
    answer = transcript[3]
    assert isinstance(calls, dict) and isinstance(answer, dict)
    calls["content"] = PROSE
    calls["reasoning"] = TOOL_REASONING
    answer["reasoning"] = FINAL_REASONING
    return transcript


class TestTranscriptContent:
    @pytest.fixture
    def dispatch(self) -> _FakeDispatch:
        return _FakeDispatch()

    @pytest.fixture
    def ctx(self, dispatch: _FakeDispatch) -> RunContext:
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_test"))
        return create_run_context(base, PLAN, dispatch)

    def test_decoded_transcript_keeps_reasoning_and_tool_turn_prose(
        self, ctx: RunContext, dispatch: _FakeDispatch
    ) -> None:
        dispatch.transcripts.append(_reasoned_transcript())
        result = asyncio.run(ctx.agent["review"]("When do we ship?"))
        assert list(result.transcript) == _reasoned_transcript()
        for message in result.transcript:
            if message["role"] == "tool_calls":
                assert message.get("content") == PROSE
                assert message.get("reasoning") == TOOL_REASONING
            elif message["role"] == "assistant":
                assert message.get("reasoning") == FINAL_REASONING

    def test_typed_reasoning_and_prose_are_sent_as_history(
        self, ctx: RunContext, dispatch: _FakeDispatch
    ) -> None:
        calls: ToolCallsMessage = {
            "role": "tool_calls",
            "calls": [{"call_id": "c1", "fn_name": "Read", "fn_arguments": {}}],
            "content": PROSE,
            "reasoning": TOOL_REASONING,
        }
        answer: AssistantMessage = {
            "role": "assistant",
            "content": ANSWER,
            "reasoning": FINAL_REASONING,
        }
        dispatch.transcripts.append([])
        asyncio.run(
            ctx.agent["review"](
                "and then?",
                history=[
                    calls,
                    {"role": "tool_result", "call_id": "c1", "content": "ok"},
                    answer,
                ],
            )
        )
        payload = dispatch.payload(0)
        assert isinstance(payload, dict)
        history = payload["history"]
        assert isinstance(history, list)
        assert history[0] == calls
        assert history[2] == answer

    @pytest.mark.parametrize(
        ("position", "key", "value"),
        [
            pytest.param(3, "reasoning", "thinking", id="assistant-reasoning-string"),
            pytest.param(1, "content", 42, id="tool-calls-content-number"),
            pytest.param(1, "content", ["prose"], id="tool-calls-content-list"),
        ],
    )
    def test_malformed_reasoning_or_prose_names_the_message_position(
        self,
        ctx: RunContext,
        dispatch: _FakeDispatch,
        position: int,
        key: str,
        value: JsonValue,
    ) -> None:
        transcript = _reasoned_transcript()
        message = transcript[position]
        assert isinstance(message, dict)
        message[key] = value
        dispatch.transcripts.append(transcript)
        with pytest.raises(OrnoError, match=rf"transcript\[{position}\]"):
            asyncio.run(ctx.agent["review"]("When do we ship?"))


# The real worker round trip, gated like the streaming suites in test_deltas.py.

SOURCE_MODEL = "claude-sonnet-4-6"
SEARCH_CALL: dict[str, JsonValue] = {
    "provider": "anthropic",
    "model": SOURCE_MODEL,
    "data": {
        "type": "server_tool_use",
        "id": "srvtoolu_01",
        "name": "web_search",
        "input": {"query": "release date"},
    },
}
SEARCH_RESULT: dict[str, JsonValue] = {
    "provider": "anthropic",
    "model": SOURCE_MODEL,
    "data": {"type": "web_search_tool_result", "tool_use_id": "srvtoolu_01"},
}
USAGE: dict[str, JsonValue] = {
    "input_tokens": 3,
    "output_tokens": 2,
    "total_tokens": 5,
}


@pytest.fixture
def streaming_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a test-transport build; returns a scratch directory."""
    binary = os.environ.get("ORNO_STREAMING_BINARY")
    if not binary:
        pytest.skip("ORNO_STREAMING_BINARY names no test-transport worker")
    monkeypatch.setenv("ORNO_BINARY", binary)
    return tmp_path


def _agent(provider: str, model: str, tools: list[JsonValue]) -> dict[str, JsonValue]:
    return {
        "model": model,
        "provider": provider,
        "allowed_tools": tools,
        "policy": {
            "max_iterations": 3,
            "max_total_tokens": 100_000,
            "max_tool_calls": 1,
            "max_subagent_depth": 0,
            "allow_mutations": False,
            "allow_network": False,
            "max_parse_retries": 0,
        },
    }


def _round_trip_plan(root: Path) -> PlanSpec:
    review = _agent("anthropic", SOURCE_MODEL, ["Read"])
    policy = review["policy"]
    assert isinstance(policy, dict)
    policy["roots"] = [str(root)]
    return cast(
        PlanSpec,
        {
            "budget": {"max_agent_calls": 3, "timeout_secs": 30},
            "agents": {
                "review": review,
                "same_provider": _agent("anthropic", "claude-opus-4-1", []),
                "other_provider": _agent("openai", "gpt-5", []),
            },
        },
    )


def _round_trip_tape(notes: Path, *, reasoned: bool) -> list[JsonValue]:
    tool_turn: dict[str, JsonValue] = {
        "content": PROSE if reasoned else "",
        "finish_reason": "tool_calls",
        "tool_calls": [
            {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"path": str(notes)}}
        ],
        "usage": USAGE,
    }
    answer: dict[str, JsonValue] = {
        "content": ANSWER,
        "finish_reason": "stop",
        "usage": USAGE,
    }
    if reasoned:
        tool_turn["reasoning"] = TOOL_REASONING
        tool_turn["raw_blocks"] = [SEARCH_CALL]
        answer["reasoning"] = FINAL_REASONING
        answer["raw_blocks"] = [SEARCH_RESULT]
    follow_up: dict[str, JsonValue] = {
        "content": "Noted.",
        "finish_reason": "stop",
        "usage": USAGE,
    }
    return [tool_turn, answer, follow_up, follow_up]


class _RoundTrip:
    """One original call and its two follow-ups, with what the worker captured."""

    def __init__(
        self, first: AgentResult, deltas: list[StreamDelta], capture: Path
    ) -> None:
        self.first = first
        self.deltas = deltas
        self.capture = capture

    def requests(self) -> list[dict[str, JsonValue]]:
        assert self.capture.exists(), "the worker wrote no ORNO_TEST_SCRIPTED_REQUESTS"
        requests: list[dict[str, JsonValue]] = []
        for line in self.capture.read_text(encoding="utf-8").splitlines():
            decoded: JsonValue = json.loads(line)
            assert isinstance(decoded, dict), line
            requests.append(decoded)
        return requests

    def request_for(self, user_turn: str) -> dict[str, JsonValue]:
        """The first captured request whose messages carry `user_turn`."""
        wanted: JsonValue = {"role": "user", "content": user_turn}
        for request in self.requests():
            messages = request.get("messages")
            if isinstance(messages, list) and wanted in messages:
                return request
        raise AssertionError(f"no captured request carries {user_turn!r}")


def _round_trip(workdir: Path, *, streamed: bool, reasoned: bool = True) -> _RoundTrip:
    workdir.mkdir()
    notes = workdir / "notes.txt"
    notes.write_text("ship on Friday\n")
    tape = workdir / "tape.json"
    tape.write_text(json.dumps(_round_trip_tape(notes, reasoned=reasoned)))
    capture = workdir / "requests.jsonl"
    mode = "streamed" if streamed else "completed"
    deltas: list[StreamDelta] = []
    results: list[AgentResult] = []

    async def callback(ctx: RunContext) -> str:
        if streamed:
            first = await ctx.agent["review"](
                "When do we ship?", on_delta=deltas.append
            )
        else:
            first = await ctx.agent["review"]("When do we ship?")
        results.append(first)
        history = list(first.transcript)
        await ctx.agent["same_provider"](f"Same provider, {mode}?", history=history)
        await ctx.agent["other_provider"](f"Other provider, {mode}?", history=history)
        return "done"

    asyncio.run(
        run(
            lambda _: _round_trip_plan(workdir),
            callback,
            cwd=workdir,
            worker_env={
                "PATH": os.environ.get("PATH", ""),
                "ORNO_TEST_LLM_TRANSPORT": "scripted",
                "ORNO_TEST_SCRIPTED_TAPE": str(tape),
                "ORNO_TEST_SCRIPTED_REQUESTS": str(capture),
            },
            timeout_secs=60,
        )
    )
    [first] = results
    return _RoundTrip(first, deltas, capture)


def _message(messages: JsonValue, role: str) -> dict[str, JsonValue]:
    assert isinstance(messages, list), messages
    for message in messages:
        if isinstance(message, dict) and message.get("role") == role:
            return message
    raise AssertionError(f"no {role} message in {messages!r}")


def test_real_worker_transcript_round_trip(streaming_worker: Path) -> None:
    for streamed in (False, True):
        mode = "streamed" if streamed else "completed"
        trip = _round_trip(streaming_worker / mode, streamed=streamed)
        transcript: JsonValue = json.loads(json.dumps(list(trip.first.transcript)))

        assert trip.first.text == ANSWER
        for message in trip.first.transcript:
            if message["role"] == "tool_calls":
                assert message.get("content") == PROSE, mode
                assert message.get("reasoning") == TOOL_REASONING, mode
                assert message.get("raw") == [SEARCH_CALL], mode
            elif message["role"] == "assistant":
                assert message["content"] == ANSWER, mode
                assert message.get("reasoning") == FINAL_REASONING, mode
                assert message.get("raw") == [SEARCH_RESULT], mode

        same = trip.request_for(f"Same provider, {mode}?")
        assert (same["provider"], same["model"], same["prompt"]) == (
            "anthropic",
            "claude-opus-4-1",
            "",
        )
        messages = same["messages"]
        assert isinstance(messages, list) and isinstance(transcript, list)
        assert messages[:-1] == transcript, mode
        assert messages[-1] == {"role": "user", "content": f"Same provider, {mode}?"}
        calls = _message(messages, "tool_calls")
        assert calls.get("content") == PROSE, mode
        assert calls.get("reasoning") == TOOL_REASONING, mode
        assert calls.get("raw") == [SEARCH_CALL], mode
        answer = _message(messages, "assistant")
        assert answer.get("reasoning") == FINAL_REASONING, mode
        assert answer.get("raw") == [SEARCH_RESULT], mode

        other = trip.request_for(f"Other provider, {mode}?")
        assert (other["provider"], other["model"], other["prompt"]) == (
            "openai",
            "gpt-5",
            "",
        )

        if streamed:
            texts = [delta["text"] for delta in trip.deltas]
            assert "".join(texts) == PROSE + ANSWER
            assert all(delta["kind"] == "text" for delta in trip.deltas)
            joined = "".join(texts)
            assert "I should open the notes" not in joined
            assert "the notes say Friday" not in joined


def test_real_worker_omits_empty_conversation_fields(streaming_worker: Path) -> None:
    trip = _round_trip(streaming_worker / "plain", streamed=True, reasoned=False)

    calls = _message(json.loads(json.dumps(list(trip.first.transcript))), "tool_calls")
    answer = _message(json.loads(json.dumps(list(trip.first.transcript))), "assistant")
    assert {"content", "reasoning", "raw"}.isdisjoint(calls), calls
    assert {"reasoning", "raw"}.isdisjoint(answer), answer
    assert "".join(delta["text"] for delta in trip.deltas) == ANSWER
