"""Drain-phase delta cancellation, on_delta validation, and real-worker delta tests."""

from __future__ import annotations

import asyncio
import gc
import json
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal, assert_type, cast

import pytest

import orno
from fake_worker import install_fake_worker
from orno import JsonValue, PlanSpec, RunContext, run
from test_deltas import (
    STUB_PLAN,
    WAIT_SECS,
    CancelOwnCall,
    Collected,
    DeltaStub,
    Frame,
    Step,
    collector,
    delta_stub as delta_stub,
    start_self_cancelling_call,
)

if TYPE_CHECKING:
    from orno import DeltaCallback, StreamDelta

# Far above any pipe and transport buffer, so drain() cannot finish until the stub reads.
BIG_PROMPT = "x" * (4 << 20)


class Timeline(logging.Handler):
    """Records drop logs for call 1 in one list with the test's own milestones."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.marks: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if record.levelno == logging.DEBUG and "delta" in message.lower():
            if "helper#1" in message:
                self.marks.append("dropped")


class DrainStub:
    """Drives the drain fake worker; `go` releases its pre-read deltas."""

    def __init__(self, workdir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.workdir = workdir
        self.frames = workdir / "frames.jsonl"
        self.go = workdir / "go"
        self.probe = workdir / "probe"
        self.drain_started = asyncio.Event()
        self.draining_first = False
        self._monkeypatch = monkeypatch
        self._original_drain = asyncio.StreamWriter.drain

    async def watch_drain(self, writer: asyncio.StreamWriter) -> None:
        high_water = writer.transport.get_write_buffer_limits()[1]
        if (
            self.drain_started.is_set()
            or writer.transport.get_write_buffer_size() <= high_water
        ):
            await self._original_drain(writer)
            return
        self.draining_first = True
        self.drain_started.set()
        try:
            await self._original_drain(writer)
        finally:
            self.draining_first = False

    def steps(self, *steps: Step) -> None:
        self._monkeypatch.setenv("ORNO_TEST_STEPS", json.dumps(list(steps)))

    def hold_cancelled_reply(self) -> None:
        self._monkeypatch.setenv("ORNO_TEST_PROBE", str(self.probe))

    def run(self, callback: Callable[[RunContext], Awaitable[str]]) -> str:
        async def scenario() -> str:
            result = await run(lambda _: STUB_PLAN, callback, timeout_secs=WAIT_SECS)
            return result.output

        timeline = logging.getLogger("orno")
        level = timeline.level
        timeline.setLevel(logging.DEBUG)
        try:
            return asyncio.run(scenario())
        finally:
            timeline.setLevel(level)


@pytest.fixture
def drain_stub(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> DrainStub:
    workdir = install_fake_worker(monkeypatch, tmp_path, "drain")
    monkeypatch.setenv("ORNO_TEST_FRAMES", str(workdir / "frames.jsonl"))
    stub = DrainStub(workdir, monkeypatch)

    async def watch_drain(writer: asyncio.StreamWriter) -> None:
        await stub.watch_drain(writer)

    monkeypatch.setattr(asyncio.StreamWriter, "drain", watch_drain)
    return stub


@pytest.fixture
def timeline() -> Iterator[Timeline]:
    handler = Timeline()
    logger = logging.getLogger("orno")
    logger.addHandler(handler)
    try:
        yield handler
    finally:
        logger.removeHandler(handler)


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestDrainPhaseCancellation:
    @pytest.mark.parametrize(
        "uncancel",
        [
            pytest.param(False, id="cancel"),
            pytest.param(True, id="cancel-then-uncancel"),
        ],
    )
    def test_a_call_cancelled_in_drain_gets_no_second_buffered_delta(
        self, drain_stub: DrainStub, timeline: Timeline, uncancel: bool
    ) -> None:
        drain_stub.steps({"wait_file": str(drain_stub.go)}, {"deltas": ["a", "b"]})
        received: list[str] = []
        handler = CancelOwnCall(received, uncancel=uncancel)
        handler.frames = drain_stub.frames
        outcome: dict[str, bool] = {}

        def cancel_from_delta(delta: StreamDelta) -> None:
            outcome["in_drain_at_delta"] = drain_stub.draining_first
            handler(delta)

        async def call(ctx: RunContext) -> orno.AgentResult:
            try:
                return await ctx.agent["helper"](BIG_PROMPT, on_delta=cancel_from_delta)
            finally:
                timeline.marks.append("caller unwound")

        async def callback(ctx: RunContext) -> str:
            first = asyncio.create_task(call(ctx))
            handler.task = first
            async with asyncio.timeout(WAIT_SECS):
                await drain_stub.drain_started.wait()
            second = asyncio.create_task(ctx.agent["helper"]("Second"))
            await asyncio.sleep(0)
            drain_stub.go.touch()
            try:
                async with asyncio.timeout(WAIT_SECS):
                    await first
            except asyncio.CancelledError:
                outcome["cancelled"] = True
            return (await second).text

        assert drain_stub.run(callback) == "helper 2 done"
        assert received == ["a"]
        assert outcome == {"in_drain_at_delta": True, "cancelled": True}
        # The worker had not read the call frame, so the caller was still in drain().
        assert handler.call_read_by_worker == [False]
        # The reader routed (and dropped) the second delta before the caller unwound.
        assert timeline.marks == ["dropped", "caller unwound"]

    def test_a_drain_phase_callback_is_released_before_the_late_reply(
        self, drain_stub: DrainStub
    ) -> None:
        # One delta only: dispatch cleanup, not a later delta, must retire the callback.
        drain_stub.steps({"wait_file": str(drain_stub.go)}, {"deltas": ["a"]})
        drain_stub.hold_cancelled_reply()
        received: list[str] = []
        outcome: dict[str, bool] = {}

        async def callback(ctx: RunContext) -> str:
            pending = asyncio.create_task(
                start_self_cancelling_call(ctx, BIG_PROMPT, received, outcome)
            )
            async with asyncio.timeout(WAIT_SECS):
                await drain_stub.drain_started.wait()
                drain_stub.go.touch()
                handler_ref = await pending
            gc.collect()
            outcome["collectible_before_late_reply"] = handler_ref() is None
            drain_stub.probe.touch()
            return (await ctx.agent["helper"]("Again")).text

        assert drain_stub.run(callback) == "helper 2 done"
        assert received == ["a"]
        assert outcome == {"cancelled": True, "collectible_before_late_reply": True}

    def test_a_timeout_in_drain_raises_and_a_later_call_still_streams(
        self,
        drain_stub: DrainStub,
        timeline: Timeline,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        drain_stub.steps({"wait_file": str(drain_stub.go)}, {"deltas": ["a", "b"]})
        first: list[str] = []
        later: list[str] = []
        outcome: dict[str, bool] = {}

        async def timed(ctx: RunContext) -> str:
            loop = asyncio.get_running_loop()
            try:
                async with asyncio.timeout(None) as deadline:

                    def expire_on_first(delta: StreamDelta) -> None:
                        first.append(delta["text"])
                        outcome["in_drain_at_delta"] = drain_stub.draining_first
                        deadline.reschedule(loop.time())

                    await ctx.agent["helper"](BIG_PROMPT, on_delta=expire_on_first)
            except TimeoutError:
                outcome["timed_out"] = True
                timeline.marks.append("caller unwound")
            # The handled timeout restored the cancel count; this call must still stream.
            result = await ctx.agent["helper"](
                "Later", on_delta=lambda d: later.append(d["text"])
            )
            return result.text

        async def callback(ctx: RunContext) -> str:
            first_task = asyncio.create_task(timed(ctx))
            readline = asyncio.StreamReader.readline

            async def read_after_timeout(reader: asyncio.StreamReader) -> bytes:
                line = await readline(reader)
                frame = cast(Frame, json.loads(line)) if line else {}
                if (frame.get("type"), frame.get("id"), frame.get("text")) == (
                    "delta",
                    1,
                    "b",
                ):
                    # Both deltas came in one write. Let the scheduled timeout
                    # cancel the call before the reader routes the buffered delta.
                    await asyncio.sleep(0)
                    outcome["cancelling_at_second_delta"] = first_task.cancelling() > 0
                    outcome["in_drain_at_second_delta"] = drain_stub.draining_first
                return line

            monkeypatch.setattr(asyncio.StreamReader, "readline", read_after_timeout)
            async with asyncio.timeout(WAIT_SECS):
                await drain_stub.drain_started.wait()
            second = asyncio.create_task(ctx.agent["helper"]("Second"))
            await asyncio.sleep(0)
            drain_stub.go.touch()
            async with asyncio.timeout(WAIT_SECS):
                left, right = await asyncio.gather(first_task, second)
            return f"{left}, {right.text}"

        assert drain_stub.run(callback) == "helper 3 done, helper 2 done"
        assert first == ["a"]
        assert later == ["later"]
        assert outcome == {
            "in_drain_at_delta": True,
            "cancelling_at_second_delta": True,
            "in_drain_at_second_delta": True,
            "timed_out": True,
        }
        assert timeline.marks == ["dropped", "caller unwound"]


async def _async_handler(_delta: StreamDelta) -> None:
    return None


class _AsyncCallable:
    async def __call__(self, _delta: StreamDelta) -> None:
        return None


def _generator_handler(_delta: StreamDelta) -> Iterator[None]:
    yield None


async def _async_generator_handler(_delta: StreamDelta) -> AsyncIterator[None]:
    yield None


class _GeneratorCallable:
    def __call__(self, _delta: StreamDelta) -> Iterator[None]:
        yield None


class _AsyncGeneratorCallable:
    async def __call__(self, _delta: StreamDelta) -> AsyncIterator[None]:
        yield None


def _nested_partial(handler: Callable[[StreamDelta], object]) -> partial[object]:
    inner = partial(handler)
    # An instance attribute prevents functools from flattening the nested partial.
    vars(inner)["preserve_wrapper"] = True
    outer = partial(inner)
    assert outer.func is inner
    return outer


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestOnDeltaValidation:
    @pytest.mark.parametrize(
        "handler",
        [
            pytest.param(_async_handler, id="coroutine-function"),
            pytest.param(_AsyncCallable(), id="async-callable-object"),
            pytest.param(_generator_handler, id="generator-function"),
            pytest.param(_async_generator_handler, id="async-generator-function"),
            pytest.param(_GeneratorCallable(), id="generator-callable-object"),
            pytest.param(
                _AsyncGeneratorCallable(), id="async-generator-callable-object"
            ),
            pytest.param(partial(_GeneratorCallable()), id="partial-generator-object"),
            pytest.param(
                partial(_AsyncGeneratorCallable()), id="partial-async-generator-object"
            ),
            pytest.param(
                _nested_partial(_GeneratorCallable()), id="nested-partial-generator"
            ),
            pytest.param(
                _nested_partial(_AsyncGeneratorCallable()),
                id="nested-partial-async-generator",
            ),
            pytest.param("not callable", id="not-callable"),
        ],
    )
    def test_an_invalid_handler_raises_type_error_before_dispatch(
        self, delta_stub: DeltaStub, handler: object
    ) -> None:
        async def callback(ctx: RunContext) -> str:
            with pytest.raises(TypeError, match="on_delta"):
                await ctx.agent["helper"]("Go", on_delta=cast("DeltaCallback", handler))
            return "kept"

        assert delta_stub.run(callback) == "kept"
        assert delta_stub.calls() == []

    @pytest.mark.parametrize(
        "make",
        [
            pytest.param(_generator_handler, id="generator"),
            pytest.param(_async_generator_handler, id="async-generator"),
        ],
    )
    def test_a_wrapper_returning_a_generator_logs_a_warning_and_the_call_resolves(
        self,
        delta_stub: DeltaStub,
        caplog: pytest.LogCaptureFixture,
        make: Callable[[StreamDelta], object],
    ) -> None:
        delta_stub.steps({"delta": "a"}, {"delta": "b"}, {"reply": "ab"})
        seen: list[str] = []

        def wrapper(delta: StreamDelta) -> None:
            # A plain function hides the generator shape from the up-front check.
            seen.append(delta["text"])
            return cast(None, make(delta))

        async def callback(ctx: RunContext) -> str:
            return (await ctx.agent["helper"]("Go", on_delta=wrapper)).text

        with caplog.at_level(logging.WARNING, logger="orno"):
            assert delta_stub.run(callback) == "ab"

        assert seen == ["a", "b"]
        warned = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warned) == 2, [r.getMessage() for r in warned]
        assert all("on_delta" in r.getMessage() for r in warned)


def typing_checks(ctx: RunContext) -> list[Awaitable[orno.AgentResult]]:
    """Checked by mypy only; never awaited."""

    def typed(delta: StreamDelta) -> None:
        assert_type(delta["kind"], Literal["text"])
        assert_type(delta["text"], str)
        assert_type(delta["node_id"], str)

    def wrong(delta: int) -> None:
        del delta

    return [
        ctx.agent["x"]("p", on_delta=lambda d: None),
        ctx.agent["x"]("p", on_delta=typed),
        ctx.agent["x"]("p", on_delta=wrong),  # type: ignore[arg-type]
    ]


STREAM_AGENT: dict[str, JsonValue] = {
    "model": "m",
    "provider": "openai",
    "allowed_tools": [],
    "policy": {
        "max_iterations": 1,
        "max_total_tokens": 100_000,
        "max_tool_calls": 1,
        "max_subagent_depth": 0,
        "allow_mutations": False,
        "allow_network": False,
        "max_parse_retries": 0,
    },
}


STREAM_REASONING: list[JsonValue] = [
    {"type": "text", "text": "weigh the greeting first"},
    {"type": "signature", "signature": "sig-greeting"},
]
STREAM_RAW_BLOCK: dict[str, JsonValue] = {
    "provider": "openai",
    "model": "m",
    "data": {"type": "web_search_call", "id": "ws_1", "status": "completed"},
}


@pytest.fixture
def streaming_worker(streaming_binary: None, tmp_path: Path) -> Path:
    """Run the test-transport build; returns the tape path to fill."""
    return tmp_path / "tape.json"


def streaming_env(tape: Path, **extra: str) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", ""),
        "ORNO_TEST_LLM_TRANSPORT": "scripted",
        "ORNO_TEST_SCRIPTED_TAPE": str(tape),
        **extra,
    }


def stream_plan(agent: dict[str, JsonValue]) -> PlanSpec:
    return cast(
        PlanSpec,
        {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {"helper": agent},
        },
    )


async def stream_once(
    tape: Path,
    agent: dict[str, JsonValue],
    secrets: dict[str, str],
    on_delta: DeltaCallback,
    calls: list[asyncio.Task[orno.AgentResult]] | None = None,
    **env: str,
) -> orno.AgentResult:
    results: list[orno.AgentResult] = []

    # The run output must be JSON, so the full AgentResult leaves through a list.
    async def callback(ctx: RunContext) -> str:
        call = asyncio.create_task(ctx.agent["helper"]("Tell me.", on_delta=on_delta))
        if calls is not None:
            calls.append(call)
        results.append(await call)
        return "done"

    await run(
        lambda _: stream_plan(agent),
        callback,
        cwd=tape.parent,
        worker_env=streaming_env(tape, **env),
        secrets=secrets,
        timeout_secs=WAIT_SECS * 3,
    )
    [result] = results
    return result


class TestRealWorkerDeltas:
    def test_plain_text_deltas_join_to_the_redacted_result(
        self, streaming_worker: Path
    ) -> None:
        streaming_worker.write_text(
            json.dumps(
                [
                    {
                        "content": "Hello brave new world",
                        "finish_reason": "stop",
                        "reasoning": STREAM_REASONING,
                        "raw_blocks": [STREAM_RAW_BLOCK],
                        "usage": {
                            "input_tokens": 1,
                            "output_tokens": 4,
                            "total_tokens": 5,
                        },
                    }
                ]
            )
        )
        received: Collected = []
        result = asyncio.run(
            stream_once(
                streaming_worker,
                STREAM_AGENT,
                {"GREETING": "brave"},
                collector(received),
            )
        )

        [answer] = [m for m in result.transcript if m["role"] == "assistant"]
        assert answer.get("raw") == [STREAM_RAW_BLOCK]
        assert answer.get("reasoning") == STREAM_REASONING
        assert all("weigh the greeting" not in d["text"] for d in received)

        texts = [delta["text"] for delta in received]
        assert len(texts) > 1, texts
        assert "".join(texts) == result.text
        # Pinning the sentence catches a loss of safe text shared by both channels.
        assert result.text == "Hello *** new world"
        assert "brave" not in result.text
        assert all(delta["node_id"] == "helper#1" for delta in received)
        assert all(delta["kind"] == "text" for delta in received)
        assert all("brave" not in text for text in texts)

    def test_structured_output_streams_only_the_model_text(
        self, streaming_worker: Path
    ) -> None:
        streaming_worker.write_text(
            json.dumps(
                [
                    {
                        "content": "Here it is",
                        "finish_reason": "tool_calls",
                        "tool_calls": [
                            {
                                "call_id": "respond",
                                "fn_name": "Respond",
                                "fn_arguments": {"answer": "done"},
                            }
                        ],
                    }
                ]
            )
        )
        agent: dict[str, JsonValue] = {
            **STREAM_AGENT,
            "output_schema": {
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"],
            },
        }
        received: Collected = []
        result = asyncio.run(
            stream_once(streaming_worker, agent, {}, collector(received))
        )

        assert "".join(delta["text"] for delta in received) == "Here it is"
        assert json.loads(result.text) == {"answer": "done"}
        assert result.json == {"answer": "done"}

    def test_deltas_arrive_while_the_model_is_still_answering(
        self, streaming_worker: Path
    ) -> None:
        content = "Streaming before the gate opens"
        streaming_worker.write_text(
            json.dumps([{"content": content, "finish_reason": "stop"}])
        )

        async def scenario() -> tuple[orno.AgentResult, list[bool]]:
            gate_conn: asyncio.Queue[asyncio.StreamWriter] = asyncio.Queue()
            writers: list[asyncio.StreamWriter] = []

            def on_connect(
                _reader: asyncio.StreamReader, writer: asyncio.StreamWriter
            ) -> None:
                writers.append(writer)
                gate_conn.put_nowait(writer)

            server = await asyncio.start_server(on_connect, "127.0.0.1", 0)
            host, port = server.sockets[0].getsockname()[:2]
            first = asyncio.Event()
            received: Collected = []
            pending_at_delta: list[bool] = []
            holder: list[asyncio.Task[orno.AgentResult]] = []

            def on_delta(delta: StreamDelta) -> None:
                received.append(delta)
                pending_at_delta.append(not holder[0].done())
                first.set()

            async def release_gate() -> None:
                try:
                    writer = await asyncio.wait_for(gate_conn.get(), WAIT_SECS)
                except TimeoutError as error:
                    raise AssertionError(
                        "scripted model did not connect to the gate"
                    ) from error
                try:
                    # The worker's socket read has a ten-second deadline.
                    await asyncio.wait_for(first.wait(), WAIT_SECS / 2)
                except TimeoutError as error:
                    raise AssertionError(
                        "no first delta arrived while the gate was held"
                    ) from error
                # The model holds its answer after the first delta until this byte.
                assert holder and not holder[0].done()
                writer.write(b"1")
                await writer.drain()

            async with server:
                releaser = asyncio.create_task(release_gate())
                streamer = asyncio.create_task(
                    stream_once(
                        streaming_worker,
                        STREAM_AGENT,
                        {},
                        on_delta,
                        holder,
                        ORNO_TEST_SCRIPTED_STREAM_GATE=f"{host}:{port}",
                    )
                )
                try:
                    result, _ = await asyncio.gather(streamer, releaser)
                finally:
                    server.close()
                    releaser.cancel()
                    streamer.cancel()
                    for writer in writers:
                        writer.close()
                    await asyncio.gather(streamer, releaser, return_exceptions=True)
                    await asyncio.gather(
                        *(writer.wait_closed() for writer in writers),
                        return_exceptions=True,
                    )
            assert "".join(d["text"] for d in received) == content
            return result, pending_at_delta

        result, pending_at_delta = asyncio.run(scenario())
        assert result.text == content
        assert pending_at_delta and all(pending_at_delta)
