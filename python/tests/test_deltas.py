import asyncio
import gc
import inspect
import json
import logging
import os
import weakref
from collections.abc import Awaitable, Callable, Coroutine, Generator
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

import orno
from fake_worker import install_fake_worker
from orno import JsonValue, OrnoError, PlanSpec, RunContext, run

if TYPE_CHECKING:
    from orno import DeltaCallback, StreamDelta

STUB_PLAN = cast(
    PlanSpec,
    {"budget": {"max_agent_calls": 2, "timeout_secs": 30}, "agents": {"helper": {}}},
)
WAIT_SECS = 10
Frame = dict[str, JsonValue]
Step = dict[str, JsonValue]
Collected = list["StreamDelta"]


class DeltaStub:
    """Drives DELTA_WORKER and exposes the frames it read from the host."""

    def __init__(self, workdir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.workdir = workdir
        self._monkeypatch = monkeypatch

    def steps(self, *steps: Step) -> None:
        self._monkeypatch.setenv("ORNO_TEST_STEPS", json.dumps(list(steps)))

    def capabilities(self, names: list[str] | None) -> None:
        listed = "absent" if names is None else json.dumps(names)
        self._monkeypatch.setenv("ORNO_TEST_CAPABILITIES", listed)

    def run(self, callback: Callable[[RunContext], Awaitable[str]]) -> str:
        async def scenario() -> str:
            result = await run(lambda _: STUB_PLAN, callback, timeout_secs=WAIT_SECS)
            return result.output

        return asyncio.run(scenario())

    def calls(self) -> list[Frame]:
        path = self.workdir / "frames.jsonl"
        frames = [
            cast(Frame, json.loads(line)) for line in path.read_text().splitlines()
        ]
        return [frame for frame in frames if frame["type"] == "call"]


@pytest.fixture
def delta_stub(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> DeltaStub:
    workdir = install_fake_worker(monkeypatch, tmp_path, "delta")
    monkeypatch.setenv("ORNO_TEST_FRAMES", str(workdir / "frames.jsonl"))
    return DeltaStub(workdir, monkeypatch)


def collector(into: Collected) -> "DeltaCallback":
    return into.append


def test_stream_types_are_exported() -> None:
    assert "StreamDelta" in orno.__all__
    assert "DeltaCallback" in orno.__all__


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestStubDeltas:
    def test_deltas_reach_the_handler_in_order_and_the_text_stays_in_the_result(
        self, delta_stub: DeltaStub
    ) -> None:
        delta_stub.steps(
            {"delta": "Hello"}, {"delta": " "}, {"delta": "you"}, {"reply": "Hello you"}
        )
        received: Collected = []

        async def callback(ctx: RunContext) -> str:
            result = await ctx.agent["helper"]("Greet", on_delta=collector(received))
            return result.text

        assert delta_stub.run(callback) == "Hello you"
        assert received == [
            {"kind": "text", "text": "Hello", "node_id": "helper#1"},
            {"kind": "text", "text": " ", "node_id": "helper#1"},
            {"kind": "text", "text": "you", "node_id": "helper#1"},
        ]
        [call] = delta_stub.calls()
        assert call["stream"] is True
        payload = call["payload"]
        assert isinstance(payload, dict)
        assert "on_delta" not in payload
        assert "stream" not in payload
        assert payload["prompt"] == "Greet"

    def test_interleaved_deltas_go_to_their_own_call(
        self, delta_stub: DeltaStub
    ) -> None:
        delta_stub.steps(
            {"wait_call": True},
            {"delta": "first"},
            {
                "frame": {
                    "type": "delta",
                    "id": "$second",
                    "node_id": "helper#2",
                    "kind": "text",
                    "text": "second",
                }
            },
            {"delta": "again"},
            {"reply": "first done"},
            {
                "frame": {
                    "type": "reply",
                    "id": "$second",
                    "ok": True,
                    "value": {
                        "text": "second done",
                        "state": {},
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                    },
                }
            },
        )
        first: Collected = []
        second: Collected = []

        async def callback(ctx: RunContext) -> str:
            left, right = await asyncio.gather(
                ctx.agent["helper"]("First", on_delta=first.append),
                ctx.agent["helper"]("Second", on_delta=second.append),
            )
            return f"{left.text}, {right.text}"

        assert delta_stub.run(callback) == "first done, second done"
        assert [(d["node_id"], d["text"]) for d in first] == [
            ("helper#1", "first"),
            ("helper#1", "again"),
        ]
        assert [(d["node_id"], d["text"]) for d in second] == [("helper#2", "second")]

    def test_deltas_are_delivered_before_the_call_resolves(
        self, delta_stub: DeltaStub
    ) -> None:
        go = delta_stub.workdir / "go"
        delta_stub.steps(
            {"delta": "one"},
            {"delta": "two"},
            {"wait_file": str(go)},
            {"reply": "onetwo"},
        )
        seen_while_pending: list[str] = []
        pending_at_delta: list[bool] = []
        holder: list[asyncio.Task[orno.AgentResult]] = []

        def on_delta(delta: "StreamDelta") -> None:
            pending_at_delta.append(not holder[0].done())
            seen_while_pending.append(delta["text"])
            # The stub holds its reply until this file exists, so the call is still open.
            if len(seen_while_pending) == 2:
                go.touch()

        async def callback(ctx: RunContext) -> str:
            holder.append(
                asyncio.create_task(ctx.agent["helper"]("Count", on_delta=on_delta))
            )
            result = await holder[0]
            return result.text

        assert delta_stub.run(callback) == "onetwo"
        assert seen_while_pending == ["one", "two"]
        assert pending_at_delta == [True, True]

    def test_a_call_without_on_delta_sends_no_stream_key(
        self, delta_stub: DeltaStub
    ) -> None:
        delta_stub.steps({"reply": "plain"})

        async def callback(ctx: RunContext) -> str:
            return (await ctx.agent["helper"]("Plain")).text

        assert delta_stub.run(callback) == "plain"
        [call] = delta_stub.calls()
        assert "stream" not in call

    @pytest.mark.parametrize(
        "capabilities",
        [
            pytest.param(None, id="no-capabilities-key"),
            pytest.param(["cancel"], id="cancel-only"),
        ],
    )
    def test_a_worker_without_deltas_rejects_on_delta_before_sending(
        self, delta_stub: DeltaStub, capabilities: list[str] | None
    ) -> None:
        delta_stub.capabilities(capabilities)
        received: Collected = []

        async def callback(ctx: RunContext) -> str:
            with pytest.raises(OrnoError) as caught:
                await ctx.agent["helper"]("Greet", on_delta=collector(received))
            error = caught.value
            assert error.kind == "protocol"
            assert error.details == {
                "kind": "protocol",
                "capability": "deltas",
                "worker_version": "0.0.0-stub",
            }
            assert "0.0.0-stub" in str(error)
            return "kept"

        assert delta_stub.run(callback) == "kept"
        assert delta_stub.calls() == []
        assert received == []

    def test_a_raising_handler_logs_a_warning_and_the_call_resolves(
        self, delta_stub: DeltaStub, caplog: pytest.LogCaptureFixture
    ) -> None:
        delta_stub.steps({"delta": "a"}, {"delta": "b"}, {"reply": "ab"})
        calls: list[str] = []

        def explode(delta: "StreamDelta") -> None:
            calls.append(delta["text"])
            raise RuntimeError("handler boom")

        async def callback(ctx: RunContext) -> str:
            return (await ctx.agent["helper"]("Go", on_delta=explode)).text

        with caplog.at_level(logging.WARNING, logger="orno"):
            assert delta_stub.run(callback) == "ab"

        # Each failing delta is logged, and later deltas still reach the handler.
        assert calls == ["a", "b"]
        warned = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warned) == 2, [r.getMessage() for r in warned]
        assert all(r.exc_info is not None for r in warned)
        assert "handler boom" in caplog.text

    def test_a_handler_returning_an_awaitable_logs_a_warning_and_is_closed(
        self, delta_stub: DeltaStub, caplog: pytest.LogCaptureFixture
    ) -> None:
        delta_stub.steps({"delta": "a"}, {"reply": "a"})
        returned: list[Coroutine[None, None, None]] = []

        async def later(_delta: "StreamDelta") -> None:
            return None

        def sneaky(delta: "StreamDelta") -> None:
            # A plain function that returns a coroutine passes the up-front check.
            coroutine = later(delta)
            returned.append(coroutine)
            return cast(None, coroutine)

        async def callback(ctx: RunContext) -> str:
            return (await ctx.agent["helper"]("Go", on_delta=sneaky)).text

        with caplog.at_level(logging.WARNING, logger="orno"):
            assert delta_stub.run(callback) == "a"

        [coroutine] = returned
        assert inspect.getcoroutinestate(coroutine) == inspect.CORO_CLOSED
        warned = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warned) == 1, [r.getMessage() for r in warned]
        assert warned[0].exc_info is not None

    @pytest.mark.parametrize(
        "returns_task",
        [pytest.param(True, id="task"), pytest.param(False, id="future")],
    )
    def test_a_handler_returning_failing_work_logs_its_exception(
        self,
        delta_stub: DeltaStub,
        monkeypatch: pytest.MonkeyPatch,
        returns_task: bool,
    ) -> None:
        next_delta = delta_stub.workdir / "release-second-delta"
        delta_stub.steps(
            {"delta": "a"},
            {"wait_file": str(next_delta)},
            {"delta": "b"},
            {"reply": "ab"},
        )
        received: list[str] = []
        unhandled: list[str] = []
        awaited: list[str] = []
        warnings: list[str] = []
        warnings_before_next_delta: list[str] = []

        class WarningCapture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                if record.levelno == logging.WARNING:
                    warnings.append(self.format(record))

        class ObservedTask(asyncio.Task[None]):
            def __await__(self) -> Generator[object, None, None]:
                awaited.append("task")
                return super().__await__()

        class ObservedFuture(asyncio.Future[None]):
            def __await__(self) -> Generator[object, None, None]:
                awaited.append("future")
                return super().__await__()

        async def callback(ctx: RunContext) -> str:
            loop = asyncio.get_running_loop()
            release = asyncio.Event()
            finished = asyncio.Event()
            returned: list[asyncio.Future[None]] = []

            def report_unhandled(
                _loop: asyncio.AbstractEventLoop, context: dict[str, object]
            ) -> None:
                unhandled.append(str(context["message"]))

            loop.set_exception_handler(report_unhandled)

            async def fail_after_reply() -> None:
                await release.wait()
                raise RuntimeError("returned work failed")

            def release_next_delta() -> None:
                warnings_before_next_delta.extend(warnings)
                next_delta.touch()

            def on_delta(delta: "StreamDelta") -> None:
                received.append(delta["text"])
                if delta["text"] == "a":
                    work = (
                        ObservedTask(fail_after_reply(), loop=loop)
                        if returns_task
                        else ObservedFuture(loop=loop)
                    )
                    work.add_done_callback(lambda _: finished.set())
                    returned.append(work)
                    loop.call_soon(release_next_delta)
                    return cast(None, work)

            result = await ctx.agent["helper"]("Go", on_delta=on_delta)
            assert received == ["a", "b"]
            assert len(returned) == 1
            assert not returned[0].done()
            assert len(warnings_before_next_delta) == 1, warnings_before_next_delta
            [contract_warning] = warnings_before_next_delta
            assert "TypeError: on_delta must be synchronous" in contract_warning
            assert warnings == warnings_before_next_delta
            if returns_task:
                release.set()
            else:
                returned[0].set_exception(RuntimeError("returned work failed"))
            async with asyncio.timeout(WAIT_SECS):
                await finished.wait()
            returned.clear()
            gc.collect()
            return result.text

        # Format warnings immediately so a held traceback cannot keep the work alive.
        logger = logging.getLogger("orno")
        monkeypatch.setattr(logger, "propagate", False)
        handler = WarningCapture()
        logger.addHandler(handler)
        try:
            assert delta_stub.run(callback) == "ab"
        finally:
            logger.removeHandler(handler)

        assert unhandled == []
        assert awaited == []
        assert len(warnings) == 2, warnings
        for warning in warnings:
            message = warning.partition("\n")[0]
            assert "on_delta" in message and "helper#1" in message
        assert warnings[1].count("RuntimeError: returned work failed") == 1

    @pytest.mark.parametrize("case", ["completed-task", "completed-future", "pending"])
    def test_a_handler_returning_work_from_a_closed_loop_logs_its_failure(
        self,
        delta_stub: DeltaStub,
        monkeypatch: pytest.MonkeyPatch,
        case: str,
    ) -> None:
        delta_stub.steps({"delta": "a"}, {"reply": "a"})
        owner = asyncio.new_event_loop()
        warnings: list[str] = []
        warnings_at_reply: list[str] = []
        unhandled: list[str] = []
        reported = asyncio.Event()
        failure = "LookupError: returned work failed"
        contract = "TypeError: on_delta must be synchronous"

        class WarningCapture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                if record.levelno == logging.WARNING:
                    warning = self.format(record)
                    warnings.append(warning)
                    if failure in warning:
                        reported.set()

        def report_unhandled(
            _loop: asyncio.AbstractEventLoop, context: dict[str, object]
        ) -> None:
            unhandled.append(str(context["message"]))

        async def fail() -> None:
            raise LookupError("returned work failed")

        owner.set_exception_handler(report_unhandled)
        work: asyncio.Future[None]
        try:
            if case == "completed-task":
                work = owner.create_task(fail())
                owner.run_until_complete(asyncio.sleep(0))
            else:
                work = owner.create_future()
                if case == "completed-future":
                    work.set_exception(LookupError("returned work failed"))
        finally:
            owner.close()
        work_ref = weakref.ref(work)
        returned = [work]
        del work

        async def callback(ctx: RunContext) -> str:
            [work] = returned

            def on_delta(_delta: "StreamDelta") -> None:
                assert work.done() == (case != "pending")
                return cast(None, work)

            result = await ctx.agent["helper"]("Go", on_delta=on_delta)
            warnings_at_reply.extend(warnings)
            if case == "pending":
                work.set_exception(LookupError("returned work failed"))
                await asyncio.wait_for(reported.wait(), timeout=1)
            return result.text

        # Traceback objects in pytest's logging handlers can retain the work.
        logger = logging.getLogger("orno")
        monkeypatch.setattr(logger, "propagate", False)
        handler = WarningCapture()
        logger.addHandler(handler)
        try:
            try:
                assert delta_stub.run(callback) == "a"
            finally:
                returned.clear()
                gc.collect()
        finally:
            logger.removeHandler(handler)

        assert sum(failure in warning for warning in warnings) == 1, warnings
        assert len(warnings) == 2, warnings
        assert sum(contract in warning for warning in warnings_at_reply) == 1
        if case == "pending":
            assert len(warnings_at_reply) == 1, warnings_at_reply
        assert all("on_delta" in warning.partition("\n")[0] for warning in warnings)
        assert work_ref() is None
        assert unhandled == []

    def test_a_malformed_delta_frame_fails_the_run(self, delta_stub: DeltaStub) -> None:
        delta_stub.steps(
            {
                "frame": {
                    "type": "delta",
                    "id": "$call",
                    "node_id": "helper#1",
                    "kind": "text",
                }
            },
            {"reply": "never"},
        )
        received: Collected = []

        async def callback(ctx: RunContext) -> str:
            return (await ctx.agent["helper"]("Go", on_delta=collector(received))).text

        with pytest.raises(OrnoError, match="invalid 'text' field"):
            delta_stub.run(callback)
        assert received == []

    def test_late_and_unknown_deltas_are_dropped(self, delta_stub: DeltaStub) -> None:
        delta_stub.steps(
            {"delta": "early"},
            {"wait_cancel": True},
            {"delta": "late"},
            {
                "frame": {
                    "type": "delta",
                    "id": 999,
                    "node_id": "helper#9",
                    "kind": "text",
                    "text": "stray",
                }
            },
            {"cancelled": True},
        )
        received: Collected = []
        first = asyncio.Event()

        def on_delta(delta: "StreamDelta") -> None:
            received.append(delta)
            first.set()

        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.agent["helper"]("Go", on_delta=on_delta))
            async with asyncio.timeout(WAIT_SECS):
                await first.wait()
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call
            # A later call proves the session survived the late and stray frames.
            return (await ctx.agent["helper"]("Again")).text

        assert delta_stub.run(callback) == "again"
        assert [d["text"] for d in received] == ["early"]

    def test_a_handler_raising_cancelled_error_is_logged_and_the_run_continues(
        self, delta_stub: DeltaStub, caplog: pytest.LogCaptureFixture
    ) -> None:
        delta_stub.steps(
            {"wait_call": True},
            {"delta": "x"},
            {"reply": "first done"},
            {
                "frame": {
                    "type": "reply",
                    "id": "$second",
                    "ok": True,
                    "value": {
                        "text": "second done",
                        "state": {},
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                    },
                }
            },
        )
        calls: list[str] = []

        def read_cancelled(delta: "StreamDelta") -> None:
            calls.append(delta["text"])
            future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            future.cancel()
            future.result()

        async def callback(ctx: RunContext) -> str:
            left, right = await asyncio.gather(
                ctx.agent["helper"]("First", on_delta=read_cancelled),
                ctx.agent["helper"]("Second"),
            )
            return f"{left.text}, {right.text}"

        with caplog.at_level(logging.WARNING, logger="orno"):
            assert delta_stub.run(callback) == "first done, second done"

        assert calls == ["x"]
        warned = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warned) == 1, [r.getMessage() for r in warned]
        exc_info = warned[0].exc_info
        assert exc_info is not None
        assert exc_info[0] is asyncio.CancelledError

    def test_a_cancelled_callback_is_released_before_the_late_reply(
        self, delta_stub: DeltaStub
    ) -> None:
        # One delta only: no later delta can be what retires the callback.
        probe = delta_stub.workdir / "probe"
        delta_stub.steps(
            {"delta": "a"},
            {"wait_cancel": True},
            {"wait_file": str(probe)},
            {"reply": "late"},
        )
        received: list[str] = []
        outcome: dict[str, bool] = {}

        async def callback(ctx: RunContext) -> str:
            handler_ref = await start_self_cancelling_call(ctx, "Go", received, outcome)
            # Let asyncio release its callbacks for the completed task.
            await asyncio.sleep(0)
            gc.collect()
            # The stub holds the late reply until this probe ran.
            outcome["collectible_before_late_reply"] = handler_ref() is None
            probe.touch()
            return (await ctx.agent["helper"]("Again")).text

        assert delta_stub.run(callback) == "again"
        assert received == ["a"]
        assert outcome == {"cancelled": True, "collectible_before_late_reply": True}


class CancelOwnCall:
    """An on_delta handler that cancels the task running its own call."""

    def __init__(self, received: list[str], *, uncancel: bool = False) -> None:
        self.task: asyncio.Task[orno.AgentResult] | None = None
        self.received = received
        self.uncancel = uncancel
        self.call_read_by_worker: list[bool] = []
        self.frames: Path | None = None

    def __call__(self, delta: "StreamDelta") -> None:
        self.received.append(delta["text"])
        if self.frames is not None:
            self.call_read_by_worker.append(_worker_read_a_call(self.frames))
        assert self.task is not None
        self.task.cancel()
        if self.uncancel:
            # asyncio.timeout and TaskGroup restore the count this way.
            self.task.uncancel()


def _worker_read_a_call(frames: Path) -> bool:
    if not frames.exists():
        return False
    return any(
        json.loads(line)["type"] == "call" for line in frames.read_text().splitlines()
    )


async def start_self_cancelling_call(
    ctx: RunContext, prompt: str, received: list[str], outcome: dict[str, bool]
) -> weakref.ref[CancelOwnCall]:
    handler = CancelOwnCall(received)
    handler.task = asyncio.create_task(ctx.agent["helper"](prompt, on_delta=handler))
    try:
        await handler.task
    except asyncio.CancelledError:
        outcome["cancelled"] = True
    return weakref.ref(handler)
