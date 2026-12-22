import asyncio
import gc
import inspect
import json
import logging
import os
import weakref
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterator,
)
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal, assert_type, cast

import pytest

import orno
from orno import JsonValue, OrnoError, PlanSpec, RunContext, run

if TYPE_CHECKING:
    from orno import DeltaCallback, StreamDelta

# The stub records host frames so tests can distinguish a rejected call from a sent one.
DELTA_WORKER = """\
import json, os, sys, time
def send(message):
    sys.stdout.write(json.dumps(message) + "\\n")
    sys.stdout.flush()
ready = {"type": "ready", "run_id": "run_stub", "version": "0.0.0-stub", "protocol": 1}
capabilities = os.environ.get("ORNO_TEST_CAPABILITIES", '["cancel", "deltas"]')
if capabilities != "absent":
    ready["capabilities"] = json.loads(capabilities)
send(ready)
record = open(os.environ["ORNO_TEST_FRAMES"], "a")
def read():
    line = sys.stdin.readline()
    if not line:
        return None
    frame = json.loads(line)
    record.write(json.dumps(frame) + "\\n")
    record.flush()
    return frame
read()
send({"type": "started"})
steps = json.loads(os.environ.get("ORNO_TEST_STEPS", '[{"reply": "done"}]'))
def substitute(value, call_id, second_id):
    if value == "$call":
        return call_id
    if value == "$second":
        return second_id
    if isinstance(value, dict):
        return {k: substitute(v, call_id, second_id) for k, v in value.items()}
    return value
def answer(text):
    return {"text": text, "state": {},
            "usage": {"input_tokens": 1, "output_tokens": 1}}
counts = {}
calls_seen = 0
while (frame := read()) is not None:
    if frame["type"] == "call":
        call_id = frame["id"]
        counts[frame["name"]] = counts.get(frame["name"], 0) + 1
        node = f"{frame['name']}#{counts[frame['name']]}"
        calls_seen += 1
        second_id = None
        for step in steps if calls_seen == 1 else [{"reply": "again"}]:
            if "delta" in step:
                send({"type": "delta", "id": call_id, "node_id": node,
                      "kind": "text", "text": step["delta"]})
            elif "deltas" in step:
                # One write and one flush, so the host reads every delta from one buffer.
                sys.stdout.write("".join(
                    json.dumps({"type": "delta", "id": call_id, "node_id": node,
                                "kind": "text", "text": text}) + "\\n"
                    for text in step["deltas"]))
                sys.stdout.flush()
            elif "frame" in step:
                send(substitute(step["frame"], call_id, second_id))
            elif "wait_call" in step:
                second = read()
                assert second and second["type"] == "call", second
                second_id = second["id"]
            elif "wait_file" in step:
                deadline = time.monotonic() + 10
                while not os.path.exists(step["wait_file"]):
                    if time.monotonic() > deadline:
                        sys.exit("stub: gave up waiting for " + step["wait_file"])
                    time.sleep(0.01)
            elif "wait_cancel" in step:
                while (seen := read()) is not None:
                    if seen["type"] == "cancel" and seen["id"] == call_id:
                        break
            elif "reply" in step:
                send({"type": "reply", "id": call_id, "ok": True,
                      "value": answer(step["reply"])})
            elif "cancelled" in step:
                send({"type": "reply", "id": call_id, "ok": False, "value": {
                    "kind": "cancelled", "message": "cancelled by the embedder",
                    "node_id": node}})
    elif frame["type"] in ("finish", "fail"):
        if frame["type"] == "fail":
            send({"type": "finished", "ok": False, "error": frame["message"]})
            break
        send({"type": "event", "event": {
            "schema_version": 10, "seq": 1, "timestamp": "2026-12-11T00:00:00Z",
            "event": {"type": "run_finished", "run_id": "run_stub", "ok": True,
                      "failed_nodes": [], "output": None,
                      "usage": {"input_tokens": 0, "output_tokens": 0,
                                "total_tokens": 0}}}})
        send({"type": "finished", "ok": True})
        break
"""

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
def delta_stub(
    stub_worker: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch
) -> DeltaStub:
    workdir = stub_worker(DELTA_WORKER)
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


# Never reads stdin before its pre-read steps finish, so a large call frame keeps the
# host's write blocked in drain() while the stub sends deltas for call 1.
DRAIN_WORKER = """\
import json, os, sys, time
def send(message):
    sys.stdout.write(json.dumps(message) + "\\n")
    sys.stdout.flush()
def wait_for(path):
    deadline = time.monotonic() + 10
    while not os.path.exists(path):
        if time.monotonic() > deadline:
            sys.exit("stub: gave up waiting for " + path)
        time.sleep(0.01)
def answer(text):
    return {"text": text, "state": {},
            "usage": {"input_tokens": 1, "output_tokens": 1}}
def deltas(call_id, node, texts):
    # One write and one flush, so the host reads every delta from one buffer.
    sys.stdout.write("".join(
        json.dumps({"type": "delta", "id": call_id, "node_id": node,
                    "kind": "text", "text": text}) + "\\n" for text in texts))
    sys.stdout.flush()
send({"type": "ready", "run_id": "run_stub", "version": "0.0.0-stub",
      "protocol": 1, "capabilities": ["cancel", "deltas"]})
record = open(os.environ["ORNO_TEST_FRAMES"], "a")
def read():
    line = sys.stdin.readline()
    if not line:
        return None
    frame = json.loads(line)
    summary = {k: frame[k] for k in ("type", "id", "name", "stream") if k in frame}
    record.write(json.dumps(summary) + "\\n")
    record.flush()
    return frame
read()
send({"type": "started"})
for step in json.loads(os.environ["ORNO_TEST_STEPS"]):
    if "wait_file" in step:
        wait_for(step["wait_file"])
    elif "deltas" in step:
        deltas(1, "helper#1", step["deltas"])
probe = os.environ.get("ORNO_TEST_PROBE")
counts = {}
open_calls = {}
while (frame := read()) is not None:
    if frame["type"] == "call":
        counts[frame["name"]] = counts.get(frame["name"], 0) + 1
        node = f"{frame['name']}#{counts[frame['name']]}"
        if frame["id"] == 1:
            open_calls[1] = node
            continue
        if frame.get("stream"):
            deltas(frame["id"], node, ["later"])
        send({"type": "reply", "id": frame["id"], "ok": True,
              "value": answer(f"{frame['name']} {frame['id']} done")})
    elif frame["type"] == "cancel" and frame["id"] in open_calls:
        if probe:
            wait_for(probe)
        node = open_calls.pop(frame["id"])
        send({"type": "reply", "id": frame["id"], "ok": False, "value": {
            "kind": "cancelled", "message": "cancelled by the embedder",
            "node_id": node}})
    elif frame["type"] in ("finish", "fail"):
        for call_id in open_calls:
            send({"type": "reply", "id": call_id, "ok": True, "value": answer("late")})
        send({"type": "event", "event": {
            "schema_version": 10, "seq": 1, "timestamp": "2026-12-11T00:00:00Z",
            "event": {"type": "run_finished", "run_id": "run_stub", "ok": True,
                      "failed_nodes": [], "output": None,
                      "usage": {"input_tokens": 0, "output_tokens": 0,
                                "total_tokens": 0}}}})
        send({"type": "finished", "ok": True})
        break
"""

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
    """Drives DRAIN_WORKER; `go` releases its pre-read deltas."""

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
def drain_stub(
    stub_worker: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch
) -> DrainStub:
    workdir = stub_worker(DRAIN_WORKER)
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

        def cancel_from_delta(delta: "StreamDelta") -> None:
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

                    def expire_on_first(delta: "StreamDelta") -> None:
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


async def _async_handler(_delta: "StreamDelta") -> None:
    return None


class _AsyncCallable:
    async def __call__(self, _delta: "StreamDelta") -> None:
        return None


def _generator_handler(_delta: "StreamDelta") -> Iterator[None]:
    yield None


async def _async_generator_handler(_delta: "StreamDelta") -> AsyncIterator[None]:
    yield None


class _GeneratorCallable:
    def __call__(self, _delta: "StreamDelta") -> Iterator[None]:
        yield None


class _AsyncGeneratorCallable:
    async def __call__(self, _delta: "StreamDelta") -> AsyncIterator[None]:
        yield None


def _nested_partial(handler: Callable[["StreamDelta"], object]) -> partial[object]:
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
        make: Callable[["StreamDelta"], object],
    ) -> None:
        delta_stub.steps({"delta": "a"}, {"delta": "b"}, {"reply": "ab"})
        seen: list[str] = []

        def wrapper(delta: "StreamDelta") -> None:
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

    def typed(delta: "StreamDelta") -> None:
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
def streaming_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a test-transport build; returns the tape path to fill."""
    binary = os.environ.get("ORNO_STREAMING_BINARY")
    if not binary:
        pytest.skip("ORNO_STREAMING_BINARY names no test-transport worker")
    monkeypatch.setenv("ORNO_BINARY", binary)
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
    on_delta: "DeltaCallback",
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

            def on_delta(delta: "StreamDelta") -> None:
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
