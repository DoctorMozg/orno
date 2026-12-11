import asyncio
import json
import logging
import os
import sys
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import TypeVar, cast

import pytest

from orno import EventEnvelope, JsonValue, OrnoError, PlanSpec, RunContext, run
from orno._binary import binary_path
from orno._protocol import decode_frame
from orno.testing import FakeLlm

# Records a summary of every frame it reads, announces each call with a node_started
# event, answers a `cancel` with a `cancelled` reply and any other open call on finish.
CANCEL_WORKER = """\
import json, os, sys, time
def send(message):
    sys.stdout.write(json.dumps(message) + "\\n")
    sys.stdout.flush()
seq = [0]
def event(body):
    seq[0] += 1
    send({"type": "event", "event": {
        "schema_version": 10, "seq": seq[0],
        "timestamp": "2026-12-11T00:00:00Z", "event": body,
    }})
ready = {"type": "ready", "run_id": "run_stub", "version": "0.0.0", "protocol": 1}
if os.environ.get("ORNO_TEST_CAPABILITIES") != "absent":
    ready["capabilities"] = ["cancel"]
send(ready)
record = open(os.environ["ORNO_TEST_FRAMES"], "a")
def note(frame):
    keys = ("type", "id", "kind", "name")
    record.write(json.dumps({k: frame[k] for k in keys if k in frame}) + "\\n")
    record.flush()
note(json.loads(sys.stdin.readline()))
send({"type": "started"})
# Not reading stdin keeps the host's call write stuck in drain() until the test says go.
go = os.environ.get("ORNO_TEST_GO_FILE")
if go:
    deadline = time.monotonic() + 10
    while not os.path.exists(go) and time.monotonic() < deadline:
        time.sleep(0.01)
counts = {}
open_calls = {}
for line in sys.stdin:
    frame = json.loads(line)
    note(frame)
    if frame["type"] == "call":
        counts[frame["name"]] = counts.get(frame["name"], 0) + 1
        node = f"{frame['name']}#{counts[frame['name']]}"
        open_calls[frame["id"]] = node
        event({"type": "node_started", "node_id": node})
    elif frame["type"] == "cancel" and frame["id"] in open_calls:
        node = open_calls.pop(frame["id"])
        send({"type": "reply", "id": frame["id"], "ok": False, "value": {
            "kind": "cancelled", "message": "cancelled by the embedder",
            "node_id": node,
        }})
    elif frame["type"] in ("finish", "fail"):
        for call_id in open_calls:
            send({"type": "reply", "id": call_id, "ok": True, "value": {}})
        event({
            "type": "run_finished", "run_id": "run_stub", "ok": True,
            "failed_nodes": [], "output": None,
            "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
        })
        send({"type": "finished", "ok": True})
        break
"""

STUB_PLAN = cast(
    PlanSpec,
    {
        "budget": {"max_agent_calls": 2, "timeout_secs": 30},
        "agents": {"helper": {}},
        "commands": {"python": {"argv": [sys.executable]}},
    },
)
StubFrame = dict[str, JsonValue]
ResultT = TypeVar("ResultT")
WAIT_SECS = 10


class CancelStub:
    """Runs a callback against CANCEL_WORKER and exposes the frames it read."""

    def __init__(self, workdir: Path) -> None:
        self.workdir = workdir
        self._seen: dict[str, asyncio.Event] = {}

    def _signal(self, node_id: str) -> asyncio.Event:
        return self._seen.setdefault(node_id, asyncio.Event())

    def _on_event(self, envelope: EventEnvelope) -> None:
        event = envelope["event"]
        node_id = event.get("node_id")
        if event.get("type") == "node_started" and isinstance(node_id, str):
            self._signal(node_id).set()

    async def received(self, node_id: str) -> None:
        """Wait until the stub has read the call frame for `node_id`."""
        async with asyncio.timeout(WAIT_SECS):
            await self._signal(node_id).wait()

    def run(self, callback: Callable[[RunContext], Awaitable[str]]) -> str:
        async def scenario() -> str:
            self._seen.clear()
            result = await run(
                lambda _: STUB_PLAN,
                callback,
                on_event=self._on_event,
                timeout_secs=WAIT_SECS * 2,
            )
            return result.output

        return asyncio.run(scenario())

    def frames(self) -> list[StubFrame]:
        lines = (self.workdir / "frames.jsonl").read_text().splitlines()
        return [cast(StubFrame, json.loads(line)) for line in lines]

    def call_id(self, kind: str, nth: int = 0) -> int:
        ids = [
            frame["id"]
            for frame in self.frames()
            if frame["type"] == "call" and frame.get("kind") == kind
        ]
        call_id = ids[nth]
        assert isinstance(call_id, int)
        return call_id

    def cancels(self) -> list[StubFrame]:
        return [frame for frame in self.frames() if frame["type"] == "cancel"]

    def assert_cancel_follows_call(self, call_id: int) -> None:
        frames = self.frames()
        call = next(
            i
            for i, f in enumerate(frames)
            if f["type"] == "call" and f["id"] == call_id
        )
        cancel: StubFrame = {"type": "cancel", "id": call_id}
        assert cancel in frames, f"no cancel frame for call {call_id}: {frames}"
        assert frames.index(cancel) > call
        assert self.cancels() == [cancel]


@pytest.fixture
def cancel_stub(
    stub_worker: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch
) -> CancelStub:
    workdir = stub_worker(CANCEL_WORKER)
    monkeypatch.setenv("ORNO_TEST_FRAMES", str(workdir / "frames.jsonl"))
    return CancelStub(workdir)


async def cancel_and_confirm(call: "asyncio.Task[ResultT]") -> None:
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestCancelFrame:
    def test_cancelling_an_agent_task_sends_cancel_and_tolerates_the_late_reply(
        self, cancel_stub: CancelStub
    ) -> None:
        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.agent["helper"]("Who is ada?"))
            await cancel_stub.received("helper#1")
            await cancel_and_confirm(call)
            return "kept"

        assert cancel_stub.run(callback) == "kept"
        cancel_stub.assert_cancel_follows_call(cancel_stub.call_id("agent"))

    def test_cancelling_while_the_call_frame_waits_for_drain_sends_cancel(
        self, cancel_stub: CancelStub, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        go = cancel_stub.workdir / "go"
        monkeypatch.setenv("ORNO_TEST_GO_FILE", str(go))
        # Far beyond the pipe and transport buffers, so drain() cannot finish yet.
        prompt = "x" * (2 * 1024**2)

        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.agent["helper"](prompt))
            for _ in range(3):
                await asyncio.sleep(0)
            assert not call.done()
            await cancel_and_confirm(call)
            go.touch()
            return "kept"

        assert cancel_stub.run(callback) == "kept"
        cancel_stub.assert_cancel_follows_call(cancel_stub.call_id("agent"))

    def test_asyncio_timeout_around_an_agent_call_sends_cancel(
        self, cancel_stub: CancelStub
    ) -> None:
        async def expire_once_received(scope: asyncio.Timeout) -> None:
            await cancel_stub.received("helper#1")
            scope.reschedule(asyncio.get_running_loop().time())

        async def callback(ctx: RunContext) -> str:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(None) as scope:
                    trigger = asyncio.create_task(expire_once_received(scope))
                    await ctx.agent["helper"]("Who is ada?")
            await trigger
            return "kept"

        assert cancel_stub.run(callback) == "kept"
        cancel_stub.assert_cancel_follows_call(cancel_stub.call_id("agent"))

    def test_cancelling_a_cmd_call_sends_no_cancel(
        self, cancel_stub: CancelStub
    ) -> None:
        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.cmd["python"](["-c", "pass"]))
            await cancel_stub.received("python#1")
            await cancel_and_confirm(call)
            return "kept"

        assert cancel_stub.run(callback) == "kept"
        assert cancel_stub.call_id("cmd") > 0
        assert cancel_stub.cancels() == []

    def test_worker_without_cancel_capability_gets_no_cancel_and_one_warning(
        self,
        cancel_stub: CancelStub,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv("ORNO_TEST_CAPABILITIES", "absent")

        async def callback(ctx: RunContext) -> str:
            # Two cancellations prove the warning is logged once per run, not per call.
            for node_id in ("helper#1", "helper#2"):
                call = asyncio.create_task(ctx.agent["helper"]("Who is ada?"))
                await cancel_stub.received(node_id)
                await cancel_and_confirm(call)
            return "kept"

        with caplog.at_level(logging.WARNING, logger="orno"):
            assert cancel_stub.run(callback) == "kept"

        assert cancel_stub.cancels() == []
        warned = [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
            and "cannot cancel" in record.getMessage()
        ]
        assert len(warned) == 1, warned
        assert "0.0.0" in warned[0]


def ready_line(**extra: JsonValue) -> bytes:
    frame: dict[str, JsonValue] = {
        "type": "ready",
        "run_id": "run_stub",
        "version": "3.0.0",
        "protocol": 1,
        **extra,
    }
    return json.dumps(frame).encode()


class TestReadyCapabilities:
    def test_capabilities_are_decoded(self) -> None:
        frame = decode_frame(ready_line(capabilities=["cancel", "deltas"]))
        assert cast(Mapping[str, object], frame).get("capabilities") == [
            "cancel",
            "deltas",
        ]

    def test_missing_capabilities_decode_as_empty(self) -> None:
        frame = decode_frame(ready_line())
        assert cast(Mapping[str, object], frame).get("capabilities") == []

    @pytest.mark.parametrize(
        "capabilities",
        [
            pytest.param("cancel", id="string"),
            pytest.param({"cancel": True}, id="object"),
            pytest.param([1], id="number-entry"),
            pytest.param(["cancel", None], id="null-entry"),
        ],
    )
    def test_invalid_capabilities_are_rejected(self, capabilities: JsonValue) -> None:
        with pytest.raises(OrnoError):
            decode_frame(ready_line(capabilities=capabilities))


@pytest.fixture
def real_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip without a native worker; the fake LLM needs no provider key."""
    try:
        binary_path()
    except FileNotFoundError:
        pytest.skip("no native orno worker")
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)


def blocking_tool_plan(base_url: str) -> PlanSpec:
    return cast(
        PlanSpec,
        {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {
                "helper": {
                    "provider": "anthropic",
                    "model": "claude-test",
                    "base_url": base_url,
                    "allowed_tools": ["callback.lookup"],
                    "policy": {
                        "max_iterations": 2,
                        "max_total_tokens": 10_000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_network": False,
                        "allow_mutations": False,
                        "max_parse_retries": 0,
                    },
                }
            },
            "callback_tools": {
                "lookup": {
                    "description": "Look a user up by name.",
                    "input_schema": {
                        "type": "object",
                        "properties": {"q": {"type": "string"}},
                    },
                    "effect": "read_only",
                }
            },
        },
    )


@pytest.mark.usefixtures("real_worker")
@pytest.mark.parametrize(
    "await_node_finished",
    [
        pytest.param(True, id="callback-waits-for-node-finished"),
        pytest.param(False, id="callback-returns-at-once"),
    ],
)
def test_real_worker_ends_a_cancelled_agent_call_as_cancelled(
    tmp_path: Path, await_node_finished: bool
) -> None:
    async def scenario() -> tuple[str, list[EventEnvelope]]:
        entered = asyncio.Event()
        release = asyncio.Event()
        node_finished = asyncio.Event()
        events: list[EventEnvelope] = []

        def on_event(envelope: EventEnvelope) -> None:
            events.append(envelope)
            event = envelope["event"]
            if (
                event.get("type") == "node_finished"
                and event.get("node_id") == "helper#1"
            ):
                node_finished.set()

        async def lookup(_args: dict[str, JsonValue]) -> JsonValue:
            entered.set()
            await release.wait()
            return "too late"

        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.agent["helper"]("Who is ada?"))
            async with asyncio.timeout(WAIT_SECS):
                await entered.wait()
            await cancel_and_confirm(call)
            if await_node_finished:
                async with asyncio.timeout(WAIT_SECS):
                    await node_finished.wait()
            return "kept"

        try:
            async with FakeLlm() as fake:
                fake.reply(
                    tool_calls=[{"name": "callback_lookup", "input": {"q": "ada"}}]
                )
                fake.reply(text="done")
                result = await run(
                    lambda _: blocking_tool_plan(fake.base_url),
                    callback,
                    cwd=tmp_path,
                    tools={"lookup": lookup},
                    on_event=on_event,
                    timeout_secs=WAIT_SECS * 3,
                )
        finally:
            release.set()
        return result.output, events

    output, events = asyncio.run(scenario())

    assert output == "kept"
    finished = [
        e["event"]
        for e in events
        if e["event"].get("type") == "node_finished"
        and e["event"].get("node_id") == "helper#1"
    ]
    assert len(finished) == 1, finished
    assert finished[0].get("ok") is False
    failure = finished[0].get("failure")
    assert isinstance(failure, dict), finished[0]
    assert failure.get("kind") == "cancelled"
    assert failure.get("reason") == "cancelled by the embedder"


@pytest.mark.usefixtures("real_worker")
def test_real_worker_settles_a_queued_cancel_before_finishing(tmp_path: Path) -> None:
    async def scenario() -> tuple[str, list[EventEnvelope]]:
        holder_started = asyncio.Event()
        submitted = asyncio.Event()
        events: list[EventEnvelope] = []

        def on_event(envelope: EventEnvelope) -> None:
            events.append(envelope)
            event = envelope["event"]
            if event["type"] == "node_started" and event["node_id"] == "hold#1":
                holder_started.set()

        async def queued_agent(ctx: RunContext) -> None:
            submitted.set()
            await ctx.agent["helper"]("queued")

        async def callback(ctx: RunContext) -> str:
            holder = asyncio.create_task(ctx.cmd["hold"]())
            async with asyncio.timeout(WAIT_SECS):
                await holder_started.wait()
                call = asyncio.create_task(queued_agent(ctx))
                await submitted.wait()
                await cancel_and_confirm(call)
            assert not holder.done()
            return "kept"

        async with FakeLlm() as fake:
            plan = blocking_tool_plan(fake.base_url)
            del plan["callback_tools"]
            plan["agents"]["helper"]["allowed_tools"] = []
            plan["commands"] = {
                "hold": {"argv": [sys.executable, "-c", "import time; time.sleep(30)"]}
            }
            result = await run(
                lambda _: plan,
                callback,
                cwd=tmp_path,
                max_parallel=1,
                on_event=on_event,
                timeout_secs=WAIT_SECS * 3,
            )
            assert len(fake.requests) == 0
        return result.output, events

    output, events = asyncio.run(scenario())
    assert output == "kept"
    finished = [
        event
        for envelope in events
        if (event := envelope["event"])["type"] == "node_finished"
        and event["node_id"] == "helper#1"
    ]
    assert len(finished) == 1, finished
    assert finished[0]["ok"] is False
    assert finished[0].get("failure") == {
        "kind": "cancelled",
        "reason": "cancelled by the embedder",
    }
    assert events[-1]["event"]["type"] == "run_finished"
