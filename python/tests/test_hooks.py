from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Never, assert_type, cast, get_args

import pytest

import orno
from orno import (
    AgentResult,
    ChatToolCall,
    DeltaCallback,
    EventEnvelope,
    JsonValue,
    OrnoError,
    PlanSpec,
    RawBlock,
    RunContext,
    RunResult,
    StreamDelta,
    ToolResultMessage,
)
from orno.testing import FakeLlm
from test_callback_tools import callback_plan
from test_callback_tools import no_provider_key as no_provider_key

if TYPE_CHECKING:
    from orno import AssistantTurn, HookContext, LlmCallKind, LoopHooks

WAIT_SECS = 10
Frame = dict[str, JsonValue]
WORKER = """\
import json, sys, time
from pathlib import Path

root = Path(__file__).parent
config = json.loads((root / "scenario.json").read_text())
record = (root / "received.jsonl").open("w")

def read():
    line = sys.stdin.readline()
    if not line:
        return None
    record.write(line)
    record.flush()
    return json.loads(line)

def send(frame):
    print(json.dumps(frame), flush=True)

def expect(kind):
    frame = read()
    if frame is None:
        sys.exit(0)
    assert frame["type"] == kind, frame
    return frame

def answer(call, text):
    send({"type": "reply", "id": call["id"], "ok": True, "value": {
        "text": text, "state": {}, "usage": {"input_tokens": 1, "output_tokens": 1},
    }})

send({
    "type": "ready", "run_id": "run_stub", "version": "0.0.0-stub",
    "protocol": 1, **config.get("ready", {"capabilities": ["hooks"]}),
})
expect("start")
if "early_hook" in config:
    send(config["early_hook"])
else:
    send({"type": "started"})
    if "concurrent_asks" in config:
        hooks = config["concurrent_asks"]
        calls = [expect("call") for _ in hooks]
        for hook in hooks:
            send(hook)
        for _ in hooks:
            expect("hook_result")
        for call in calls:
            answer(call, call["payload"]["prompt"])
    else:
        call = expect("call")
        for hook in config.get("asks", []):
            send(hook)
            if config.get("disconnect_during_hook"):
                while not (root / "disconnect").exists():
                    time.sleep(0.02)
                sys.exit(7)
            expect("hook_result")
        answer(call, "done")
finish = read()
if finish is not None:
    assert finish["type"] == "finish", finish
    send({"type": "event", "event": {
        "schema_version": 10, "seq": 1, "timestamp": "2026-12-12T00:00:00Z",
        "event": {"type": "run_finished", "run_id": "run_stub", "ok": True,
                  "failed_nodes": [], "output": finish["output"],
                  "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}},
    }})
    send({"type": "finished", "ok": True})
"""

PLAN: PlanSpec = {
    "budget": {"max_agent_calls": 1, "timeout_secs": 30},
    "agents": {
        "helper": {
            "model": "m",
            "provider": "anthropic",
            "policy": {
                "max_iterations": 1,
                "max_total_tokens": 10_000,
                "max_tool_calls": 1,
                "max_subagent_depth": 0,
                "allow_mutations": False,
                "allow_network": False,
            },
        }
    },
}
RAW: RawBlock = {
    "provider": "anthropic",
    "model": "m",
    "data": {"type": "server_tool_use", "input": {"q": "ada"}},
}
TOOL_CALL: ChatToolCall = {
    "call_id": "lookup-1",
    "fn_name": "callback_lookup",
    "fn_arguments": {"q": "ada"},
}
TOOL_RESULT: ToolResultMessage = {
    "role": "tool_result",
    "call_id": "lookup-1",
    "content": "ada",
    "images": [{"media_type": "image/png", "data": "aW1hZ2U="}],
}
REASONING: JsonValue = {"type": "text", "text": "look up the user"}


@pytest.fixture
def hook_worker(stub_worker: Callable[[str], Path]) -> Path:
    return stub_worker(WORKER)


def worker_frames(worker: Path) -> list[Frame]:
    return [
        cast(Frame, json.loads(line))
        for line in (worker / "received.jsonl").read_text().splitlines()
    ]


def configure(worker: Path, **scenario: JsonValue) -> None:
    (worker / "scenario.json").write_text(json.dumps(scenario))


def ask_hook(hook_id: int, kind: str, **payload: JsonValue) -> Frame:
    return {
        "type": "hook",
        "id": hook_id,
        "hook": kind,
        "node_id": "helper#1",
        "agent_name": "child",
        "depth": 2,
        "iteration": 3,
        **payload,
    }


async def ask(ctx: RunContext) -> str:
    return (await ctx.agent["helper"]("Who is ada?")).text


def allow(_ctx: HookContext, _kind: LlmCallKind) -> None:
    return None


def test_hook_types_are_exported() -> None:
    from orno import AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks

    assert {
        "AssistantTurn",
        "HookAbort",
        "HookContext",
        "LlmCallKind",
        "LoopHooks",
    } <= set(orno.__all__)
    assert set(get_args(LlmCallKind)) == {"turn", "summary", "other"}
    assert issubclass(HookAbort, Exception)
    assert HookAbort("no").reason == "no"
    assert LoopHooks() == {}

    for item in (HookContext("helper#1", "child", 2, 3), AssistantTurn("", (), (), ())):
        assert not hasattr(item, "__dict__")
        with pytest.raises(FrozenInstanceError):
            setattr(item, "depth" if isinstance(item, HookContext) else "content", 0)


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestStubHooks:
    @pytest.mark.parametrize("mode", ["omitted", "none", "empty"])
    def test_disabled_hooks_leave_start_unchanged(
        self, hook_worker: Path, mode: str
    ) -> None:
        configure(hook_worker, ready={})
        disabled: LoopHooks | None = None if mode == "none" else {}
        call = (
            orno.run(lambda _: PLAN, ask, timeout_secs=WAIT_SECS)
            if mode == "omitted"
            else orno.run(lambda _: PLAN, ask, hooks=disabled, timeout_secs=WAIT_SECS)
        )
        assert asyncio.run(call).output == "done"
        start, request, finish = worker_frames(hook_worker)
        assert start["type"] == "start"
        assert "hooks" not in start
        assert request["type"] == "call"
        assert finish == {"type": "finish", "output": "done"}

    def test_hooks_overlap_for_distinct_calls(self, hook_worker: Path) -> None:
        configure(
            hook_worker,
            concurrent_asks=[
                ask_hook(
                    51,
                    "before_llm_call",
                    llm_call="turn",
                    agent_name="helper",
                    depth=0,
                    iteration=0,
                ),
                ask_hook(
                    52,
                    "before_llm_call",
                    llm_call="turn",
                    node_id="helper#2",
                    agent_name="helper",
                    depth=0,
                    iteration=0,
                ),
            ],
        )
        plan: PlanSpec = {**PLAN, "budget": {"max_agent_calls": 2, "timeout_secs": 30}}
        observed: list[tuple[str, LlmCallKind]] = []

        async def scenario() -> RunResult[str]:
            first_waiting = asyncio.Event()
            second_entered = asyncio.Event()

            async def coordinate(ctx: HookContext, kind: LlmCallKind) -> None:
                if ctx.node_id == "helper#1":
                    observed.append((ctx.node_id, kind))
                    first_waiting.set()
                    await asyncio.wait_for(second_entered.wait(), WAIT_SECS / 2)
                else:
                    await asyncio.wait_for(first_waiting.wait(), WAIT_SECS / 2)
                    observed.append((ctx.node_id, kind))
                    second_entered.set()

            async def callback(ctx: RunContext) -> str:
                left, right = await asyncio.gather(
                    ctx.agent["helper"]("first"), ctx.agent["helper"]("second")
                )
                return f"{left.text} then {right.text}"

            return await orno.run(
                lambda _: plan,
                callback,
                hooks={"before_llm_call": coordinate},
                max_parallel=2,
                timeout_secs=WAIT_SECS,
            )

        assert asyncio.run(scenario()).output == "first then second"
        assert observed == [("helper#1", "turn"), ("helper#2", "turn")]
        start, first, second, *replies, finish = worker_frames(hook_worker)
        assert start["hooks"] == ["before_llm_call"]
        assert first["type"] == second["type"] == "call"
        assert first["id"] != second["id"]
        assert sorted(replies, key=lambda frame: cast(int, frame["id"])) == [
            {"type": "hook_result", "id": 51},
            {"type": "hook_result", "id": 52},
        ]
        assert finish == {"type": "finish", "output": "first then second"}

    def test_all_handlers_receive_typed_context_and_payload(
        self, hook_worker: Path
    ) -> None:
        from orno import AssistantTurn, HookContext

        turn: Frame = {
            "content": "I will look that up",
            "calls": [cast(Frame, TOOL_CALL)],
            "reasoning": [REASONING],
            "raw": [cast(Frame, RAW)],
        }
        configure(
            hook_worker,
            asks=[
                ask_hook(11, "before_llm_call", llm_call="turn"),
                ask_hook(12, "before_llm_call", llm_call="summary"),
                ask_hook(13, "before_llm_call", llm_call="other"),
                ask_hook(14, "before_dispatch", turn=turn),
                ask_hook(
                    15,
                    "after_result",
                    call=cast(Frame, TOOL_CALL),
                    result=cast(Frame, TOOL_RESULT),
                ),
            ],
        )
        seen: list[object] = []

        def before_llm_call(ctx: HookContext, kind: LlmCallKind) -> None:
            seen.append((ctx, kind))

        async def before_dispatch(ctx: HookContext, turn: AssistantTurn) -> None:
            await asyncio.sleep(0)
            seen.append((ctx, turn))

        def after_result(
            ctx: HookContext, call: ChatToolCall, result: ToolResultMessage
        ) -> None:
            seen.append((ctx, call, result))

        hooks: LoopHooks = {
            "before_llm_call": before_llm_call,
            "before_dispatch": before_dispatch,
            "after_result": after_result,
        }
        result = asyncio.run(
            orno.run(lambda _: PLAN, ask, hooks=hooks, timeout_secs=WAIT_SECS)
        )
        assert result.output == "done"
        ctx = HookContext(node_id="helper#1", agent_name="child", depth=2, iteration=3)
        assert seen == [
            (ctx, "turn"),
            (ctx, "summary"),
            (ctx, "other"),
            (
                ctx,
                AssistantTurn(
                    "I will look that up", (TOOL_CALL,), (REASONING,), (RAW,)
                ),
            ),
            (ctx, TOOL_CALL, TOOL_RESULT),
        ]
        start, request, *replies, finish = worker_frames(hook_worker)
        assert start["type"] == "start"
        assert sorted(cast(list[str], start["hooks"])) == sorted(hooks)
        assert request["type"] == "call"
        assert replies == [
            {"type": "hook_result", "id": number} for number in range(11, 16)
        ]
        assert finish == {"type": "finish", "output": "done"}

    @pytest.mark.parametrize(
        ("explicit", "reason"),
        [
            pytest.param(True, "no", id="hook-abort"),
            pytest.param(
                False, "ValueError: synthetic hook payload", id="unexpected-error"
            ),
        ],
    )
    def test_raising_sends_abort(
        self,
        hook_worker: Path,
        caplog: pytest.LogCaptureFixture,
        explicit: bool,
        reason: str,
    ) -> None:
        from orno import HookAbort

        configure(hook_worker, asks=[ask_hook(21, "before_llm_call", llm_call="turn")])

        async def refuse(_ctx: HookContext, _kind: LlmCallKind) -> None:
            await asyncio.sleep(0)
            if explicit:
                raise HookAbort("no")
            raise ValueError("synthetic hook payload")

        with caplog.at_level(logging.WARNING, logger="orno"):
            result = asyncio.run(
                orno.run(
                    lambda _: PLAN,
                    ask,
                    hooks={"before_llm_call": refuse},
                    timeout_secs=WAIT_SECS,
                )
            )
        assert result.output == "done"
        start, request, reply, finish = worker_frames(hook_worker)
        assert start["type"] == "start"
        assert start["hooks"] == ["before_llm_call"]
        assert request["type"] == "call"
        assert reply == {"type": "hook_result", "id": 21, "abort": reason}
        assert finish["type"] == "finish"
        raised = [
            record
            for record in caplog.records
            if record.levelno == logging.WARNING and record.name == "orno._hooks"
        ]
        if explicit:
            assert raised == []
        else:
            [record] = raised
            assert record.exc_info is None
            assert "before_llm_call" in record.getMessage()
            assert "refuse:" in record.getMessage()
            assert "synthetic hook payload" not in caplog.text

    def test_failing_log_handler_does_not_print_the_hook_error(
        self,
        hook_worker: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        class FailingFormatter(logging.Formatter):
            def format(self, record: logging.LogRecord) -> str:
                raise ValueError("test formatter failed")

        def refuse(_ctx: HookContext, _kind: LlmCallKind) -> None:
            raise ValueError("synthetic unredacted hook payload")

        configure(hook_worker, asks=[ask_hook(21, "before_llm_call", llm_call="turn")])
        logger = logging.getLogger("orno._hooks")
        handler = logging.StreamHandler()
        handler.setFormatter(FailingFormatter())
        monkeypatch.setattr(logging, "raiseExceptions", True)
        logger.addHandler(handler)
        try:
            result = asyncio.run(
                orno.run(
                    lambda _: PLAN,
                    ask,
                    hooks={"before_llm_call": refuse},
                    timeout_secs=WAIT_SECS,
                )
            )
        finally:
            logger.removeHandler(handler)

        stderr = capsys.readouterr().err
        assert "test formatter failed" in stderr
        assert "synthetic unredacted hook payload" not in stderr
        assert result.output == "done"
        assert worker_frames(hook_worker)[2] == {
            "type": "hook_result",
            "id": 21,
            "abort": "ValueError: synthetic unredacted hook payload",
        }

    def test_unformattable_exception_still_sends_an_abort(
        self, hook_worker: Path
    ) -> None:
        class UnformattableError(Exception):
            def __str__(self) -> str:
                raise ValueError("formatting failed")

        def refuse(_ctx: HookContext, _kind: LlmCallKind) -> None:
            raise UnformattableError

        configure(hook_worker, asks=[ask_hook(21, "before_llm_call", llm_call="turn")])
        result = asyncio.run(
            orno.run(
                lambda _: PLAN, ask, hooks={"before_llm_call": refuse}, timeout_secs=1
            )
        )

        assert result.output == "done"
        assert worker_frames(hook_worker)[2] == {
            "type": "hook_result",
            "id": 21,
            "abort": "UnformattableError: exception message unavailable",
        }

    def test_exception_text_with_custom_format_still_sends_an_abort(
        self, hook_worker: Path
    ) -> None:
        class ExceptionText(str):
            def __format__(self, _format_spec: str) -> str:
                raise ValueError("formatting failed")

        class HookError(Exception):
            def __str__(self) -> str:
                return ExceptionText("hook failed")

        def refuse(_ctx: HookContext, _kind: LlmCallKind) -> None:
            raise HookError

        configure(hook_worker, asks=[ask_hook(21, "before_llm_call", llm_call="turn")])
        result = asyncio.run(
            orno.run(
                lambda _: PLAN, ask, hooks={"before_llm_call": refuse}, timeout_secs=1
            )
        )

        assert result.output == "done"
        assert worker_frames(hook_worker)[2] == {
            "type": "hook_result",
            "id": 21,
            "abort": "HookError: hook failed",
        }

    def test_run_deadline_bounds_hook_cleanup(self, hook_worker: Path) -> None:
        configure(hook_worker, asks=[ask_hook(21, "before_llm_call", llm_call="turn")])

        async def scenario() -> None:
            entered = asyncio.Event()
            cleanup_started = asyncio.Event()
            release = asyncio.Event()
            exited = asyncio.Event()

            async def hold(_ctx: HookContext, _kind: LlmCallKind) -> None:
                entered.set()
                try:
                    await asyncio.Future[None]()
                finally:
                    cleanup_started.set()
                    try:
                        await release.wait()
                    finally:
                        exited.set()

            run_task = asyncio.create_task(
                orno.run(
                    lambda _: PLAN, ask, hooks={"before_llm_call": hold}, timeout_secs=1
                )
            )
            try:
                await asyncio.wait_for(entered.wait(), WAIT_SECS)
                await asyncio.wait_for(cleanup_started.wait(), WAIT_SECS)
                completed, _ = await asyncio.wait({run_task}, timeout=1)
                assert run_task in completed, "a stalled hook held up the run deadline"
                with pytest.raises(OrnoError) as caught:
                    await run_task
                assert caught.value.kind == "worker_timeout"
                assert not exited.is_set()
            finally:
                release.set()
                await asyncio.gather(run_task, return_exceptions=True)
            await asyncio.wait_for(exited.wait(), WAIT_SECS)

        asyncio.run(scenario())
        assert not any(
            frame["type"] == "hook_result" for frame in worker_frames(hook_worker)
        )

    @pytest.mark.parametrize("cancel", [False, True], ids=["disconnect", "cancel"])
    def test_retired_hook_cannot_hold_up_shutdown(
        self, hook_worker: Path, caplog: pytest.LogCaptureFixture, cancel: bool
    ) -> None:
        configure(
            hook_worker,
            asks=[ask_hook(21, "before_llm_call", llm_call="turn")],
            disconnect_during_hook=not cancel,
        )
        caplog.set_level(logging.DEBUG, logger="orno._hooks")

        async def scenario() -> None:
            entered = asyncio.Event()
            retired = asyncio.Event()
            release = asyncio.Event()
            finished = asyncio.Event()

            async def hold(_ctx: HookContext, _kind: LlmCallKind) -> None:
                entered.set()
                try:
                    await asyncio.Future[None]()
                except asyncio.CancelledError:
                    retired.set()
                    try:
                        await release.wait()
                        if cancel:
                            raise ValueError("late hook failure")
                    finally:
                        finished.set()

            run_task = asyncio.create_task(
                orno.run(lambda _: PLAN, ask, hooks={"before_llm_call": hold})
            )
            try:
                await asyncio.wait_for(entered.wait(), WAIT_SECS)
                if cancel:
                    run_task.cancel()
                else:
                    (hook_worker / "disconnect").touch()
                await asyncio.wait_for(retired.wait(), WAIT_SECS)
                done, _ = await asyncio.wait({run_task}, timeout=1)
                assert run_task in done
                with pytest.raises(asyncio.CancelledError if cancel else OrnoError):
                    await run_task
                assert not finished.is_set()
            finally:
                release.set()
                await asyncio.gather(run_task, return_exceptions=True)
            await asyncio.wait_for(finished.wait(), WAIT_SECS)

        asyncio.run(scenario())
        assert [frame["type"] for frame in worker_frames(hook_worker)] == [
            "start",
            "call",
        ]
        assert ("Retired hook" in caplog.text) is cancel

    @pytest.mark.parametrize("ready", [{}, {"capabilities": ["cancel", "deltas"]}])
    def test_missing_capability_rejects_before_start(
        self, hook_worker: Path, ready: Frame
    ) -> None:
        configure(hook_worker, ready=ready)
        with pytest.raises(OrnoError) as caught:
            asyncio.run(
                orno.run(
                    lambda _: PLAN,
                    ask,
                    hooks={"before_llm_call": allow},
                    timeout_secs=WAIT_SECS,
                )
            )
        assert caught.value.kind == "protocol"
        assert caught.value.details == {
            "kind": "protocol",
            "capability": "hooks",
            "worker_version": "0.0.0-stub",
        }
        assert "0.0.0-stub" in str(caught.value)
        assert "upgrade" in str(caught.value)
        assert worker_frames(hook_worker) == []

    @pytest.mark.parametrize(
        ("config", "error", "name"),
        [
            pytest.param([], TypeError, "mapping", id="not-a-mapping"),
            pytest.param(
                {"before_dinner": allow}, ValueError, "before_dinner", id="unknown-key"
            ),
            pytest.param(
                {"after_result": 1}, TypeError, "after_result", id="not-callable"
            ),
        ],
    )
    @pytest.mark.usefixtures("hook_worker")
    def test_invalid_config_rejects_before_launch(
        self,
        monkeypatch: pytest.MonkeyPatch,
        config: object,
        error: type[Exception],
        name: str,
    ) -> None:
        async def reject_launch(*_args: object, **_kwargs: object) -> Never:
            pytest.fail("invalid hook configuration reached worker process creation")

        monkeypatch.setattr(asyncio, "create_subprocess_exec", reject_launch)
        with pytest.raises(error, match=name):
            asyncio.run(
                orno.run(
                    lambda _: PLAN,
                    ask,
                    hooks=cast("LoopHooks", config),
                    timeout_secs=WAIT_SECS,
                )
            )

    @pytest.mark.parametrize(
        ("bad_frame", "field"),
        [
            pytest.param(
                ask_hook(31, "before_llm_call", llm_call="wrong"),
                "llm_call",
                id="invalid-call-kind",
            ),
            pytest.param(
                ask_hook(31, "before_llm_call", llm_call="turn", depth=True),
                "depth",
                id="boolean-depth",
            ),
            pytest.param(
                ask_hook(
                    31,
                    "before_dispatch",
                    turn={
                        "content": "",
                        "calls": [],
                        "reasoning": [],
                        "raw": [{"provider": "anthropic", "model": "m"}],
                    },
                ),
                "data",
                id="raw-without-data",
            ),
            pytest.param(
                ask_hook(
                    31,
                    "after_result",
                    call=cast(Frame, TOOL_CALL),
                    result={**cast(Frame, TOOL_RESULT), "role": "user"},
                ),
                "role",
                id="wrong-result-role",
            ),
        ],
    )
    def test_malformed_hooks_fail_without_calling_a_handler(
        self, hook_worker: Path, bad_frame: Frame, field: str
    ) -> None:
        seen: list[HookContext] = []

        def capture(ctx: HookContext, *_payload: object) -> None:
            seen.append(ctx)

        configure(hook_worker, asks=[bad_frame])
        hooks: LoopHooks = {
            "before_llm_call": capture,
            "before_dispatch": capture,
            "after_result": capture,
        }
        with pytest.raises(OrnoError, match=field) as caught:
            asyncio.run(
                orno.run(lambda _: PLAN, ask, hooks=hooks, timeout_secs=WAIT_SECS)
            )
        assert caught.value.kind == "protocol"
        assert isinstance(caught.value.details, MappingProxyType)
        assert caught.value.details == {"kind": "protocol"}
        assert seen == []
        assert [frame["type"] for frame in worker_frames(hook_worker)] == [
            "start",
            "call",
        ]

    @pytest.mark.parametrize(
        "early", [True, False], ids=["before-started", "unregistered"]
    )
    def test_valid_hook_in_wrong_lifecycle_fails(
        self, hook_worker: Path, early: bool
    ) -> None:
        ran: list[LlmCallKind] = []

        def capture(_ctx: HookContext, kind: LlmCallKind) -> None:
            ran.append(kind)

        if early:
            configure(
                hook_worker, early_hook=ask_hook(41, "before_llm_call", llm_call="turn")
            )
        else:
            configure(
                hook_worker,
                asks=[
                    ask_hook(
                        41,
                        "before_dispatch",
                        turn={"content": "", "calls": [], "reasoning": [], "raw": []},
                    )
                ],
            )
        with pytest.raises(OrnoError, match="hook") as caught:
            asyncio.run(
                orno.run(
                    lambda _: PLAN,
                    ask,
                    hooks={"before_llm_call": capture},
                    timeout_secs=WAIT_SECS,
                )
            )
        assert caught.value.kind == "protocol"
        assert ran == []
        expected = ["start"] if early else ["start", "call"]
        assert [frame["type"] for frame in worker_frames(hook_worker)] == expected


@pytest.mark.usefixtures("no_provider_key")
class TestRealWorkerHooks:
    @pytest.mark.parametrize(
        ("reason", "expected"),
        [("blocked", "blocked"), ("blocked\udcff", r"blocked\udcff")],
        ids=["plain-reason", "surrogate-reason"],
    )
    def test_before_dispatch_abort_prevents_callback_tool(
        self, tmp_path: Path, reason: str, expected: str
    ) -> None:
        from orno import HookAbort

        async def scenario() -> None:
            seen: list[ChatToolCall] = []
            lookups: list[dict[str, JsonValue]] = []

            def lookup(args: dict[str, JsonValue]) -> JsonValue:
                lookups.append(args)
                return "ada"

            def block(_ctx: HookContext, turn: AssistantTurn) -> None:
                seen.extend(turn.calls)
                raise HookAbort(reason)

            async def callback(ctx: RunContext) -> str:
                with pytest.raises(OrnoError) as caught:
                    await ask(ctx)
                assert caught.value.kind == "executor_error"
                assert (
                    f"hook `before_dispatch` aborted the agent run: {expected}"
                    in str(caught.value)
                )
                return "handled"

            async with FakeLlm() as fake:
                fake.reply(
                    tool_calls=[
                        {
                            "name": "callback_lookup",
                            "input": {"q": "ada"},
                            "id": "lookup-1",
                        }
                    ]
                )
                result = await orno.run(
                    lambda _: callback_plan(fake.base_url),
                    callback,
                    cwd=tmp_path,
                    hooks={"before_dispatch": block},
                    tools={"lookup": lookup},
                    timeout_secs=WAIT_SECS,
                )
                assert len(fake.requests) == 1
            assert result.output == "handled"
            assert seen == [TOOL_CALL]
            assert lookups == []

        asyncio.run(scenario())

    def test_hooks_see_each_iteration_and_the_text_only_tool_result(
        self, tmp_path: Path
    ) -> None:
        from orno import HookContext

        async def scenario() -> None:
            seen: list[
                tuple[HookContext, LlmCallKind]
                | tuple[HookContext, ChatToolCall, ToolResultMessage]
            ] = []

            def record_turn(ctx: HookContext, kind: LlmCallKind) -> None:
                seen.append((ctx, kind))

            def record_result(
                ctx: HookContext, call: ChatToolCall, result: ToolResultMessage
            ) -> None:
                seen.append((ctx, call, result))

            async with FakeLlm() as fake:
                fake.reply(
                    tool_calls=[
                        {
                            "name": "callback_lookup",
                            "input": {"q": "ada"},
                            "id": "lookup-1",
                        }
                    ]
                )
                fake.reply(text="done")
                plan = callback_plan(fake.base_url)
                plan["agents"]["helper"]["policy"]["max_iterations"] = 3
                result = await orno.run(
                    lambda _: plan,
                    ask,
                    cwd=tmp_path,
                    hooks={
                        "before_llm_call": record_turn,
                        "after_result": record_result,
                    },
                    tools={"lookup": lambda _: "ada"},
                    timeout_secs=WAIT_SECS,
                )
                assert len(fake.requests) == 2
            assert result.output == "done"
            first_turn = HookContext("helper#1", "helper", 0, 0)
            assert seen == [
                (first_turn, "turn"),
                (
                    first_turn,
                    TOOL_CALL,
                    {"role": "tool_result", "call_id": "lookup-1", "content": "ada"},
                ),
                (HookContext("helper#1", "helper", 0, 1), "turn"),
            ]

        asyncio.run(scenario())

    def test_pending_hook_cancel_settles_when_callback_returns_immediately(
        self, tmp_path: Path
    ) -> None:
        async def scenario() -> None:
            entered = asyncio.Event()
            release = asyncio.Event()
            stopped = asyncio.Event()
            events: list[EventEnvelope] = []

            async def wait(_ctx: HookContext, _kind: LlmCallKind) -> None:
                entered.set()
                try:
                    await release.wait()
                finally:
                    await asyncio.sleep(0)
                    stopped.set()

            async def callback(ctx: RunContext) -> str:
                call = asyncio.create_task(ctx.agent["helper"]("Hold"))
                try:
                    await asyncio.wait_for(entered.wait(), WAIT_SECS / 2)
                except TimeoutError as exc:
                    call.cancel()
                    await asyncio.gather(call, return_exceptions=True)
                    raise AssertionError(
                        "worker never entered the before_llm_call hook"
                    ) from exc
                call.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await call
                return "kept"

            try:
                async with FakeLlm() as fake:
                    fake.reply(text="unexpected model turn")
                    plan = callback_plan(fake.base_url)
                    del plan["callback_tools"]
                    plan["agents"]["helper"]["allowed_tools"] = []
                    result = await orno.run(
                        lambda _: plan,
                        callback,
                        cwd=tmp_path,
                        hooks={"before_llm_call": wait},
                        on_event=events.append,
                        timeout_secs=WAIT_SECS,
                    )
                    assert stopped.is_set(), (
                        "run() returned with its hook task still waiting"
                    )
                    assert fake.requests == ()
                assert result.output == "kept"
            finally:
                release.set()
            [finished] = [
                event
                for envelope in events
                if (event := envelope["event"])["type"] == "node_finished"
                and event["node_id"] == "helper#1"
            ]
            assert finished["ok"] is False
            assert finished["failure"] == {
                "kind": "cancelled",
                "reason": "cancelled by the embedder",
            }

        asyncio.run(scenario())


def test_real_worker_combines_hooks_and_deltas_and_keeps_raw_blocks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    binary = os.environ.get("ORNO_STREAMING_BINARY")
    if not binary:
        pytest.skip("ORNO_STREAMING_BINARY names no test-transport worker")
    from orno import HookContext

    monkeypatch.setenv("ORNO_BINARY", binary)
    tape = tmp_path / "tape.json"
    text = "Hello brave new world"
    tape.write_text(
        json.dumps(
            [
                {
                    "content": text,
                    "finish_reason": "stop",
                    "raw_blocks": [RAW],
                    "reasoning": [REASONING],
                    "usage": {"input_tokens": 1, "output_tokens": 4, "total_tokens": 5},
                }
            ]
        )
    )
    seen: list[tuple[HookContext, LlmCallKind]] = []
    received: list[StreamDelta] = []

    def allow_on_turn(ctx: HookContext, kind: LlmCallKind) -> None:
        seen.append((ctx, kind))

    async def execute(on_delta: DeltaCallback | None) -> AgentResult:
        results: list[AgentResult] = []

        async def callback(ctx: RunContext) -> None:
            agent = ctx.agent["helper"]
            if on_delta is None:
                results.append(await agent("Greet"))
            else:
                results.append(await agent("Greet", on_delta=on_delta))

        await orno.run(
            lambda _: PLAN,
            callback,
            cwd=tmp_path,
            worker_env={
                "PATH": os.environ.get("PATH", ""),
                "ORNO_TEST_LLM_TRANSPORT": "scripted",
                "ORNO_TEST_SCRIPTED_TAPE": str(tape),
            },
            hooks={"before_llm_call": allow_on_turn},
            timeout_secs=WAIT_SECS,
        )
        [result] = results
        return result

    async def scenario() -> None:
        expected_hook = (HookContext("helper#1", "helper", 0, 0), "turn")
        streamed = await execute(received.append)
        assert seen == [expected_hook]
        assert len(received) > 1
        assert {delta["node_id"] for delta in received} == {"helper#1"}
        assert "".join(delta["text"] for delta in received) == streamed.text == text
        [assistant] = [msg for msg in streamed.transcript if msg["role"] == "assistant"]
        assert assistant["content"] == text
        assert assistant.get("raw") == [RAW]
        assert assistant.get("reasoning") == [REASONING]
        assert all("look up the user" not in delta["text"] for delta in received)

        plain = await execute(None)
        assert seen == [expected_hook, expected_hook]
        assert plain.text == text
        [assistant] = [msg for msg in plain.transcript if msg["role"] == "assistant"]
        assert assistant.get("raw") == [RAW]
        assert assistant.get("reasoning") == [REASONING]

    asyncio.run(scenario())


async def typing_checks() -> RunResult[str]:
    """Positive and negative assertions checked by strict mypy."""

    async def before_dispatch(ctx: HookContext, turn: AssistantTurn) -> None:
        assert_type(ctx.iteration, int)
        assert_type(turn.calls, tuple[ChatToolCall, ...])
        assert_type(turn.raw, tuple[RawBlock, ...])

    def wrong(ctx: HookContext) -> None:
        del ctx

    hooks: LoopHooks = {"before_llm_call": allow, "before_dispatch": before_dispatch}
    _wrong: LoopHooks = {"before_llm_call": wrong}  # type: ignore[typeddict-item]
    return await orno.run(lambda _: PLAN, ask, hooks=hooks)
