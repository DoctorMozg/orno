from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Never, cast, get_args

import pytest

import orno
from fake_worker import install_fake_worker
from orno import (
    ChatToolCall,
    JsonValue,
    OrnoError,
    PlanSpec,
    RawBlock,
    RunContext,
    RunResult,
    ToolResultMessage,
)

if TYPE_CHECKING:
    from orno import AssistantTurn, HookContext, LlmCallKind, LoopHooks

WAIT_SECS = 10
Frame = dict[str, JsonValue]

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
def hook_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    return install_fake_worker(monkeypatch, tmp_path, "hooks")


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
