"""Real-worker loop hook tests and hook typing checks."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, assert_type

import pytest

import orno
from orno import (
    AgentResult,
    ChatToolCall,
    DeltaCallback,
    EventEnvelope,
    JsonValue,
    OrnoError,
    RawBlock,
    RunContext,
    RunResult,
    StreamDelta,
    ToolResultMessage,
)
from orno.testing import FakeLlm
from test_callback_tools import callback_plan
from test_callback_tools import no_provider_key as no_provider_key
from test_hooks import PLAN, RAW, REASONING, TOOL_CALL, WAIT_SECS, allow, ask

if TYPE_CHECKING:
    from orno import AssistantTurn, HookContext, LlmCallKind, LoopHooks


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
    streaming_binary: None, tmp_path: Path
) -> None:
    from orno import HookContext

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
