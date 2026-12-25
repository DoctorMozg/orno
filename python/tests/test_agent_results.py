"""Tests for agent history/transcripts, call tables, run spend, and usage parsing."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Unpack

import pytest

from helpers import FakeEngine, review_plan
from orno import (
    AgentOptions,
    AgentResult,
    EventEnvelope,
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunInfo,
    RunResult,
    run,
)
from orno._context import create_run_context
from orno.testing import FakeLlm, FakeToolCall, FakeUsage

if TYPE_CHECKING:
    from orno import ChatMessage


def _notes_transcript() -> list[JsonValue]:
    """A fresh four-role transcript, so no test sees another's mutation."""
    return [
        {"role": "user", "content": "Read notes.txt"},
        {
            "role": "tool_calls",
            "calls": [
                {
                    "call_id": "c1",
                    "fn_name": "Read",
                    "fn_arguments": {"path": "notes.txt"},
                }
            ],
            "reasoning": [{"type": "thinking", "text": "open the file"}],
        },
        {"role": "tool_result", "call_id": "c1", "content": "ship on Friday"},
        {"role": "assistant", "content": "The notes say ship on Friday."},
    ]


def _ask_review(
    ctx: RunContext, prompt: str, **options: Unpack[AgentOptions]
) -> AgentResult:
    return asyncio.run(ctx.agent["review"](prompt, **options))


class TestAgentHistory:
    @pytest.fixture
    def engine(self) -> FakeEngine:
        return FakeEngine()

    @pytest.fixture
    def ctx(self, engine: FakeEngine) -> RunContext:
        plan: PlanSpec = {
            "budget": {"max_agent_calls": 2, "timeout_secs": 5},
            "agents": {
                "review": {
                    "model": "m",
                    "provider": "openai",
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
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_test"))
        return create_run_context(base, plan, engine)

    def test_history_is_sent_in_the_payload(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply()
        history: list[ChatMessage] = [
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi"},
        ]
        _ask_review(ctx, "and then?", history=history)
        payload = engine.payload()
        assert payload["history"] == history
        assert payload["prompt"] == "and then?"

    def test_an_empty_history_is_still_sent(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply()
        _ask_review(ctx, "hello", history=[])
        assert engine.payload()["history"] == []

    def test_a_call_without_history_sends_no_history_key(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply()
        _ask_review(ctx, "hello")
        assert "history" not in engine.payload()

    def test_result_exposes_the_transcript_in_order(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply(transcript=_notes_transcript())
        result = _ask_review(ctx, "Read notes.txt")
        assert result.transcript == tuple(_notes_transcript())

    def test_a_result_without_transcript_has_an_empty_one(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply()
        assert _ask_review(ctx, "hello").transcript == ()

    def test_a_transcript_continues_as_the_next_history(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply(transcript=_notes_transcript())
        engine.reply(text="Friday it is.")
        first = _ask_review(ctx, "Read notes.txt")
        second = _ask_review(ctx, "", history=first.transcript)
        payload = engine.payload(1)
        assert payload["history"] == _notes_transcript()
        assert payload["prompt"] == ""
        assert second.text == "Friday it is."

    @pytest.mark.parametrize(
        "transcript",
        [
            pytest.param("not a list", id="string"),
            pytest.param(
                {"role": "user", "content": "an object, not a list"}, id="object"
            ),
            pytest.param(
                [{"role": "system", "content": "unknown role"}], id="unknown-role"
            ),
            pytest.param(
                [
                    {
                        "role": "tool_calls",
                        "calls": [{"fn_name": "Read", "fn_arguments": {}}],
                    }
                ],
                id="call-without-call-id",
            ),
            pytest.param(
                [{"role": "user", "content": ["not", "a", "string"]}],
                id="non-string-content",
            ),
        ],
    )
    def test_a_malformed_transcript_is_rejected(
        self, ctx: RunContext, engine: FakeEngine, transcript: JsonValue
    ) -> None:
        engine.reply(transcript=transcript)
        with pytest.raises(OrnoError, match="transcript"):
            _ask_review(ctx, "hello")


class TestUnknownCallNames:
    @pytest.fixture
    def ctx(self) -> RunContext:
        agent = review_plan("http://127.0.0.1:9/v1")["agents"]["review"]
        plan: PlanSpec = {
            "budget": {"max_agent_calls": 1, "timeout_secs": 5},
            "agents": {"a": agent, "b": agent},
            "commands": {
                "build": {"argv": ["make"]},
                "test": {"argv": ["make", "test"]},
            },
        }
        base = PlanContext(env={}, run=RunInfo(id="run_names"))
        return create_run_context(base, plan, FakeEngine())

    def test_an_unknown_agent_lists_the_declared_ones(self, ctx: RunContext) -> None:
        with pytest.raises(KeyError) as failure:
            ctx.agent["x"]
        assert failure.value.args == ("unknown agent 'x'; declared: a, b",)

    def test_an_unknown_command_lists_the_declared_ones(self, ctx: RunContext) -> None:
        with pytest.raises(KeyError) as failure:
            ctx.cmd["deploy"]
        assert failure.value.args == (
            "unknown command 'deploy'; declared: build, test",
        )

    def test_the_tables_stay_read_only_mappings(self, ctx: RunContext) -> None:
        assert list(ctx.agent) == ["a", "b"]
        assert "build" in ctx.cmd
        assert "x" not in ctx.agent
        assert ctx.agent.get("x") is None
        assert callable(ctx.cmd["test"])
        with pytest.raises(TypeError):
            ctx.agent["x"] = ctx.agent["a"]  # type: ignore[index]


def fake_llm_plan(
    base_url: str,
    *,
    model: str = "claude-test",
    max_total_tokens: int | None = None,
) -> PlanSpec:
    return {
        "budget": {
            "max_agent_calls": 1,
            "timeout_secs": 30,
            "max_total_tokens": max_total_tokens,
        },
        "agents": {
            "helper": {
                "provider": "anthropic",
                "model": model,
                "base_url": base_url,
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
    }


class FakeLlmRun:
    """Runs one `helper` call against a FakeLlm and keeps what the callback saw."""

    def __init__(self, cwd: Path) -> None:
        self.cwd = cwd
        self.results: list[AgentResult] = []
        self.call_errors: list[OrnoError] = []
        self.events: list[EventEnvelope] = []

    def ask(
        self,
        plan: Callable[[str], PlanSpec],
        usage: FakeUsage,
        tool_calls: list[FakeToolCall] | None = None,
    ) -> RunResult[None]:
        async def callback(ctx: RunContext) -> None:
            try:
                self.results.append(await ctx.agent["helper"]("Count."))
            except OrnoError as error:
                self.call_errors.append(error)

        async def scenario() -> RunResult[None]:
            async with FakeLlm() as fake:
                if tool_calls is None:
                    fake.reply(text="counted", usage=usage)
                else:
                    fake.reply(tool_calls=tool_calls, usage=usage)
                spec = plan(fake.base_url)
                return await run(
                    lambda _: spec, callback, cwd=self.cwd, on_event=self.events.append
                )

        return asyncio.run(scenario())

    def run_usage(self) -> JsonValue:
        finished = self.events[-1]["event"]
        assert finished["type"] == "run_finished"
        return finished["usage"]


@pytest.fixture
def fake_llm_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeLlmRun:
    # The fake needs no API key; keep one from the developer's shell away from the worker.
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    return FakeLlmRun(tmp_path)


def spend_of(error: OrnoError) -> dict[str, JsonValue]:
    spend = (error.details or {}).get("spend")
    assert isinstance(spend, dict), f"no spend in {error.details!r}"
    return spend


class TestRunSpend:
    def test_token_budget_breach_error_carries_the_run_spend(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            fake_llm_run.ask(
                lambda url: fake_llm_plan(url, max_total_tokens=20),
                {"input_tokens": 30, "output_tokens": 12},
            )

        assert failure.value.kind == "budget_exceeded"
        details = failure.value.details or {}
        assert details["kind"] == "budget_exceeded"
        assert details["budget_kind"] == "tokens"
        spend = spend_of(failure.value)
        total = spend["total_tokens"]
        assert isinstance(total, int)
        assert total > 0
        # The call that crossed the limit was paid for in full.
        assert (spend["input_tokens"], spend["output_tokens"], total) == (30, 12, 42)
        assert spend == fake_llm_run.run_usage()

    def test_node_failure_error_carries_no_spend(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        # Node-failure replies carry no usage, so there is no spend to report.
        fake_llm_run.ask(
            fake_llm_plan,
            {"input_tokens": 5, "output_tokens": 2},
            tool_calls=[{"name": "Unlisted", "input": {}}],
        )

        [error] = fake_llm_run.call_errors
        assert error.kind == "tool_denied"
        assert "spend" not in (error.details or {})

    def test_successful_run_result_exposes_run_usage(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        result = fake_llm_run.ask(
            fake_llm_plan, {"input_tokens": 11, "output_tokens": 7}
        )

        assert result.usage["input_tokens"] == 11
        assert result.usage["output_tokens"] == 7
        assert result.usage["total_tokens"] == 18
        assert result.usage == fake_llm_run.run_usage()

    def test_successful_run_usage_keeps_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        result = fake_llm_run.ask(
            fake_llm_plan,
            {
                "input_tokens": 11,
                "output_tokens": 7,
                "cache_creation_input_tokens": 3,
                "cache_read_input_tokens": 2,
            },
        )

        # genai folds both cache counts into the prompt side: 11 + 3 + 2.
        assert result.usage["input_tokens"] == 16
        assert result.usage.get("cache_read_tokens") == 2
        assert result.usage.get("cache_write_tokens") == 3
        assert result.usage == fake_llm_run.run_usage()


class TestAgentResultUsageAndEffort:
    def test_agent_usage_reports_total_and_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(
            fake_llm_plan,
            {
                "input_tokens": 11,
                "output_tokens": 7,
                "cache_creation_input_tokens": 3,
                "cache_read_input_tokens": 2,
            },
        )

        [result] = fake_llm_run.results
        usage = result.usage
        assert (usage.input_tokens, usage.output_tokens) == (16, 7)
        assert usage.total_tokens == 23
        assert (usage.cache_read_tokens, usage.cache_write_tokens) == (2, 3)

    def test_agent_usage_without_cache_reports_no_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(fake_llm_plan, {"input_tokens": 11, "output_tokens": 7})

        [result] = fake_llm_run.results
        assert result.usage.total_tokens == 18
        assert result.usage.cache_read_tokens is None
        assert result.usage.cache_write_tokens is None

    def test_agent_effort_is_none_without_an_effort(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(fake_llm_plan, {"input_tokens": 1, "output_tokens": 1})

        [result] = fake_llm_run.results
        assert result.effort is None

    def test_agent_effort_reports_requested_and_resolved_levels(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        def plan(base_url: str) -> PlanSpec:
            # A model the transport knows, so the requested level resolves.
            spec = fake_llm_plan(base_url, model="claude-opus-4-5")
            spec["agents"]["helper"]["effort"] = "HIGH"
            return spec

        fake_llm_run.ask(plan, {"input_tokens": 1, "output_tokens": 1})

        [result] = fake_llm_run.results
        assert result.effort == {"requested": "HIGH", "resolved": "high"}


class TestAgentResultUsageParsing:
    @pytest.fixture
    def engine(self) -> FakeEngine:
        return FakeEngine()

    @pytest.fixture
    def ctx(self, engine: FakeEngine) -> RunContext:
        plan = review_plan("http://127.0.0.1:9/v1")
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_usage"))
        return create_run_context(base, plan, engine)

    @pytest.mark.parametrize(
        "effort",
        [
            pytest.param({}, id="effort_absent"),
            pytest.param({"effort": None}, id="effort_null"),
        ],
    )
    def test_usage_from_a_2_3_tape_has_no_total_or_cache_counts(
        self, ctx: RunContext, engine: FakeEngine, effort: dict[str, JsonValue]
    ) -> None:
        engine.reply(usage={"input_tokens": 3, "output_tokens": 1}, **effort)
        result = _ask_review(ctx, "hello")
        assert result.effort is None
        assert (result.usage.input_tokens, result.usage.output_tokens) == (3, 1)
        assert result.usage.total_tokens is None
        assert result.usage.cache_read_tokens is None
        assert result.usage.cache_write_tokens is None

    def test_usage_keeps_a_zero_cache_count_apart_from_none(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply(
            usage={
                "input_tokens": 10,
                "output_tokens": 5,
                "total_tokens": 13,
                "cache_read_tokens": 4,
                "cache_write_tokens": 0,
            }
        )
        usage = _ask_review(ctx, "hello").usage
        assert usage.total_tokens == 13
        assert usage.cache_read_tokens == 4
        assert usage.cache_write_tokens == 0

    def test_effort_resolution_is_parsed(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply(effort={"requested": "LOW", "resolved": None})
        assert _ask_review(ctx, "hello").effort == {
            "requested": "LOW",
            "resolved": None,
        }

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            pytest.param("total_tokens", "13", id="total_tokens_string"),
            pytest.param("cache_read_tokens", True, id="cache_read_bool"),
            pytest.param("cache_write_tokens", 1.5, id="cache_write_float"),
        ],
    )
    def test_a_malformed_usage_count_is_rejected(
        self, ctx: RunContext, engine: FakeEngine, key: str, value: JsonValue
    ) -> None:
        engine.reply(usage={"input_tokens": 3, "output_tokens": 1, key: value})
        with pytest.raises(OrnoError, match=key):
            _ask_review(ctx, "hello")

    def test_a_malformed_effort_is_rejected(
        self, ctx: RunContext, engine: FakeEngine
    ) -> None:
        engine.reply(effort="HIGH")
        with pytest.raises(OrnoError, match="effort"):
            _ask_review(ctx, "hello")
