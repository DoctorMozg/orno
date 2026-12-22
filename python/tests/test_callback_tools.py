import asyncio
import logging
import os
import re
import sys
import time
from collections.abc import Mapping
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import TYPE_CHECKING, cast

import pytest

from orno import AgentResult, CallbackToolContext, JsonValue, PlanSpec, RunContext, run
from orno.testing import FakeLlm

if TYPE_CHECKING:
    from orno import CallbackToolFn

MODEL = "claude-test"
ROLE = {"q": "ada"}

# Answers `ready`, records a `start` frame if one arrives, then exits.
STUB_WORKER = """
import json, os, sys
print(json.dumps({"type": "ready", "run_id": "run_stub", "version": "0.0.0", "protocol": 1}), flush=True)
line = sys.stdin.readline()
if line:
    with open(os.environ["ORNO_TEST_START_FILE"], "w") as record:
        record.write(line)
"""


def callback_plan(base_url: str, *, timeout_secs: int | None = None) -> PlanSpec:
    lookup: dict[str, JsonValue] = {
        "description": "Look a user up by name.",
        "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
        "effect": "read_only",
    }
    if timeout_secs is not None:
        lookup["timeout_secs"] = timeout_secs
    return cast(
        PlanSpec,
        {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {
                "helper": {
                    "provider": "anthropic",
                    "model": MODEL,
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
            "callback_tools": {"lookup": lookup},
        },
    )


def as_dict(value: object) -> dict[str, object]:
    assert isinstance(value, dict), f"expected an object, got {value!r}"
    return cast(dict[str, object], value)


def as_list(value: object) -> list[object]:
    assert isinstance(value, list), f"expected a list, got {value!r}"
    return cast(list[object], value)


def text_of(content: object) -> str:
    # Assertions must not depend on whether orno sends a plain string or content blocks.
    if isinstance(content, str):
        return content
    parts: list[str] = []
    for block in as_list(content):
        fields = as_dict(block)
        for key in ("text", "content"):
            if key in fields:
                parts.append(text_of(fields[key]))
    return "".join(parts)


def tool_result_text(request: object) -> str:
    """The text of the single `tool_result` block in the request's last message."""
    last = as_dict(as_list(as_dict(request)["messages"])[-1])
    content = last["content"]
    assert not isinstance(content, str), f"no tool_result in {last!r}"
    results = [
        as_dict(block)
        for block in as_list(content)
        if as_dict(block).get("type") == "tool_result"
    ]
    assert len(results) == 1, f"expected one tool_result, got {results!r}"
    return text_of(results[0]["content"])


async def ask_with_tools(
    fake: FakeLlm, plan: PlanSpec, tools: Mapping[str, "CallbackToolFn"], cwd: Path
) -> AgentResult:
    """One `helper` call scripted to use `callback.lookup` once, then answer `done`."""
    fake.reply(tool_calls=[{"name": "callback_lookup", "input": dict(ROLE)}])
    fake.reply(text="done")
    results: list[AgentResult] = []

    async def callback(ctx: RunContext) -> None:
        results.append(await ctx.agent["helper"]("Who is ada?"))

    await run(lambda _: plan, callback, cwd=cwd, tools=tools)
    return results[0]


@pytest.fixture(autouse=True)
def no_provider_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake needs no API key; make sure none leaks in from the developer's shell."""
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)


def test_callback_tool_result_reaches_the_model(tmp_path: Path) -> None:
    seen: list[dict[str, JsonValue]] = []

    async def lookup(args: dict[str, JsonValue]) -> JsonValue:
        seen.append(args)
        return {"name": "ada", "role": "admin-since-2019"}

    async def scenario() -> tuple[AgentResult, list[object]]:
        async with FakeLlm() as fake:
            plan = callback_plan(fake.base_url)
            result = await ask_with_tools(fake, plan, {"lookup": lookup}, tmp_path)
            return result, list(fake.requests)

    result, requests = asyncio.run(scenario())

    assert seen == [ROLE]
    assert result.text == "done"
    assert len(requests) == 2
    assert "admin-since-2019" in tool_result_text(requests[1])


@pytest.mark.parametrize("raises", [False, True], ids=["result", "handler-type-error"])
def test_callable_tool_receives_frozen_node_context(
    tmp_path: Path, raises: bool
) -> None:
    seen: list[tuple[dict[str, JsonValue], CallbackToolContext]] = []

    class Handler:
        def __call__(
            self, args: dict[str, JsonValue], context: CallbackToolContext
        ) -> JsonValue:
            seen.append((args, context))
            if raises:
                raise TypeError("failure inside callback")
            return "context confirmed"

    async def scenario() -> str:
        async with FakeLlm() as fake:
            await ask_with_tools(
                fake, callback_plan(fake.base_url), {"lookup": Handler()}, tmp_path
            )
            return tool_result_text(fake.requests[1])

    assert asyncio.run(scenario()) == (
        "error: TypeError: failure inside callback" if raises else "context confirmed"
    )
    assert seen == [(ROLE, CallbackToolContext("helper#1"))]
    with pytest.raises(FrozenInstanceError):
        setattr(seen[0][1], "agent_node_id", "different#1")


def test_callback_tool_may_be_a_plain_function(tmp_path: Path) -> None:
    def lookup(args: dict[str, JsonValue]) -> JsonValue:
        return f"user {args['q']} is an admin"

    async def scenario() -> list[object]:
        async with FakeLlm() as fake:
            plan = callback_plan(fake.base_url)
            await ask_with_tools(fake, plan, {"lookup": lookup}, tmp_path)
            return list(fake.requests)

    requests = asyncio.run(scenario())

    assert "user ada is an admin" in tool_result_text(requests[1])


def test_callback_tool_exception_goes_to_the_model_and_the_run_finishes(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    async def lookup(args: dict[str, JsonValue]) -> JsonValue:
        raise LookupError(f"no user named {args['q']}")

    async def scenario() -> tuple[AgentResult, list[object]]:
        async with FakeLlm() as fake:
            plan = callback_plan(fake.base_url)
            result = await ask_with_tools(fake, plan, {"lookup": lookup}, tmp_path)
            return result, list(fake.requests)

    with caplog.at_level(logging.WARNING, logger="orno"):
        result, requests = asyncio.run(scenario())

    assert result.text == "done"
    assert "no user named ada" in tool_result_text(requests[1])
    logged = [
        record
        for record in caplog.records
        if record.name.startswith("orno") and record.exc_info is not None
    ]
    assert logged, "the host logs the handler exception with its traceback"


def test_callback_tool_past_its_timeout_gives_the_model_a_timeout(
    tmp_path: Path,
) -> None:
    async def lookup(_args: dict[str, JsonValue]) -> JsonValue:
        await asyncio.sleep(10)
        return "too late"

    async def scenario() -> tuple[AgentResult, list[object]]:
        async with FakeLlm() as fake:
            plan = callback_plan(fake.base_url, timeout_secs=1)
            result = await ask_with_tools(fake, plan, {"lookup": lookup}, tmp_path)
            return result, list(fake.requests)

    started = time.monotonic()
    result, requests = asyncio.run(scenario())
    elapsed = time.monotonic() - started

    assert result.text == "done"
    fed_back = tool_result_text(requests[1])
    assert re.search(r"timed? ?out", fed_back, re.IGNORECASE), fed_back
    assert "too late" not in fed_back
    assert elapsed < 8, f"the run waited {elapsed:.1f}s for a 1s callback timeout"


@pytest.fixture
def start_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a stub worker that records a `start` frame at the returned path."""
    script = tmp_path / "stub-worker"
    script.write_text(f"#!{sys.executable}\n{STUB_WORKER}")
    script.chmod(0o700)
    frame = tmp_path / "start.json"
    monkeypatch.setenv("ORNO_BINARY", str(script))
    monkeypatch.setenv("ORNO_TEST_START_FILE", str(frame))
    return frame


async def unused_lookup(_args: dict[str, JsonValue]) -> JsonValue:
    pytest.fail("a mismatched tool set must not call any handler")


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
@pytest.mark.parametrize(
    ("declared", "tools", "named"),
    [
        pytest.param(True, None, ["lookup"], id="handler-missing"),
        pytest.param(
            True, {"search": unused_lookup}, ["lookup", "search"], id="renamed"
        ),
        pytest.param(
            True,
            {"lookup": unused_lookup, "search": unused_lookup},
            ["search"],
            id="extra-handler",
        ),
        pytest.param(False, {"lookup": unused_lookup}, ["lookup"], id="none-declared"),
    ],
)
def test_callback_tools_not_matching_the_plan_raise_before_start(
    start_file: Path,
    declared: bool,
    tools: "dict[str, CallbackToolFn] | None",
    named: list[str],
) -> None:
    plan = callback_plan("http://127.0.0.1:9/v1")
    if not declared:
        del cast(dict[str, object], plan)["callback_tools"]
        plan["agents"]["helper"]["allowed_tools"] = []

    def callback(_ctx: RunContext) -> None:
        pytest.fail("a mismatched tool set must not start the run callback")

    with pytest.raises(ValueError, match="lookup|search") as raised:
        asyncio.run(run(lambda _: plan, callback, tools=tools))

    for name in named:
        assert name in str(raised.value)
    assert not start_file.exists(), "the start frame was sent before the tool check"
