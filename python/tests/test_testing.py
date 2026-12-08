import asyncio
import re
import socket
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import pytest

from orno import AgentResult, OrnoError, PlanSpec, RunContext, run
from orno.testing import FakeLlm, FakeUsage

MODEL = "claude-test"
# genai reads Anthropic usage counts as i32, so larger values turn into 0.
INT32_MAX = 2**31 - 1


def fake_plan(base_url: str, *, max_agent_calls: int = 1) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": max_agent_calls, "timeout_secs": 30},
        "agents": {
            "helper": {
                "provider": "anthropic",
                "model": MODEL,
                "base_url": base_url,
                "policy": {
                    "max_iterations": 2,
                    "max_total_tokens": 10_000,
                    "max_tool_calls": 1,
                    "max_subagent_depth": 0,
                    "allow_network": False,
                    "allow_mutations": False,
                    "on_parse_error": "fail",
                },
            }
        },
    }


async def ask(plan: PlanSpec, prompt: str, cwd: Path) -> AgentResult:
    results: list[AgentResult] = []

    async def callback(ctx: RunContext) -> None:
        results.append(await ctx.agent["helper"](prompt))

    await run(lambda _: plan, callback, cwd=cwd)
    return results[0]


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


def blocks_of(message: object, block_type: str) -> list[dict[str, object]]:
    content = as_dict(message)["content"]
    if isinstance(content, str):
        return []
    blocks = [as_dict(block) for block in as_list(content)]
    return [block for block in blocks if block.get("type") == block_type]


def messages_of(request: object) -> list[object]:
    return as_list(as_dict(request)["messages"])


@pytest.fixture(autouse=True)
def no_provider_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake needs no API key; make sure none leaks in from the developer's shell."""
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)


def test_fake_llm_returns_canned_text_and_records_the_request(tmp_path: Path) -> None:
    prompt = "Say hello to the test."

    async def scenario() -> tuple[AgentResult, list[object]]:
        async with FakeLlm() as fake:
            fake.reply(text="hello from fake")
            result = await ask(fake_plan(fake.base_url), prompt, tmp_path)
            return result, list(fake.requests)

    result, requests = asyncio.run(scenario())

    assert result.text == "hello from fake"
    assert len(requests) == 1
    assert as_dict(requests[0])["model"] == MODEL
    first = as_dict(messages_of(requests[0])[0])
    assert first["role"] == "user"
    assert prompt in text_of(first["content"])


def test_fake_llm_scripts_a_tool_call_then_a_text_reply(tmp_path: Path) -> None:
    (tmp_path / "notes.txt").write_text("the secret word is pelican\n")

    async def scenario() -> tuple[AgentResult, list[object]]:
        async with FakeLlm() as fake:
            plan = fake_plan(fake.base_url)
            agent = plan["agents"]["helper"]
            agent["allowed_tools"] = ["Read"]
            agent["policy"]["roots"] = [str(tmp_path)]
            fake.reply(
                # No `id`: the fake generates one, and the tool result must echo it back.
                tool_calls=[{"name": "Read", "input": {"path": "notes.txt"}}]
            )
            fake.reply(text="the word was pelican")
            result = await ask(plan, "What is the secret word?", tmp_path)
            return result, list(fake.requests)

    result, requests = asyncio.run(scenario())

    assert result.text == "the word was pelican"
    assert len(requests) == 2
    assistant, tool_turn = messages_of(requests[1])[-2:]
    tool_uses = blocks_of(assistant, "tool_use")
    assert len(tool_uses) == 1
    tool_use = tool_uses[0]
    assert tool_use["name"] == "Read"
    tool_use_id = tool_use["id"]
    assert isinstance(tool_use_id, str)
    assert tool_use_id
    results = blocks_of(tool_turn, "tool_result")
    assert [block["tool_use_id"] for block in results] == [tool_use_id]
    assert "the secret word is pelican" in text_of(results[0]["content"])


def test_fake_llm_usage_reaches_the_agent_result(tmp_path: Path) -> None:
    async def scenario() -> AgentResult:
        async with FakeLlm() as fake:
            fake.reply(text="counted", usage={"input_tokens": 11, "output_tokens": 7})
            return await ask(fake_plan(fake.base_url), "Count.", tmp_path)

    usage = asyncio.run(scenario()).usage
    assert (usage.input_tokens, usage.output_tokens) == (11, 7)


@pytest.mark.parametrize(
    "usage",
    [
        {"input_tokens": True, "output_tokens": 1},
        {"input_tokens": 1, "output_tokens": False},
    ],
    ids=["input_tokens_true", "output_tokens_false"],
)
def test_fake_llm_reply_rejects_bool_usage_counts(usage: FakeUsage) -> None:
    # bool subclasses int, so only an explicit check keeps True from serializing as a count.
    with pytest.raises(TypeError, match="usage"):
        FakeLlm().reply(text="x", usage=usage)


def usage_with(field: str, value: object) -> FakeUsage:
    """A valid usage block with one field, or one `cache_creation.<key>`, set to `value`."""
    usage: dict[str, object] = {"input_tokens": 1, "output_tokens": 1}
    parent, _, child = field.partition(".")
    usage[parent] = {child: value} if child else value
    return cast(FakeUsage, usage)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        pytest.param("cache_read_input_tokens", True, id="cache_read_bool"),
        pytest.param("cache_read_input_tokens", "5", id="cache_read_string"),
        pytest.param("cache_read_input_tokens", -1, id="cache_read_negative"),
        pytest.param("cache_read_input_tokens", 1.5, id="cache_read_float"),
        pytest.param(
            "cache_read_input_tokens", INT32_MAX + 1, id="cache_read_too_large"
        ),
        pytest.param(
            "cache_creation_input_tokens", True, id="cache_creation_count_bool"
        ),
        pytest.param(
            "cache_creation_input_tokens",
            INT32_MAX + 1,
            id="cache_creation_count_too_large",
        ),
        pytest.param(
            "cache_creation.ephemeral_5m_input_tokens", True, id="ephemeral_5m_bool"
        ),
        pytest.param(
            "cache_creation.ephemeral_5m_input_tokens", "5", id="ephemeral_5m_string"
        ),
        pytest.param(
            "cache_creation.ephemeral_5m_input_tokens", -1, id="ephemeral_5m_negative"
        ),
        pytest.param(
            "cache_creation.ephemeral_5m_input_tokens", 1.5, id="ephemeral_5m_float"
        ),
        pytest.param(
            "cache_creation.ephemeral_5m_input_tokens",
            INT32_MAX + 1,
            id="ephemeral_5m_too_large",
        ),
        pytest.param(
            "cache_creation.ephemeral_1h_input_tokens", -1, id="ephemeral_1h_negative"
        ),
        pytest.param(
            "cache_creation.ephemeral_1h_input_tokens",
            INT32_MAX + 1,
            id="ephemeral_1h_too_large",
        ),
        pytest.param("cache_creation", [1], id="cache_creation_list"),
        pytest.param("cache_creation", 5, id="cache_creation_int"),
        pytest.param("input_tokens", INT32_MAX + 1, id="input_tokens_too_large"),
        pytest.param("output_tokens", INT32_MAX + 1, id="output_tokens_too_large"),
    ],
)
def test_fake_llm_reply_rejects_bad_usage_naming_the_field(
    field: str, value: object
) -> None:
    # A bare `cache_creation` must not match a message naming only `cache_creation_input_tokens`.
    pattern = "cache_creation(?!_)" if field == "cache_creation" else re.escape(field)
    with pytest.raises(TypeError, match=pattern):
        FakeLlm().reply(text="x", usage=usage_with(field, value))


def test_fake_llm_reply_accepts_usage_counts_at_the_int32_bounds() -> None:
    fake = FakeLlm()
    for count in (0, INT32_MAX):
        fake.reply(
            text="x",
            usage={
                "input_tokens": count,
                "output_tokens": count,
                "cache_creation_input_tokens": count,
                "cache_read_input_tokens": count,
                "cache_creation": {
                    "ephemeral_5m_input_tokens": count,
                    "ephemeral_1h_input_tokens": count,
                },
            },
        )


def test_fake_llm_full_usage_block_reaches_the_agent_result(tmp_path: Path) -> None:
    async def scenario() -> AgentResult:
        async with FakeLlm() as fake:
            fake.reply(
                text="counted",
                usage={
                    "input_tokens": 11,
                    "output_tokens": 7,
                    "cache_creation_input_tokens": 3,
                    "cache_read_input_tokens": 2,
                    "cache_creation": {
                        "ephemeral_5m_input_tokens": 1,
                        "ephemeral_1h_input_tokens": 2,
                    },
                },
            )
            return await ask(fake_plan(fake.base_url), "Count.", tmp_path)

    usage = asyncio.run(scenario()).usage
    # genai folds both cache counts into the prompt side: 11 + 3 + 2.
    assert (usage.input_tokens, usage.output_tokens) == (16, 7)


def test_fake_llm_reentering_an_open_fake_raises_and_keeps_the_first_server() -> None:
    async def scenario() -> int:
        async with FakeLlm() as fake:
            base_url = fake.base_url
            with pytest.raises(RuntimeError):
                await fake.__aenter__()
            assert fake.base_url == base_url
            port = urlsplit(base_url).port
            assert port
            with socket.create_connection(("127.0.0.1", port), timeout=2):
                pass
            return port

    port = asyncio.run(scenario())
    with pytest.raises(OSError):
        socket.create_connection(("127.0.0.1", port), timeout=2).close()


def test_fake_llm_exhausted_queue_fails_the_call_naming_the_fake(
    tmp_path: Path,
) -> None:
    first_texts: list[str] = []
    failures: list[OrnoError] = []

    async def scenario() -> None:
        async with FakeLlm() as fake:
            fake.reply(text="only one")

            async def callback(ctx: RunContext) -> None:
                first_texts.append((await ctx.agent["helper"]("First.")).text)
                # orno retries the fake's HTTP 500 a few times before giving up.
                try:
                    await ctx.agent["helper"]("Second.")
                except OrnoError as error:
                    failures.append(error)

            plan = fake_plan(fake.base_url, max_agent_calls=2)
            await run(lambda _: plan, callback, cwd=tmp_path)

    asyncio.run(scenario())
    assert first_texts == ["only one"]
    assert len(failures) == 1, "the second call should fail with an empty queue"
    failure = failures[0]
    assert "FakeLlm" in f"{failure} {failure.details!r}"


def test_fake_llm_binds_loopback_and_stops_listening_on_exit() -> None:
    async def scenario() -> int:
        async with FakeLlm() as fake:
            url = urlsplit(fake.base_url)
            assert url.scheme == "http"
            assert url.hostname == "127.0.0.1"
            assert url.port
            # A blocking connect is safe here: the kernel backlog completes the handshake.
            with socket.create_connection(("127.0.0.1", url.port), timeout=2):
                pass
            return url.port

    port = asyncio.run(scenario())
    with pytest.raises(OSError):
        socket.create_connection(("127.0.0.1", port), timeout=2).close()
