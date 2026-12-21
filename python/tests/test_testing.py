import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
import re
import socket
from pathlib import Path
from typing import Protocol, cast
from urllib.parse import urlsplit

import pytest

from orno import (
    AgentResult,
    EventEnvelope,
    JsonValue,
    OrnoError,
    PlanSpec,
    RunContext,
    StreamDelta,
    is_event,
    run,
)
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
                    "max_parse_retries": 0,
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


class _QueuedReplies(Protocol):
    @property
    def pending_replies(self) -> int: ...

    def reply_error(self, status: int, type: str, message: str) -> None: ...


def queued_replies(fake: FakeLlm) -> _QueuedReplies:
    # Keep the planned API typed while running these tests against the baseline.
    return cast(_QueuedReplies, fake)


@asynccontextmanager
async def fixture_socket(
    fake: FakeLlm,
) -> AsyncIterator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    port = urlsplit(fake.base_url).port
    assert port
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        yield reader, writer
    finally:
        writer.close()
        await writer.wait_closed()


def fixture_request(body: bytes, *, target: bytes = b"/v1/messages") -> bytes:
    return (
        b"POST " + target + b" HTTP/1.1\r\nHost: localhost\r\n"
        b"Connection: close\r\nContent-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\n\r\n".encode()
        + body
    )


async def exchange(
    fake: FakeLlm, request: bytes
) -> tuple[int, dict[bytes, bytes], bytes]:
    async with fixture_socket(fake) as (reader, writer):
        writer.write(request)
        await writer.drain()
        status_line, *header_lines = (await reader.readuntil(b"\r\n\r\n")).splitlines()
        status = int(status_line.split()[1])
        headers = {
            key.lower(): value.strip()
            for line in header_lines
            if line
            for key, _, value in [line.partition(b":")]
        }
        return status, headers, await reader.read()


def test_fake_llm_streams_unicode_deltas_and_usage_through_the_worker(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        async with FakeLlm() as fake:
            text = "Café 世界 👋"
            deltas: list[StreamDelta] = []
            results: list[AgentResult] = []
            fake.reply(text, usage={"input_tokens": 11, "output_tokens": 7})

            async def callback(ctx: RunContext) -> None:
                results.append(
                    await ctx.agent["helper"]("Greet.", on_delta=deltas.append)
                )

            await run(lambda _: fake_plan(fake.base_url), callback, cwd=tmp_path)
            [result] = results
            assert result.text == text
            assert deltas
            assert all(
                delta["kind"] == "text" and delta["node_id"] == "helper#1"
                for delta in deltas
            )
            assert "".join(delta["text"] for delta in deltas) == text
            assert (result.usage.input_tokens, result.usage.output_tokens) == (11, 7)
            assert len(fake.requests) == 1
            assert fake.requests[0]["stream"] is True
            assert queued_replies(fake).pending_replies == 0

    asyncio.run(asyncio.wait_for(scenario(), 35))


def test_fake_llm_streams_ordered_anthropic_text_and_tool_blocks() -> None:
    async def scenario() -> None:
        async with FakeLlm() as fake:
            text = "Prépare 🧪"
            tool_input: dict[str, JsonValue] = {"label": "東京"}
            fake.reply(
                text,
                [{"id": "toolu_test", "name": "lookup", "input": tool_input}],
                {"input_tokens": 8, "output_tokens": 3},
            )
            body = {"model": MODEL, "stream": True}
            status, headers, response = await exchange(
                fake, fixture_request(json.dumps(body).encode())
            )
            assert status == 200
            assert headers[b"content-type"].split(b";")[0] == b"text/event-stream"
            frames: list[dict[str, object]] = []
            for frame in response.replace(b"\r\n", b"\n").strip().split(b"\n\n"):
                event, data = frame.splitlines()
                assert data.startswith(b"data: ")
                payload = as_dict(json.loads(data.removeprefix(b"data: ")))
                assert event.decode() == f"event: {payload['type']}"
                frames.append(payload)

            start, *blocks, finish, stop = frames
            assert start["type"] == "message_start"
            message = as_dict(start["message"])
            assert message["content"] == []
            assert as_dict(message["usage"])["input_tokens"] == 8
            assert finish["type"] == "message_delta"
            assert as_dict(finish["delta"])["stop_reason"] == "tool_use"
            assert as_dict(finish["usage"])["output_tokens"] == 3
            assert stop["type"] == "message_stop"

            cursor = 0
            for index, block_type, delta_type, key in (
                (0, "text", "text_delta", "text"),
                (1, "tool_use", "input_json_delta", "partial_json"),
            ):
                first = blocks[cursor]
                assert (first["type"], first["index"]) == ("content_block_start", index)
                content = as_dict(first["content_block"])
                assert content["type"] == block_type
                cursor += 1
                deltas: list[str] = []
                while blocks[cursor]["type"] == "content_block_delta":
                    assert blocks[cursor]["index"] == index
                    delta = as_dict(blocks[cursor]["delta"])
                    assert delta["type"] == delta_type
                    value = delta[key]
                    assert isinstance(value, str)
                    deltas.append(value)
                    cursor += 1
                assert deltas
                assert (blocks[cursor]["type"], blocks[cursor]["index"]) == (
                    "content_block_stop",
                    index,
                )
                cursor += 1
                if block_type == "text":
                    assert f"{content['text']}{''.join(deltas)}" == text
                else:
                    assert (content["id"], content["name"]) == ("toolu_test", "lookup")
                    assert json.loads("".join(deltas)) == tool_input
            assert cursor == len(blocks)
            assert list(fake.requests) == [body]

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_fake_llm_serves_typed_http_errors_and_success_from_one_queue() -> None:
    async def scenario() -> None:
        async with FakeLlm() as fake:
            first = {
                "model": MODEL,
                "messages": [{"role": "user", "content": "First"}],
                "stream": True,
            }
            second = {
                "model": MODEL,
                "messages": [{"role": "user", "content": "Second"}],
            }
            assert queued_replies(fake).pending_replies == 0
            queued_replies(fake).reply_error(
                401, "authentication_error", "fixture says no"
            )
            fake.reply(text="accepted")
            assert queued_replies(fake).pending_replies == 2

            status, _, rejected = await exchange(
                fake, fixture_request(json.dumps(first).encode())
            )
            assert status == 401
            assert json.loads(rejected) == {
                "type": "error",
                "error": {"type": "authentication_error", "message": "fixture says no"},
            }
            assert queued_replies(fake).pending_replies == 1
            assert list(fake.requests) == [first]

            status, _, accepted = await exchange(
                fake, fixture_request(json.dumps(second).encode())
            )
            assert status == 200
            assert as_dict(json.loads(accepted))["content"] == [
                {"type": "text", "text": "accepted"}
            ]
            assert queued_replies(fake).pending_replies == 0
            assert list(fake.requests) == [first, second]

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_fake_llm_authentication_failure_does_not_consume_the_next_worker_reply(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        async with FakeLlm() as fake:
            failures: list[str] = []
            prompts = ["First.", "Second."]
            queued_replies(fake).reply_error(
                401, "authentication_error", "fixture says no"
            )
            fake.reply(text="accepted")

            def on_event(envelope: EventEnvelope) -> None:
                event = envelope["event"]
                if is_event(event, "llm_request_failed"):
                    failures.append(event["failure"]["kind"])

            async def callback(ctx: RunContext) -> str:
                with pytest.raises(OrnoError):
                    await ctx.agent["helper"](prompts[0])
                assert queued_replies(fake).pending_replies == 1
                assert len(fake.requests) == 1
                return (await ctx.agent["helper"](prompts[1])).text

            plan = fake_plan(fake.base_url, max_agent_calls=2)
            result = await run(
                lambda _: plan, callback, cwd=tmp_path, on_event=on_event
            )
            assert result.output == "accepted"
            assert failures == ["auth_failed"]
            assert [request["model"] for request in fake.requests] == [MODEL, MODEL]
            assert [
                text_of(as_dict(messages_of(request)[0])["content"])
                for request in fake.requests
            ] == prompts
            assert queued_replies(fake).pending_replies == 0

    asyncio.run(asyncio.wait_for(scenario(), 35))


@pytest.mark.parametrize(
    ("request_bytes", "statuses"),
    [
        pytest.param(fixture_request(b"{"), (400,), id="malformed_json"),
        pytest.param(
            fixture_request(b'{"padding":"' + b"x" * (2**20 + 1) + b'"}'),
            (413,),
            id="oversized_json",
        ),
        pytest.param(
            fixture_request(b"{}").replace(
                b"Host: localhost\r\n",
                b"Host: localhost\r\nX-Test: " + b"x" * 32768 + b"\r\n",
            ),
            (431,),
            id="oversized_headers",
        ),
        pytest.param(
            fixture_request(b"{}", target=b"/" + b"x" * 32768),
            (400, 414),
            id="oversized_request_line",
        ),
    ],
)
def test_fake_llm_rejects_bad_requests_without_recording_or_consuming_a_reply(
    request_bytes: bytes, statuses: tuple[int, ...]
) -> None:
    async def scenario() -> None:
        async with FakeLlm() as fake:
            fake.reply(text="still queued")

            status, _, _ = await exchange(fake, request_bytes)
            assert status in statuses
            assert list(fake.requests) == []
            assert queued_replies(fake).pending_replies == 1

            body = {"model": MODEL}
            status, _, accepted = await exchange(
                fake, fixture_request(json.dumps(body).encode())
            )
            assert status == 200
            assert as_dict(json.loads(accepted))["content"] == [
                {"type": "text", "text": "still queued"}
            ]
            assert list(fake.requests) == [body]
            assert queued_replies(fake).pending_replies == 0

    asyncio.run(asyncio.wait_for(scenario(), 5))


def test_fake_llm_closes_active_sockets_after_a_client_drops_a_partial_request() -> (
    None
):
    async def scenario() -> None:
        fake = FakeLlm()
        partial = fixture_request(b"{}")[:-1]
        async with fake:
            fake.reply(text="still queued")
            async with fixture_socket(fake) as (abandoned_reader, abandoned_writer):
                abandoned_writer.write(partial)
                await abandoned_writer.drain()
                abandoned_writer.write_eof()
                assert await abandoned_reader.read() == b""

            async with AsyncExitStack() as active_socket:
                active_reader, active_writer = await active_socket.enter_async_context(
                    fixture_socket(fake)
                )
                active_writer.write(
                    b"GET /fixture-probe HTTP/1.1\r\nHost: localhost\r\n"
                    b"Connection: keep-alive\r\n\r\n"
                )
                await active_writer.drain()
                status, *headers = (
                    await active_reader.readuntil(b"\r\n\r\n")
                ).splitlines()
                assert status.split()[1] == b"404"
                [length] = [
                    int(header.partition(b":")[2])
                    for header in headers
                    if header.lower().startswith(b"content-length:")
                ]
                probe = as_dict(json.loads(await active_reader.readexactly(length)))
                assert as_dict(probe["error"])["type"] == "not_found_error"

                active_writer.write(partial)
                await active_writer.drain()
                await fake.__aexit__(None, None, None)
                # Closing with unread request bytes can reset the peer on Linux.
                with suppress(ConnectionResetError):
                    assert await active_reader.read() == b""
                with suppress(ConnectionResetError):
                    await active_socket.aclose()
            assert list(fake.requests) == []
            assert queued_replies(fake).pending_replies == 1

    asyncio.run(asyncio.wait_for(scenario(), 5))
