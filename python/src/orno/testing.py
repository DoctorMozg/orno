"""An offline stand-in for the Anthropic Messages API, for testing pipelines."""

import asyncio
import json
import logging
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from types import TracebackType
from typing import NotRequired, Self, TypedDict, cast

from ._types import JsonValue

__all__ = ["FakeLlm", "FakeToolCall", "FakeUsage"]

_LOG = logging.getLogger(__name__)
_MESSAGES_PATH = "/v1/messages"
# genai reads usage counts as i32 and turns larger values into 0.
_INT32_MAX = 2**31 - 1
_REQUIRED_COUNTS = ("input_tokens", "output_tokens")
_OPTIONAL_COUNTS = ("cache_creation_input_tokens", "cache_read_input_tokens")
_CACHE_CREATION_COUNTS = ("ephemeral_5m_input_tokens", "ephemeral_1h_input_tokens")


class FakeToolCall(TypedDict):
    """One `tool_use` block; `id` defaults to a generated `toolu_fake_<n>`."""

    name: str
    input: dict[str, JsonValue]
    id: NotRequired[str]


class FakeUsage(TypedDict):
    """The `usage` block of a reply, passed through to the agent unchanged."""

    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: NotRequired[int]
    cache_read_input_tokens: NotRequired[int]
    cache_creation: NotRequired[dict[str, int]]


@dataclass(frozen=True)
class _Request:
    method: str
    path: str
    body: bytes
    keep_alive: bool


class _BadRequest(Exception):
    pass


class FakeLlm:
    """A loopback Anthropic Messages server that answers with queued replies.

    Use it as `async with FakeLlm() as fake:` and point an `anthropic` agent's
    `base_url` at `fake.base_url`. Streaming requests are not supported.
    """

    def __init__(self) -> None:
        self._replies: deque[dict[str, JsonValue]] = deque()
        self._requests: list[dict[str, JsonValue]] = []
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._port: int | None = None
        self._tool_ids = 0

    @property
    def base_url(self) -> str:
        """The value for an agent's `base_url`, such as `http://127.0.0.1:<port>/v1`."""
        if self._port is None:
            raise RuntimeError(
                "FakeLlm is not running; use it as `async with FakeLlm()`"
            )
        return f"http://127.0.0.1:{self._port}/v1"

    @property
    def requests(self) -> Sequence[dict[str, JsonValue]]:
        """The request bodies received so far, oldest first."""
        return tuple(self._requests)

    def reply(
        self,
        text: str | None = None,
        tool_calls: Sequence[FakeToolCall] | None = None,
        usage: FakeUsage | None = None,
    ) -> None:
        """Queue one response; replies are served in the order they were queued."""
        if text is None and not tool_calls:
            raise ValueError("FakeLlm.reply() needs text, tool_calls, or both")
        if text is not None and not isinstance(text, str):
            raise TypeError(f"FakeLlm.reply() text must be a string, got {text!r}")
        content: list[JsonValue] = []
        if text is not None:
            content.append({"type": "text", "text": text})
        for call in tool_calls or ():
            content.append(self._tool_use(call))
        self._replies.append(
            {
                "content": content,
                "stop_reason": "tool_use" if tool_calls else "end_turn",
                "usage": self._usage(usage),
            }
        )

    async def __aenter__(self) -> Self:
        if self._server is not None:
            raise RuntimeError(
                "FakeLlm is already running; exit its `async with` before entering again"
            )
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self._port = cast(int, self._server.sockets[0].getsockname()[1])
        _LOG.debug("FakeLlm listening on port %d", self._port)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        server, self._server, self._port = self._server, None, None
        if server is None:
            return
        server.close()
        # wait_closed() also waits for keep-alive connections, so drop them first.
        for writer in list(self._writers):
            writer.close()
        await server.wait_closed()
        _LOG.debug("FakeLlm stopped after %d requests", len(self._requests))

    def _tool_use(self, call: FakeToolCall) -> dict[str, JsonValue]:
        name, arguments = call.get("name"), call.get("input")
        if not isinstance(name, str) or not name:
            raise TypeError(f"FakeLlm tool call needs a non-empty `name`, got {call!r}")
        if not isinstance(arguments, dict):
            raise TypeError(f"FakeLlm tool call `input` must be a dict, got {call!r}")
        call_id = call.get("id")
        if call_id is None:
            self._tool_ids += 1
            call_id = f"toolu_fake_{self._tool_ids}"
        elif not isinstance(call_id, str):
            raise TypeError(f"FakeLlm tool call `id` must be a string, got {call!r}")
        return {"type": "tool_use", "id": call_id, "name": name, "input": arguments}

    @staticmethod
    def _usage(usage: FakeUsage | None) -> dict[str, JsonValue]:
        if usage is None:
            return {"input_tokens": 0, "output_tokens": 0}
        fields: Mapping[str, object] = usage
        for key in _REQUIRED_COUNTS:
            _check_count(key, fields.get(key))
        for key in _OPTIONAL_COUNTS:
            if key in fields:
                _check_count(key, fields[key])
        if "cache_creation" in fields:
            cache_creation = fields["cache_creation"]
            if not isinstance(cache_creation, dict):
                raise TypeError(
                    "FakeLlm usage `cache_creation` must be a dict, "
                    f"got {cache_creation!r}"
                )
            for key in _CACHE_CREATION_COUNTS:
                if key in cache_creation:
                    _check_count(f"cache_creation.{key}", cache_creation[key])
        return cast(dict[str, JsonValue], dict(usage))

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._writers.add(writer)
        try:
            while True:
                try:
                    request = await _read_request(reader)
                except _BadRequest as error:
                    writer.write(
                        _response(
                            400, _error("invalid_request_error", str(error)), False
                        )
                    )
                    await writer.drain()
                    return
                if request is None:
                    return
                status, body = self._answer(request)
                writer.write(_response(status, body, request.keep_alive))
                await writer.drain()
                if not request.keep_alive:
                    return
        except (ConnectionError, asyncio.IncompleteReadError) as error:
            _LOG.debug("FakeLlm connection dropped: %s", error)
        finally:
            self._writers.discard(writer)
            writer.close()

    def _answer(self, request: _Request) -> tuple[int, dict[str, JsonValue]]:
        route = f"{request.method} {request.path}"
        if route != f"POST {_MESSAGES_PATH}":
            message = (
                f"FakeLlm: no route for {route}; agents call POST {_MESSAGES_PATH}"
            )
            return 404, _error("not_found_error", message)
        try:
            body = cast(JsonValue, json.loads(request.body))
        except ValueError as error:
            return 400, _error(
                "invalid_request_error", f"FakeLlm: invalid JSON body: {error}"
            )
        if not isinstance(body, dict):
            return 400, _error(
                "invalid_request_error", "FakeLlm: body must be a JSON object"
            )
        self._requests.append(body)
        number = len(self._requests)
        if not self._replies:
            _LOG.warning("FakeLlm has no reply queued for request %d", number)
            message = (
                f"FakeLlm: no reply queued for request {number}; "
                "call reply() before the agent call"
            )
            return 500, _error("api_error", message)
        _LOG.debug("FakeLlm answering request %d", number)
        reply = self._replies.popleft()
        return 200, {
            "id": f"msg_fake_{number}",
            "type": "message",
            "role": "assistant",
            "model": body.get("model"),
            **reply,
            "stop_sequence": None,
        }


def _check_count(name: str, count: object) -> None:
    # bool subclasses int, and True would serialize as a JSON boolean.
    if (
        isinstance(count, bool)
        or not isinstance(count, int)
        or not 0 <= count <= _INT32_MAX
    ):
        raise TypeError(
            f"FakeLlm usage `{name}` must be an int in 0..{_INT32_MAX}, got {count!r}"
        )


def _error(kind: str, message: str) -> dict[str, JsonValue]:
    return {"type": "error", "error": {"type": kind, "message": message}}


def _response(status: int, body: JsonValue, keep_alive: bool) -> bytes:
    payload = json.dumps(body).encode()
    head = (
        f"HTTP/1.1 {status} {HTTPStatus(status).phrase}\r\n"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n\r\n"
    )
    return head.encode("ascii") + payload


async def _read_request(reader: asyncio.StreamReader) -> _Request | None:
    line = await reader.readline()
    if not line:
        return None
    parts = line.decode("latin-1").split()
    if len(parts) != 3 or not parts[2].startswith("HTTP/"):
        raise _BadRequest(f"FakeLlm: malformed request line {line!r}")
    method, target, version = parts
    headers: dict[str, str] = {}
    while (header := await reader.readline()) not in (b"\r\n", b"\n", b""):
        name, _, value = header.decode("latin-1").partition(":")
        headers[name.strip().lower()] = value.strip()
    if "chunked" in headers.get("transfer-encoding", "").lower():
        raise _BadRequest("FakeLlm: chunked request bodies are not supported")
    try:
        length = int(headers.get("content-length", "0"))
    except ValueError as error:
        raise _BadRequest(f"FakeLlm: invalid Content-Length: {error}") from error
    body = await reader.readexactly(length) if length > 0 else b""
    connection = headers.get("connection", "").lower()
    keep_alive = connection != "close" and (
        version != "HTTP/1.0" or connection == "keep-alive"
    )
    return _Request(method, target.partition("?")[0], body, keep_alive)
