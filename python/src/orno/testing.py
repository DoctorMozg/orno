"""An offline stand-in for the Anthropic Messages API, for testing pipelines."""

import asyncio
import json
import logging
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from types import TracebackType
from typing import Never, NotRequired, Self, TypedDict, cast

from ._types import JsonValue

__all__ = ["FakeLlm", "FakeToolCall", "FakeUsage"]

_LOG = logging.getLogger(__name__)
_MESSAGES_PATH = "/v1/messages"
_MAX_LINE_BYTES = 16 * 1024
_MAX_HEADER_BYTES = 16 * 1024
_MAX_BODY_BYTES = 1024 * 1024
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
class _MessageReply:
    content: list[dict[str, JsonValue]]
    stop_reason: str
    usage: dict[str, JsonValue]


@dataclass(frozen=True)
class _ErrorReply:
    status: int
    body: dict[str, JsonValue]


@dataclass(frozen=True)
class _Request:
    method: str
    path: str
    body: bytes
    keep_alive: bool


class _BadRequest(Exception):
    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.status = status


class FakeLlm:
    """A loopback Anthropic Messages server that answers with queued replies.

    Use it as `async with FakeLlm() as fake:` and point an `anthropic` agent's
    `base_url` at `fake.base_url`.
    """

    def __init__(self) -> None:
        self._replies: deque[_MessageReply | _ErrorReply] = deque()
        self._requests: list[dict[str, JsonValue]] = []
        self._server: asyncio.Server | None = None
        self._connections: dict[asyncio.StreamWriter, asyncio.Task[None]] = {}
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

    @property
    def pending_replies(self) -> int:
        """The number of queued replies that have yet to be served."""
        return len(self._replies)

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
        content: list[dict[str, JsonValue]] = []
        if text is not None:
            content.append({"type": "text", "text": text})
        for call in tool_calls or ():
            content.append(self._tool_use(call))
        self._replies.append(
            _MessageReply(
                content, "tool_use" if tool_calls else "end_turn", self._usage(usage)
            )
        )

    def reply_error(self, status: int, type: str, message: str) -> None:
        """Queue an Anthropic HTTP error in the same order as successful replies."""
        if not isinstance(status, int) or not 400 <= status <= 599:
            raise ValueError(
                f"FakeLlm error status must be an integer in 400..599, got {status!r}"
            )
        if not isinstance(type, str) or not type or not isinstance(message, str):
            raise TypeError("FakeLlm error needs a non-empty type and a string message")
        self._replies.append(_ErrorReply(status, _error(type, message)))

    async def __aenter__(self) -> Self:
        if self._server is not None:
            raise RuntimeError(
                "FakeLlm is already running; exit its `async with` before entering again"
            )
        server: asyncio.Server | None = None

        def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            # An accept already scheduled by the loop can run after server.close().
            if server is None or not server.is_serving():
                writer.close()
            self._connections[writer] = asyncio.create_task(self._serve(reader, writer))

        server = await asyncio.start_server(
            accept, "127.0.0.1", 0, limit=_MAX_LINE_BYTES
        )
        self._server = server
        self._port = cast(int, server.sockets[0].getsockname()[1])
        _LOG.debug("FakeLlm listening on port %d", self._port)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        server, self._port = self._server, None
        if server is None:
            return
        server.close()
        # Abort writes to clients that stopped reading before waiting for shutdown.
        for writer in self._connections:
            writer.transport.abort()
        try:
            await asyncio.gather(*self._connections.values())
            await server.wait_closed()
        finally:
            self._server = None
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
        try:
            while not writer.is_closing():
                try:
                    request = await _read_request(reader)
                except _BadRequest as error:
                    writer.write(
                        _response(
                            error.status,
                            _error("invalid_request_error", str(error)),
                            False,
                        )
                    )
                    await writer.drain()
                    # Closing with unread TCP data can reset the error response.
                    writer.write_eof()
                    while await reader.read(_MAX_LINE_BYTES):
                        pass
                    return
                if writer.is_closing():
                    return
                status, body = self._answer(request)
                writer.write(_response(status, body, request.keep_alive))
                await writer.drain()
                if not request.keep_alive:
                    return
        except (ConnectionError, asyncio.IncompleteReadError) as error:
            _LOG.debug("FakeLlm connection dropped: %s", error)
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError as error:
                _LOG.debug("FakeLlm connection dropped during close: %s", error)
            finally:
                self._connections.pop(writer, None)

    def _answer(self, request: _Request) -> tuple[int, dict[str, JsonValue] | str]:
        route = f"{request.method} {request.path}"
        if route != f"POST {_MESSAGES_PATH}":
            message = (
                f"FakeLlm: no route for {route}; agents call POST {_MESSAGES_PATH}"
            )
            return 404, _error("not_found_error", message)
        try:
            body = cast(
                JsonValue,
                json.loads(request.body.decode(), parse_constant=_bad_constant),
            )
        except (ValueError, RecursionError) as error:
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
        if isinstance(reply, _ErrorReply):
            return reply.status, reply.body
        reply_body: dict[str, JsonValue] = {
            "id": f"msg_fake_{number}",
            "type": "message",
            "role": "assistant",
            "model": body.get("model"),
            "content": [*reply.content],
            "stop_reason": reply.stop_reason,
            "usage": reply.usage,
            "stop_sequence": None,
        }
        if body.get("stream") is True:
            return 200, _message_stream(reply_body, reply)
        return 200, reply_body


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


def _bad_constant(value: str) -> Never:
    raise ValueError(f"invalid JSON constant {value}")


def _message_stream(message: dict[str, JsonValue], reply: _MessageReply) -> str:
    frames: list[str] = []

    def frame(kind: str, **fields: JsonValue) -> None:
        payload = json.dumps({"type": kind, **fields}, ensure_ascii=False)
        frames.append(f"event: {kind}\ndata: {payload}\n\n")

    frame(
        "message_start",
        message={
            **message,
            "content": [],
            "stop_reason": None,
            "usage": {**reply.usage, "output_tokens": 0},
        },
    )
    # shortcut: one delta per block, split it if a fixture needs incremental timing.
    for index, block in enumerate(reply.content):
        if block["type"] == "text":
            content_block = {**block, "text": ""}
            delta = {"type": "text_delta", "text": block["text"]}
        else:
            content_block = {**block, "input": {}}
            delta = {
                "type": "input_json_delta",
                "partial_json": json.dumps(block["input"]),
            }
        frame("content_block_start", index=index, content_block=content_block)
        frame("content_block_delta", index=index, delta=delta)
        frame("content_block_stop", index=index)
    frame(
        "message_delta",
        delta={"stop_reason": reply.stop_reason, "stop_sequence": None},
        usage={"output_tokens": reply.usage["output_tokens"]},
    )
    frame("message_stop")
    return "".join(frames)


def _response(status: int, body: dict[str, JsonValue] | str, keep_alive: bool) -> bytes:
    if isinstance(body, str):
        # Keep JSON escapes for lone surrogates accepted by the fixture API.
        payload = body.encode(errors="backslashreplace")
        content_type = "text/event-stream"
    else:
        payload = json.dumps(body).encode()
        content_type = "application/json"
    try:
        phrase = HTTPStatus(status).phrase
    except ValueError:
        phrase = ""
    head = (
        f"HTTP/1.1 {status} {phrase}\r\n"
        f"Content-Type: {content_type}\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: {'keep-alive' if keep_alive else 'close'}\r\n\r\n"
    )
    return head.encode("ascii") + payload


async def _read_request(reader: asyncio.StreamReader) -> _Request:
    try:
        line = await reader.readuntil(b"\n")
    except asyncio.LimitOverrunError as error:
        raise _BadRequest("FakeLlm: request line too long", 414) from error
    parts = line.decode("latin-1").split()
    if len(parts) != 3 or not parts[2].startswith("HTTP/"):
        raise _BadRequest(f"FakeLlm: malformed request line {line!r}")
    method, target, version = parts
    headers: dict[str, str] = {}
    header_bytes = 0
    try:
        while (header := await reader.readuntil(b"\n")) not in (b"\r\n", b"\n"):
            header_bytes += len(header)
            if header_bytes > _MAX_HEADER_BYTES:
                raise _BadRequest("FakeLlm: request headers too large", 431)
            name, separator, value = header.decode("latin-1").partition(":")
            name = name.strip().lower()
            if (
                not separator
                or not name
                or (name == "content-length" and name in headers)
            ):
                raise _BadRequest("FakeLlm: malformed request headers")
            headers[name] = value.strip()
    except asyncio.LimitOverrunError as error:
        raise _BadRequest("FakeLlm: request headers too large", 431) from error
    if "transfer-encoding" in headers:
        raise _BadRequest("FakeLlm: Transfer-Encoding is not supported")
    raw_length = headers.get("content-length", "0")
    if not raw_length.isascii() or not raw_length.isdecimal():
        raise _BadRequest("FakeLlm: invalid Content-Length")
    digits = raw_length.lstrip("0") or "0"
    length = (
        int(digits) if len(digits) <= len(str(_MAX_BODY_BYTES)) else _MAX_BODY_BYTES + 1
    )
    if length > _MAX_BODY_BYTES:
        raise _BadRequest(f"FakeLlm: request body exceeds {_MAX_BODY_BYTES} bytes", 413)
    body = await reader.readexactly(length)
    connection = headers.get("connection", "").lower()
    keep_alive = connection != "close" and (
        version != "HTTP/1.0" or connection == "keep-alive"
    )
    return _Request(method, target.partition("?")[0], body, keep_alive)
