"""Minimal HTTP/1.1 and Anthropic SSE framing for FakeLlm."""

import asyncio
import json
from dataclasses import dataclass
from http import HTTPStatus

from ._types import JsonValue

_MAX_LINE_BYTES = 16 * 1024
_MAX_HEADER_BYTES = 16 * 1024
_MAX_BODY_BYTES = 1024 * 1024


@dataclass(frozen=True)
class _MessageReply:
    content: list[dict[str, JsonValue]]
    stop_reason: str
    usage: dict[str, JsonValue]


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


def message_stream(message: dict[str, JsonValue], reply: _MessageReply) -> str:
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


def http_response(
    status: int, body: dict[str, JsonValue] | str, keep_alive: bool
) -> bytes:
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


async def read_http_request(reader: asyncio.StreamReader) -> _Request:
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
