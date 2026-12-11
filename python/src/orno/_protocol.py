"""JSON frames exchanged with the native SDK worker."""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Literal, NotRequired, Protocol, TypeAlias, TypedDict, TypeVar, cast

from ._types import EventEnvelope, JsonValue, OrnoError

HostKind: TypeAlias = Literal["agent", "cmd", "worktree", "merge"]
FieldT = TypeVar("FieldT", str, int, bool)


class CallMetadata(TypedDict, total=False):
    phase: str
    label: str


class CallRequest(CallMetadata):
    kind: HostKind
    name: str
    payload: Mapping[str, object]


class CallFrame(CallRequest):
    type: Literal["call"]
    id: int
    stream: NotRequired[Literal[True]]


class StreamDelta(TypedDict):
    kind: Literal["text"]
    text: str
    node_id: str


DeltaCallback: TypeAlias = Callable[[StreamDelta], None]


class Dispatch(Protocol):
    def __call__(
        self, request: CallRequest, *, on_delta: DeltaCallback | None = None
    ) -> Awaitable[JsonValue]: ...


class Ready(TypedDict):
    type: Literal["ready"]
    run_id: str
    version: str
    capabilities: list[str]


class Started(TypedDict):
    type: Literal["started"]


class Event(TypedDict):
    type: Literal["event"]
    event: EventEnvelope


class Reply(TypedDict):
    type: Literal["reply"]
    id: int
    ok: bool
    value: JsonValue


class Finished(TypedDict):
    type: Literal["finished"]
    ok: bool
    error: NotRequired[str]


class ToolCall(TypedDict):
    type: Literal["tool_call"]
    id: int
    tool: str
    args: dict[str, JsonValue]
    agent_node_id: str


class Delta(StreamDelta):
    type: Literal["delta"]
    id: int


EngineFrame: TypeAlias = Ready | Started | Event | Reply | Finished | ToolCall | Delta


def json_object(value: JsonValue, label: str) -> dict[str, JsonValue]:
    if not isinstance(value, dict):
        raise OrnoError(f"Orno sent an invalid {label}")
    return value


def field(value: Mapping[str, JsonValue], key: str, expected: type[FieldT]) -> FieldT:
    item = value.get(key)
    if isinstance(item, expected) and (expected is not int or type(item) is int):
        return item
    raise OrnoError(f"Orno sent an invalid {key!r} field")


def optional_field(
    value: Mapping[str, JsonValue], key: str, expected: type[FieldT]
) -> FieldT | None:
    if value.get(key) is None:
        return None
    return field(value, key, expected)


def _capabilities(value: Mapping[str, JsonValue]) -> list[str]:
    # An older worker sends no list; it supports no optional feature.
    if "capabilities" not in value:
        return []
    listed = value["capabilities"]
    if not isinstance(listed, list):
        raise OrnoError("Orno sent an invalid 'capabilities' field")
    names: list[str] = []
    for name in listed:
        if not isinstance(name, str):
            raise OrnoError("Orno sent an invalid 'capabilities' field")
        names.append(name)
    return names


def _reject_constant(value: str) -> JsonValue:
    raise ValueError(f"Unsupported JSON constant {value!r}")


def decode_frame(line: bytes) -> EngineFrame:
    try:
        decoded = cast(JsonValue, json.loads(line, parse_constant=_reject_constant))
    except (UnicodeDecodeError, ValueError) as exc:
        raise OrnoError("Orno sent invalid SDK JSON") from exc
    value = json_object(decoded, "SDK message")
    match value.get("type"):
        case "ready":
            return {
                "type": "ready",
                "run_id": field(value, "run_id", str),
                "version": field(value, "version", str),
                "capabilities": _capabilities(value),
            }
        case "started":
            return {"type": "started"}
        case "event":
            envelope = json_object(value.get("event"), "event envelope")
            event = json_object(envelope.get("event"), "event payload")
            field(event, "type", str)
            return {
                "type": "event",
                "event": {
                    "schema_version": field(envelope, "schema_version", int),
                    "seq": field(envelope, "seq", int),
                    "timestamp": field(envelope, "timestamp", str),
                    "event": event,
                },
            }
        case "reply" if "value" in value:
            call_id = field(value, "id", int)
            if call_id > 0:
                return {
                    "type": "reply",
                    "id": call_id,
                    "ok": field(value, "ok", bool),
                    "value": value["value"],
                }
        case "delta":
            call_id = field(value, "id", int)
            if call_id <= 0:
                raise OrnoError("Orno sent an invalid 'id' field")
            node_id = field(value, "node_id", str)
            if field(value, "kind", str) != "text":
                raise OrnoError("Orno sent an invalid 'kind' field")
            return {
                "type": "delta",
                "id": call_id,
                "node_id": node_id,
                "kind": "text",
                "text": field(value, "text", str),
            }
        case "tool_call":
            return {
                "type": "tool_call",
                "id": field(value, "id", int),
                "tool": field(value, "tool", str),
                "args": json_object(value.get("args"), "tool call arguments"),
                "agent_node_id": field(value, "agent_node_id", str),
            }
        case "finished":
            if field(value, "ok", bool):
                return {"type": "finished", "ok": True}
            return {
                "type": "finished",
                "ok": False,
                "error": field(value, "error", str),
            }
    raise OrnoError("Orno sent an invalid SDK message")


def _json_container(value: object) -> object:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, Sequence) and not isinstance(
        value, (bytes, bytearray, memoryview)
    ):
        return list(value)
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def encode_frame(frame: Mapping[str, object]) -> bytes:
    data = json.dumps(
        frame, allow_nan=False, default=_json_container, separators=(",", ":")
    )
    return (data + "\n").encode("ascii")


def call_error(value: JsonValue) -> OrnoError:
    details = json_object(value, "call error")
    return OrnoError(
        field(details, "message", str),
        kind=field(details, "kind", str),
        details=details,
    )
