"""JSON frames exchanged with the native SDK worker."""

from collections.abc import Awaitable, Callable, Mapping
from typing import Literal, NotRequired, Protocol, TypeAlias, TypedDict, cast

from ._hook_frames import Hook as Hook, decode_hook
from ._json import (
    call_error as call_error,
    decode_json_object,
    encode_frame as encode_frame,
    field as field,
    json_object as json_object,
    optional_field as optional_field,
)
from ._types import EventEnvelope, JsonValue, OrnoError

HostKind: TypeAlias = Literal["agent", "cmd", "worktree", "merge"]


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
    protocol: Literal[1]
    run_id: str
    version: str
    capabilities: list[str]
    env: NotRequired[dict[str, str]]


class Refused(TypedDict):
    type: Literal["refused"]
    kind: str
    message: str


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


EngineFrame: TypeAlias = (
    Ready | Refused | Started | Event | Reply | Finished | ToolCall | Delta | Hook
)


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


def _ready_env(value: Mapping[str, JsonValue]) -> dict[str, str] | None:
    if "env" not in value:
        return None
    raw = value["env"]
    if not isinstance(raw, dict):
        raise OrnoError(
            "Orno sent an invalid 'env' field",
            kind="protocol",
            details={"kind": "protocol"},
        )
    env: dict[str, str] = {}
    for key, item in cast(Mapping[object, object], raw).items():
        if not isinstance(key, str) or not isinstance(item, str):
            raise OrnoError(
                "Orno sent an invalid 'env' field",
                kind="protocol",
                details={"kind": "protocol"},
            )
        env[key] = item
    return env


def decode_frame(line: bytes) -> EngineFrame:
    value = decode_json_object(line)
    match value.get("type"):
        case "ready":
            protocol = value.get("protocol")
            if type(protocol) is not int or protocol != 1:
                raise OrnoError(
                    "Expected Orno SDK protocol 1 in the ready frame",
                    kind="protocol",
                    details={"kind": "protocol", "field": "protocol"},
                )
            ready: Ready = {
                "type": "ready",
                "protocol": 1,
                "run_id": field(value, "run_id", str),
                "version": field(value, "version", str),
                "capabilities": _capabilities(value),
            }
            env = _ready_env(value)
            if env is not None:
                ready["env"] = env
            return ready
        case "refused":
            kind = value.get("kind")
            message = value.get("message")
            if (
                not isinstance(kind, str)
                or not kind
                or not isinstance(message, str)
                or not message
            ):
                raise OrnoError(
                    "Orno sent an invalid 'refused' frame",
                    kind="protocol",
                    details={"kind": "protocol"},
                )
            return {
                "type": "refused",
                "kind": kind,
                "message": message,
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
        case "hook":
            try:
                return decode_hook(value)
            except OrnoError as exc:
                raise OrnoError(
                    str(exc), kind="protocol", details={"kind": "protocol"}
                ) from exc
        case "finished":
            if field(value, "ok", bool):
                return {"type": "finished", "ok": True}
            return {
                "type": "finished",
                "ok": False,
                "error": field(value, "error", str),
            }
    raise OrnoError("Orno sent an invalid SDK message")
