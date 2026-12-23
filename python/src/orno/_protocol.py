"""JSON frames exchanged with the native SDK worker."""

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Literal, NotRequired, Protocol, TypeAlias, TypedDict, TypeVar, cast

from ._hooks import AssistantTurn, HookContext, LlmCallKind
from ._types import (
    ChatToolCall,
    EventEnvelope,
    ImagePart,
    JsonValue,
    OrnoError,
    RawBlock,
    ToolResultMessage,
)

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


class _HookFrame(TypedDict):
    type: Literal["hook"]
    id: int
    context: HookContext


class _BeforeLlmCall(_HookFrame):
    hook: Literal["before_llm_call"]
    llm_call: LlmCallKind


class _BeforeDispatch(_HookFrame):
    hook: Literal["before_dispatch"]
    turn: AssistantTurn


class _AfterResult(_HookFrame):
    hook: Literal["after_result"]
    call: ChatToolCall
    result: ToolResultMessage


Hook: TypeAlias = _BeforeLlmCall | _BeforeDispatch | _AfterResult
EngineFrame: TypeAlias = (
    Ready | Refused | Started | Event | Reply | Finished | ToolCall | Delta | Hook
)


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


def _unsigned_field(value: Mapping[str, JsonValue], key: str, bits: int) -> int:
    item = field(value, key, int)
    if not 0 <= item < (1 << bits):
        raise OrnoError(f"Orno sent an invalid {key!r} field")
    return item


def _array_field(value: Mapping[str, JsonValue], key: str) -> list[JsonValue]:
    item = value.get(key)
    if not isinstance(item, list):
        raise OrnoError(f"Orno sent an invalid {key!r} field")
    return item


def _json_field(value: Mapping[str, JsonValue], key: str) -> JsonValue:
    if key not in value:
        raise OrnoError(f"Orno sent an invalid {key!r} field")
    return value[key]


def _chat_tool_call(value: JsonValue) -> ChatToolCall:
    item = json_object(value, "hook tool call")
    return {
        "call_id": field(item, "call_id", str),
        "fn_name": field(item, "fn_name", str),
        "fn_arguments": _json_field(item, "fn_arguments"),
    }


def _raw_block(value: JsonValue) -> RawBlock:
    item = json_object(value, "hook raw block")
    return {
        "provider": field(item, "provider", str),
        "model": field(item, "model", str),
        "data": _json_field(item, "data"),
    }


def _assistant_turn(value: JsonValue) -> AssistantTurn:
    item = json_object(value, "hook turn")
    return AssistantTurn(
        content=field(item, "content", str),
        calls=tuple(_chat_tool_call(call) for call in _array_field(item, "calls")),
        reasoning=tuple(_array_field(item, "reasoning")),
        raw=tuple(_raw_block(block) for block in _array_field(item, "raw")),
    )


def _image_part(value: JsonValue) -> ImagePart:
    item = json_object(value, "hook result image")
    return {
        "media_type": field(item, "media_type", str),
        "data": field(item, "data", str),
    }


def _tool_result(value: JsonValue) -> ToolResultMessage:
    item = json_object(value, "hook result")
    if item.get("role") != "tool_result":
        raise OrnoError("Orno sent an invalid 'role' field in a hook result")
    result: ToolResultMessage = {
        "role": "tool_result",
        "call_id": field(item, "call_id", str),
        "content": field(item, "content", str),
    }
    if "images" in item:
        result["images"] = [
            _image_part(image) for image in _array_field(item, "images")
        ]
    return result


def _decode_hook(value: Mapping[str, JsonValue]) -> Hook:
    base: _HookFrame = {
        "type": "hook",
        "id": _unsigned_field(value, "id", 64),
        "context": HookContext(
            node_id=field(value, "node_id", str),
            agent_name=field(value, "agent_name", str),
            depth=_unsigned_field(value, "depth", 32),
            iteration=_unsigned_field(value, "iteration", 32),
        ),
    }
    match value.get("hook"):
        case "before_llm_call":
            kind = field(value, "llm_call", str)
            if kind not in ("turn", "summary", "other"):
                raise OrnoError("Orno sent an invalid 'llm_call' field")
            return {
                **base,
                "hook": "before_llm_call",
                "llm_call": cast(LlmCallKind, kind),
            }
        case "before_dispatch":
            return {
                **base,
                "hook": "before_dispatch",
                "turn": _assistant_turn(value.get("turn")),
            }
        case "after_result":
            return {
                **base,
                "hook": "after_result",
                "call": _chat_tool_call(value.get("call")),
                "result": _tool_result(value.get("result")),
            }
    raise OrnoError("Orno sent an invalid 'hook' field")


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
                return _decode_hook(value)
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


def _json_value(value: object, active: set[int]) -> JsonValue:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)) or not isinstance(
        value, (Mapping, Sequence)
    ):
        raise TypeError(f"{type(value).__name__} is not JSON serializable")
    identity = id(value)
    if identity in active:
        raise ValueError("Circular reference detected")
    active.add(identity)
    try:
        if isinstance(value, Mapping):
            result: dict[str, JsonValue] = {}
            for key, item in cast(Mapping[object, object], value).items():
                if not isinstance(key, str):
                    raise TypeError(
                        f"JSON object keys must be strings, got {type(key).__name__}"
                    )
                result[key] = _json_value(item, active)
            return result
        return [_json_value(item, active) for item in cast(Sequence[object], value)]
    finally:
        active.remove(identity)


def encode_frame(frame: Mapping[str, object]) -> bytes:
    data = json.dumps(
        _json_value(frame, set()),
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return (data + "\n").encode("utf-8")


def call_error(value: JsonValue) -> OrnoError:
    details = json_object(value, "call error")
    return OrnoError(
        field(details, "message", str),
        kind=field(details, "kind", str),
        details=details,
    )
