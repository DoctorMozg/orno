"""Hook frame definitions and decoding for the native SDK worker."""

from collections.abc import Mapping
from typing import Literal, TypeAlias, TypedDict, cast

from ._hooks import AssistantTurn, HookContext, LlmCallKind
from ._json import field, json_object
from ._types import (
    ChatToolCall,
    ImagePart,
    JsonValue,
    OrnoError,
    RawBlock,
    ToolResultMessage,
)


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


def decode_hook(value: Mapping[str, JsonValue]) -> Hook:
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
