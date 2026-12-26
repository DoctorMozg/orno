"""JSON frame encoding and typed field readers for the SDK wire protocol."""

import json
from collections.abc import Mapping, Sequence
from typing import TypeVar, cast

from ._types import JsonValue, OrnoError

FieldT = TypeVar("FieldT", str, int, bool)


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


def _reject_constant(value: str) -> JsonValue:
    raise ValueError(f"Unsupported JSON constant {value!r}")


def decode_json_object(line: bytes) -> dict[str, JsonValue]:
    try:
        decoded = cast(JsonValue, json.loads(line, parse_constant=_reject_constant))
    except (UnicodeDecodeError, ValueError) as exc:
        raise OrnoError("Orno sent invalid SDK JSON") from exc
    return json_object(decoded, "SDK message")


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
