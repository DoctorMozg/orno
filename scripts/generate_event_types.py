"""Generate the SDK event types from schemas/events.schema.json.

Writes the Python and TypeScript event types and syncs Python's event exports.
With --check, reports drift without writing any files.
"""

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

_SCRIPTS_DIR = str(Path(__file__).resolve().parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

from _schema_codegen import (  # noqa: E402
    INIT_OUT,
    ROOT,
    SCALARS,
    Literals,
    Schema,
    Struct,
    UnsupportedSchema,
    load_schema,
    obj,
    pascal,
    py_alias,
    py_literal,
    struct,
    sync_init,
    sync_outputs,
    tag_of,
    text,
    ts_doc,
)

SCHEMA = ROOT / "schemas" / "events.schema.json"
PYTHON_OUT = ROOT / "python" / "src" / "orno" / "_events.py"
TS_OUT = ROOT / "npm" / "orno" / "src" / "events.ts"
HEADER = "Generated from schemas/events.schema.json by scripts/generate_event_types.py."


@dataclass(frozen=True)
class Union:
    name: str
    doc: str
    members: list[str]


@dataclass(frozen=True)
class Model:
    literals: list[Literals]
    structs: list[Struct]
    unions: list[Union]
    events: list[Struct]


def build_model(schema: Schema) -> Model:
    model = Model([], [], [], [])
    for name, raw in sorted(obj(schema["$defs"], "$defs").items()):
        definition = obj(raw, name)
        variants = definition.get("oneOf")
        if variants is None:
            model.structs.append(struct(name, definition))
            continue
        if not isinstance(variants, list):
            raise UnsupportedSchema(f"{name}: oneOf is not a list")
        options = [obj(v, name) for v in variants]
        if all(o.get("type") == "string" and "const" in o for o in options):
            values = [str(o["const"]) for o in options]
            model.literals.append(Literals(name, text(definition), values))
        elif name == "Event":
            for option in options:
                tag = tag_of(option, "type", name)
                model.events.append(struct(f"{pascal(tag)}Event", option, "type"))
        else:
            members = []
            for option in options:
                member = name + pascal(tag_of(option, "kind", name))
                model.structs.append(struct(member, option, "kind"))
                members.append(member)
            model.unions.append(Union(name, text(definition), members))
    if not model.events:
        raise UnsupportedSchema("$defs.Event has no variants")
    return model


def field_type(schema: Schema, where: str, lang: "Lang") -> str:
    if "$ref" in schema:
        return str(schema["$ref"]).removeprefix("#/$defs/")
    if "anyOf" in schema:
        options = schema["anyOf"]
        if not isinstance(options, list):
            raise UnsupportedSchema(f"{where}: anyOf is not a list")
        return " | ".join(field_type(obj(o, where), where, lang) for o in options)
    if "const" in schema:
        return lang.literal(str(schema["const"]))
    kind = schema.get("type")
    if kind is None:
        return lang.any_json
    kinds = kind if isinstance(kind, list) else [kind]
    parts = []
    for item in kinds:
        if item == "array":
            items = obj(schema.get("items"), where)
            parts.append(lang.array(field_type(items, where, lang)))
        elif isinstance(item, str) and item in lang.scalars:
            parts.append(lang.scalars[item])
        else:
            raise UnsupportedSchema(f"{where}: unsupported type {item!r}")
    return " | ".join(parts)


@dataclass(frozen=True)
class Lang:
    scalars: dict[str, str]
    literal: Callable[[str], str]
    array: Callable[[str], str]
    any_json: str


PY = Lang(
    SCALARS["py"],
    lambda value: f"Literal[{json.dumps(value)}]",
    lambda item: f"list[{item}]",
    # Quoted: _types imports this module, so JsonValue exists only for checkers.
    '"JsonValue"',
)
TS = Lang(
    SCALARS["ts"],
    json.dumps,
    lambda item: (
        f"readonly ({item})[]"
        if " | " in item or item.startswith("readonly ")
        else f"readonly {item}[]"
    ),
    "JsonValue",
)


def py_docstring(doc: str, indent: str) -> list[str]:
    if not doc:
        return []
    lines = doc.replace("\\", "\\\\").replace('"""', '\\"\\"\\"').splitlines()
    if len(lines) == 1:
        return [f'{indent}"""{lines[0]}"""', ""]
    body = [f"{indent}{line}" if line else "" for line in lines[1:]]
    return [f'{indent}"""{lines[0]}', *body, f'{indent}"""', ""]


def py_struct(item: Struct) -> list[str]:
    out = ["", "", f"class {item.name}(TypedDict):"]
    out += py_docstring(item.doc, "    ")
    for field in item.fields:
        hint = field_type(field.schema, f"{item.name}.{field.name}", PY)
        out.append(
            f"    {field.name}: {hint if field.required else f'NotRequired[{hint}]'}"
        )
    if not item.fields:
        out.append("    pass")
    if out[-1] == "":
        out.pop()
    return out


def py_overload(event: Struct) -> list[str]:
    tag = str(event.fields[0].schema["const"])
    params = f'event: Mapping[str, object], event_type: Literal["{tag}"]'
    returns = f"TypeGuard[{event.name}]"
    one_line = f"def is_event({params}) -> {returns}: ..."
    if len(one_line) <= 88:
        return ["", "", "@overload", one_line]
    return [
        "",
        "",
        "@overload",
        "def is_event(",
        f"    {params}",
        f") -> {returns}: ...",
    ]


def public_names(model: Model) -> list[str]:
    return sorted(
        [x.name for x in model.literals]
        + [x.name for x in model.structs]
        + [x.name for x in model.unions]
        + [e.name for e in model.events]
        + ["EventType", "KnownEvent", "is_event"]
    )


def render_python(model: Model) -> str:
    events = [e.name for e in model.events]
    out = [
        f'"""{HEADER}',
        "",
        "Do not edit by hand; regenerate after changing the Rust `Event` enum.",
        '"""',
        "",
        "from collections.abc import Mapping",
        "from typing import (",
        "    TYPE_CHECKING,",
        "    Literal,",
        "    NotRequired,",
        "    TypeAlias,",
        "    TypedDict,",
        "    TypeGuard,",
        "    overload,",
        ")",
        "",
        "if TYPE_CHECKING:",
        "    from ._types import JsonValue",
        "",
        "__all__ = [",
        *[f'    "{n}",' for n in public_names(model)],
        "]",
    ]
    for literal in model.literals:
        out += py_literal(literal)
    for item in model.structs:
        out += py_struct(item)
    for union in model.unions:
        out += py_alias(union.name, union.members)
    for event in model.events:
        out += py_struct(event)
    out += py_alias("KnownEvent", events)
    tags = [str(e.fields[0].schema["const"]) for e in model.events]
    out += py_literal(Literals("EventType", "", tags))
    for event in model.events:
        out += py_overload(event)
    out += [
        "",
        "",
        "def is_event(event: Mapping[str, object], event_type: EventType) -> bool:",
        '    """Narrow an envelope\'s open ``event`` mapping to the generated type."""',
        '    return event.get("type") == event_type',
    ]
    return "\n".join(out) + "\n"


def ts_struct(item: Struct) -> list[str]:
    out = ["", *ts_doc(item.doc, ""), f"export interface {item.name} {{"]
    for field in item.fields:
        hint = field_type(field.schema, f"{item.name}.{field.name}", TS)
        out += ts_doc(text(field.schema), "  ")
        out.append(f"  readonly {field.name}{'' if field.required else '?'}: {hint};")
    return [*out, "}"]


def ts_alias(name: str, doc: str, members: list[str]) -> list[str]:
    return [
        "",
        *ts_doc(doc, ""),
        f"export type {name} =",
        *[f"  | {m}" for m in members[:-1]],
        f"  | {members[-1]};",
    ]


def render_typescript(model: Model) -> str:
    out = [
        f"// {HEADER}",
        "// Do not edit by hand; regenerate after changing the Rust `Event` enum.",
        'import type { JsonValue } from "./protocol.js";',
    ]
    for literal in model.literals:
        out += ts_alias(literal.name, literal.doc, [f'"{v}"' for v in literal.values])
    for item in model.structs:
        out += ts_struct(item)
    for union in model.unions:
        out += ts_alias(union.name, union.doc, union.members)
    for event in model.events:
        out += ts_struct(event)
    tags = [str(e.fields[0].schema["const"]) for e in model.events]
    out += ts_alias(
        "KnownEvent",
        "Every event type this SDK version knows.",
        [e.name for e in model.events],
    )
    out += [
        "",
        'export type EventType = KnownEvent["type"];',
        "",
        "/** Every `type` in {@link KnownEvent}, for runtime checks. */",
        "export const EVENT_TYPES: readonly EventType[] = [",
        *[f'  "{t}",' for t in tags],
        "];",
        "",
        "/** Narrow an envelope's open `event` to the generated type for `type`. */",
        "export function isEvent<T extends EventType>(",
        "  event: { readonly type: string }, type: T,",
        "): event is Extract<KnownEvent, { readonly type: T }> {",
        "  return event.type === type;",
        "}",
    ]
    return "\n".join(out) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true", help="fail on drift instead of writing"
    )
    args = parser.parse_args()
    model = build_model(load_schema(SCHEMA))
    outputs = {
        PYTHON_OUT: render_python(model),
        TS_OUT: render_typescript(model),
        INIT_OUT: sync_init(INIT_OUT.read_text(), "_events", public_names(model)),
    }
    return sync_outputs(outputs, args.check, "scripts/generate_event_types.py")


if __name__ == "__main__":
    sys.exit(main())
