"""Generate the SDK event types from schemas/events.schema.json.

Writes the Python and TypeScript event types and syncs Python's event exports.
With --check, reports drift without writing any files.
"""

import argparse
import ast
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeAlias

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = ROOT / "schemas" / "events.schema.json"
PYTHON_OUT = ROOT / "python" / "src" / "orno" / "_events.py"
TS_OUT = ROOT / "npm" / "orno" / "src" / "events.ts"
INIT_OUT = PYTHON_OUT.with_name("__init__.py")
HEADER = "Generated from schemas/events.schema.json by scripts/generate_event_types.py."

Json: TypeAlias = "dict[str, Json] | list[Json] | str | int | float | bool | None"
Schema: TypeAlias = dict[str, Json]


class UnsupportedSchema(ValueError):
    """The schema uses a construct this generator does not translate."""


@dataclass(frozen=True)
class Field:
    name: str
    schema: Schema
    required: bool


@dataclass(frozen=True)
class Struct:
    name: str
    doc: str
    fields: list[Field]


@dataclass(frozen=True)
class Literals:
    name: str
    doc: str
    values: list[str]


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


def pascal(snake: str) -> str:
    return "".join(part.capitalize() for part in snake.split("_"))


def obj(value: Json, where: str) -> Schema:
    if not isinstance(value, dict):
        raise UnsupportedSchema(f"{where}: expected an object, got {value!r}")
    return value


def text(schema: Schema) -> str:
    doc = schema.get("description", "")
    return doc if isinstance(doc, str) else ""


def struct(name: str, schema: Schema, tag: str | None = None) -> Struct:
    properties = obj(schema.get("properties", {}), name)
    required = schema.get("required", [])
    if not isinstance(required, list):
        raise UnsupportedSchema(f"{name}: required is not a list")
    fields = [
        Field(key, obj(value, f"{name}.{key}"), key in required)
        for key, value in properties.items()
    ]
    # Wire order puts the discriminator first, then the declared fields.
    fields.sort(key=lambda f: (f.name != tag, f.name))
    return Struct(name, text(schema), fields)


def tag_of(variant: Schema, tag: str, where: str) -> str:
    properties = obj(variant.get("properties"), where)
    const = obj(properties.get(tag), where).get("const")
    if not isinstance(const, str):
        raise UnsupportedSchema(f"{where}: variant has no {tag} const")
    return const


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
    {
        "string": "str",
        "integer": "int",
        "number": "float",
        "boolean": "bool",
        "null": "None",
    },
    lambda value: f"Literal[{json.dumps(value)}]",
    lambda item: f"list[{item}]",
    # Quoted: _types imports this module, so JsonValue exists only for checkers.
    '"JsonValue"',
)
TS = Lang(
    {
        "string": "string",
        "integer": "number",
        "number": "number",
        "boolean": "boolean",
        "null": "null",
    },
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


def py_alias(name: str, members: list[str]) -> list[str]:
    joined = " | ".join(members)
    one_line = f"{name}: TypeAlias = {joined}"
    if len(one_line) <= 88:
        return ["", "", one_line]
    return [
        "",
        "",
        f"{name}: TypeAlias = (",
        *(
            [f"    {joined}"]
            if len(joined) <= 84
            else [f"    {m}" if i == 0 else f"    | {m}" for i, m in enumerate(members)]
        ),
        ")",
    ]


def py_literal(item: Literals) -> list[str]:
    values = [f'"{v}"' for v in item.values]
    one_line = f"{item.name}: TypeAlias = Literal[{', '.join(values)}]"
    if len(one_line) <= 88:
        return ["", "", one_line]
    return [
        "",
        "",
        f"{item.name}: TypeAlias = Literal[",
        *[f"    {v}," for v in values],
        "]",
    ]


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


def ts_doc(doc: str, indent: str) -> list[str]:
    if not doc:
        return []
    lines = doc.replace("*/", "*\\/").splitlines()
    if len(lines) == 1:
        return [f"{indent}/** {lines[0]} */"]
    return [
        f"{indent}/**",
        *[f"{indent} * {line}".rstrip() for line in lines],
        f"{indent} */",
    ]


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


def replace_section(
    source: str, section: str, body: str, comment: str, *, gap: str = ""
) -> str:
    begin = f"{comment} BEGIN GENERATED {section}\n"
    end = f"{comment} END GENERATED {section}\n"
    before, sep, remainder = source.partition(begin)
    _, close, after = remainder.partition(end)
    if not sep or not close or begin in after or end in before:
        raise ValueError(f"missing or duplicate markers for {section}")
    return f"{before}{begin}{body.rstrip()}\n{gap}{end}{after}"


def sync_init(source: str, module: str, names: list[str]) -> str:
    imports = "\n".join(
        [f"from .{module} import (", *[f"    {n}," for n in names], ")"]
    )
    source = replace_section(source, f"{module} imports", imports, "#", gap="\n")
    exported = {
        alias.asname or alias.name
        for node in ast.parse(source).body
        if isinstance(node, ast.ImportFrom) and node.level == 1
        for alias in node.names
    }
    exported.discard("sdk_version")
    exports = "\n".join(
        ["__all__ = [", *[f'    "{n}",' for n in sorted(exported)], "]"]
    )
    return replace_section(source, "public exports", exports, "#")


def sync_outputs(outputs: dict[Path, str], check: bool, generator: str) -> int:
    stale = [
        path
        for path, content in outputs.items()
        if not path.exists() or path.read_bytes() != content.encode()
    ]
    if check:
        for path in stale:
            print(f"{path} is stale; run {generator}", file=sys.stderr)
        return int(bool(stale))
    for path in stale:
        path.write_bytes(outputs[path].encode())
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true", help="fail on drift instead of writing"
    )
    args = parser.parse_args()
    model = build_model(obj(json.loads(SCHEMA.read_text()), str(SCHEMA)))
    outputs = {
        PYTHON_OUT: render_python(model),
        TS_OUT: render_typescript(model),
        INIT_OUT: sync_init(INIT_OUT.read_text(), "_events", public_names(model)),
    }
    return sync_outputs(outputs, args.check, "scripts/generate_event_types.py")


if __name__ == "__main__":
    sys.exit(main())
