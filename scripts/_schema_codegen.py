"""Shared schema parsing and Python/TypeScript rendering helpers for SDK generators."""

import ast
import json
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypeAlias

ROOT = Path(__file__).resolve().parent.parent
INIT_OUT = ROOT / "python" / "src" / "orno" / "__init__.py"

Json: TypeAlias = "dict[str, Json] | list[Json] | str | int | float | bool | None"
Schema: TypeAlias = dict[str, Json]
Language: TypeAlias = Literal["py", "ts"]

SCALARS: dict[Language, dict[str, str]] = {
    "py": {
        "string": "str",
        "integer": "int",
        "number": "float",
        "boolean": "bool",
        "null": "None",
    },
    "ts": {
        "string": "string",
        "integer": "number",
        "number": "number",
        "boolean": "boolean",
        "null": "null",
    },
}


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


def pascal(snake: str) -> str:
    return "".join(part.capitalize() for part in snake.split("_"))


def obj(value: Json, where: str) -> Schema:
    if not isinstance(value, dict):
        raise UnsupportedSchema(f"{where}: expected an object, got {value!r}")
    return value


def load_schema(path: Path) -> Schema:
    return obj(json.loads(path.read_text()), str(path))


def text(schema: Schema) -> str:
    doc = schema.get("description", "")
    return doc if isinstance(doc, str) else ""


def ref_name(ref: Json) -> str:
    if not isinstance(ref, str) or not ref.startswith("#/$defs/"):
        raise UnsupportedSchema(f"unsupported reference {ref!r}")
    return ref.removeprefix("#/$defs/")


def refs(schema: Json) -> Iterator[str]:
    if isinstance(schema, dict):
        if "$ref" in schema:
            yield ref_name(schema["$ref"])
        for value in schema.values():
            yield from refs(value)
    if isinstance(schema, list):
        for value in schema:
            yield from refs(value)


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
