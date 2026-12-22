"""Generate the pipeline contracts and call errors from the checked-in schemas."""

import argparse
import json
import keyword
from collections.abc import Iterator
from dataclasses import dataclass
from graphlib import TopologicalSorter
from pathlib import Path
from typing import Literal

from generate_event_types import (
    INIT_OUT,
    ROOT,
    SCHEMA as EVENTS_SCHEMA,
    Field,
    Json,
    Literals,
    Schema,
    UnsupportedSchema,
    obj,
    pascal,
    py_alias,
    py_literal,
    replace_section,
    struct,
    sync_init,
    sync_outputs,
    tag_of,
    text,
    ts_doc,
)

PIPELINE_SCHEMA = ROOT / "schemas" / "pipeline.schema.json"
TS_OUT = ROOT / "crates" / "orno-cli" / "src" / "orno.d.ts"
PY_OUT = ROOT / "python" / "src" / "orno" / "_types.py"

Language = Literal["py", "ts"]

PUBLIC_NAMES = {"FieldRule": "PiiFieldRule", "Recognizer": "PiiRecognizer"}
VARIANT_TAGS = {
    "McpAuthConfig": "kind",
    "McpServerConfig": "transport",
    "Recognizer": "kind",
}
MCP_AUTH_NAMES = {
    "bearer": "McpBearerAuth",
    "basic": "McpBasicAuth",
    "none": "McpNoAuth",
    "oauth_client_secret": "McpOAuthClientSecretAuth",
    "oauth_private_key_jwt": "McpOAuthPrivateKeyJwtAuth",
}
SCALARS = {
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


@dataclass(frozen=True)
class Declaration:
    name: str
    lines: list[str]


def name_for(name: str, lang: Language) -> str:
    if lang == "py" and name == "SecretString":
        return "SecretValue"
    if lang == "ts" and name == "CallbackToolSpec":
        return "CallbackTool"
    return PUBLIC_NAMES.get(name, name)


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


def scalar_literal(value: Json, lang: Language) -> str:
    if value is None:
        return SCALARS[lang]["null"]
    if not isinstance(value, str | bool | int | float):
        raise UnsupportedSchema(f"unsupported literal {value!r}")
    literal = (
        repr(value) if lang == "py" and isinstance(value, bool) else json.dumps(value)
    )
    return f"Literal[{literal}]" if lang == "py" else literal


def field_hint(field: Field, lang: Language) -> str:
    hint = schema_type(field.schema, lang)
    # The schema leaves these JSON values open. The runtime expects object schemas.
    if field.name in {"input_schema", "output_schema"} and hint in {
        "JsonValue",
        "unknown",
    }:
        hint = "dict[str, JsonValue]" if lang == "py" else "Record<string, unknown>"
        if field.name == "output_schema":
            hint = f"{hint} | {SCALARS[lang]['null']}"
    return hint


def schema_type(schema: Schema, lang: Language) -> str:
    if "$ref" in schema:
        name = ref_name(schema["$ref"])
        if name == "SecretRef" and lang == "ts":
            return 'import("orno").SecretRef'
        return name_for(name, lang)
    if "const" in schema:
        return scalar_literal(schema["const"], lang)
    for key in ("enum", "anyOf", "oneOf"):
        if key in schema:
            values = schema[key]
            if not isinstance(values, list) or not values:
                raise UnsupportedSchema(f"{key}: expected a non-empty array")
            if key == "enum":
                return " | ".join(scalar_literal(value, lang) for value in values)
            return " | ".join(
                dict.fromkeys(schema_type(obj(v, key), lang) for v in values)
            )
    kind = schema.get("type")
    if isinstance(kind, list):
        return " | ".join(dict.fromkeys(schema_type({"type": v}, lang) for v in kind))
    if kind == "array":
        item = schema_type(obj(schema.get("items"), "items"), lang)
        if lang == "py":
            return f"list[{item}]"
        return f"({item})[]" if " | " in item else f"{item}[]"
    if kind == "object":
        if schema.get("properties"):
            raise UnsupportedSchema("nested object properties need a named definition")
        additional = schema.get("additionalProperties")
        if additional is False:
            return "Record<string, never>" if lang == "ts" else "dict[str, JsonValue]"
        value = (
            schema_type(additional, lang)
            if isinstance(additional, dict)
            else ("unknown" if lang == "ts" else "JsonValue")
        )
        return f"Record<string, {value}>" if lang == "ts" else f"dict[str, {value}]"
    if kind is None:
        return "unknown" if lang == "ts" else "JsonValue"
    if isinstance(kind, str) and kind in SCALARS[lang]:
        return SCALARS[lang][kind]
    raise UnsupportedSchema(f"unsupported type {kind!r}")


def has_shape(schema: Schema) -> bool:
    return "properties" in schema or (
        schema.get("type") == "object" and schema.get("additionalProperties") is False
    )


def ts_fields(fields: list[Field], indent: str, modifier: str = "") -> list[str]:
    lines = []
    for field in fields:
        lines.extend(ts_doc(text(field.schema), indent))
        optional = "" if field.required else "?"
        lines.append(
            f"{indent}{modifier}{field.name}{optional}: {field_hint(field, 'ts')};"
        )
    return lines


def py_dict(name: str, fields: list[Field]) -> list[str]:
    hints = {}
    for field in fields:
        hint = field_hint(field, "py")
        hints[field.name] = hint if field.required else f"NotRequired[{hint}]"
    if any(keyword.iskeyword(key) or not key.isidentifier() for key in hints):
        return [
            f"{name} = TypedDict(",
            f'    "{name}",',
            "    {",
            *[f"        {json.dumps(key)}: {hint}," for key, hint in hints.items()],
            "    },",
            ")",
        ]
    return [
        f"class {name}(TypedDict):",
        *([f"    {key}: {hint}" for key, hint in hints.items()] or ["    pass"]),
    ]


def declare(
    name: str, schema: Schema, lang: Language, tag: str | None = None
) -> Declaration:
    if has_shape(schema) and (lang == "py" or schema.get("properties")):
        fields = struct(name, schema, tag).fields
        if lang == "py":
            return Declaration(name, py_dict(name, fields))
        lines = [
            *ts_doc(text(schema), ""),
            f"interface {name} {{",
            *ts_fields(fields, "  "),
            "}",
        ]
        return Declaration(name, lines)
    if lang == "py":
        values = schema.get("enum")
        if values is None and isinstance(options := schema.get("oneOf"), list):
            values = [obj(option, name).get("const") for option in options]
        if (
            isinstance(values, list)
            and values
            and all(isinstance(v, str) for v in values)
        ):
            return Declaration(
                name, py_literal(Literals(name, "", [str(v) for v in values]))[2:]
            )
    return alias(name, schema_type(schema, lang), lang, text(schema))


def alias(name: str, hint: str, lang: Language, doc: str = "") -> Declaration:
    if lang == "ts":
        return Declaration(name, [*ts_doc(doc, ""), f"type {name} = {hint};"])
    return Declaration(name, py_alias(name, hint.split(" | "))[2:])


def create_variants(name: str, schema: Schema, lang: Language) -> list[Declaration]:
    tag = VARIANT_TAGS[name]
    variants = schema.get("oneOf")
    if not isinstance(variants, list) or not variants:
        raise UnsupportedSchema(f"{name}: expected a tagged oneOf")
    prefix = {"McpServerConfig": "Mcp", "Recognizer": ""}.get(name, name)
    suffix = {"McpServerConfig": "Config", "Recognizer": "PiiRecognizer"}.get(name, "")
    members = []
    for variant in variants:
        option = obj(variant, name)
        value = tag_of(option, tag, name)
        label = f"{prefix}{pascal(value)}{suffix}"
        if name == "McpAuthConfig":
            label = MCP_AUTH_NAMES.get(value, label)
        members.append(declare(label, option, lang, tag))
    labels = [member.name for member in members]
    if name == "Recognizer" and {"EmailPiiRecognizer", "LuhnPiiRecognizer"} <= set(
        labels
    ):
        members.append(
            alias(
                "BuiltinPiiRecognizer", "EmailPiiRecognizer | LuhnPiiRecognizer", lang
            )
        )
        labels = [
            "BuiltinPiiRecognizer",
            *[
                label
                for label in labels
                if label not in {"EmailPiiRecognizer", "LuhnPiiRecognizer"}
            ],
        ]
    return [
        *members,
        alias(name_for(name, lang), " | ".join(labels), lang, text(schema)),
    ]


def pipeline_types(schema: Schema, lang: Language) -> list[Declaration]:
    definitions = {
        name: obj(raw, name) for name, raw in obj(schema["$defs"], "$defs").items()
    }
    definitions["PlanSpec"] = {
        key: val for key, val in schema.items() if key != "$defs"
    }
    dependencies = {
        name: sorted(set(refs(definition)))
        for name, definition in sorted(definitions.items())
    }
    for name in sorted(definitions):
        missing = set(dependencies[name]) - definitions.keys()
        if missing:
            raise UnsupportedSchema(f"{name}: missing definitions {sorted(missing)}")

    declarations = []
    for name in TopologicalSorter(dependencies).static_order():
        definition = definitions[name]
        if name == "SecretRef" and lang == "ts":
            continue
        if name in VARIANT_TAGS:
            declarations.extend(create_variants(name, definition, lang))
        else:
            declarations.append(declare(name_for(name, lang), definition, lang))
    if lang == "py":
        # Public name for the three interchangeable empty settings objects.
        declarations.append(
            alias(
                "ToggleMiddlewareSettings",
                "CacheTelemetrySettings | CommandFilterSettings | CompressionSettings",
                lang,
            )
        )
    return declarations


def failure_types(schema: Schema) -> str:
    defs = obj(schema["$defs"], "$defs")
    node_failure = obj(defs["NodeFailure"], "NodeFailure")
    options = node_failure.get("oneOf")
    if not isinstance(options, list) or not options:
        raise UnsupportedSchema("NodeFailure: expected a tagged oneOf")
    referenced = sorted(set(refs(node_failure)))
    supporting = [declare(name, obj(defs[name], name), "ts") for name in referenced]
    lines = [
        "/** Details of a rejected node call, discriminated by `kind`. */",
        "type NodeFailureDetails = { readonly node_id?: string | undefined } & (",
    ]
    fields: dict[str, list[Field]] = {}
    for raw in options:
        option = obj(raw, "NodeFailure")
        variant = struct(tag_of(option, "kind", "NodeFailure"), option, "kind")
        lines.extend(
            ["  | {", *ts_fields(variant.fields, "      ", "readonly "), "    }"]
        )
        for field in variant.fields:
            fields.setdefault(field.name, []).append(field)
    lines.extend(
        [
            ");",
            "",
            "/** Error thrown by `run()` host calls. Use `kind` to identify the failure. */",
            "interface OrnoError extends Error {",
            '  name: "OrnoError";',
            '  kind: NodeFailureDetails["kind"];',
            "  /** The call's id, when available and permitted by privacy rules. */",
            "  node_id?: string | undefined;",
        ]
    )
    for name, variants in sorted(fields.items()):
        if name != "kind":
            hint = " | ".join(
                dict.fromkeys(field_hint(field, "ts") for field in variants)
            )
            lines.append(f"  {name}?: {hint};")
    lines.append("}")
    return "\n\n".join(["\n".join(d.lines) for d in supporting] + ["\n".join(lines)])


def generate(
    pipeline: Schema, events: Schema, ts: str, py: str, init: str
) -> dict[Path, str]:
    definitions = obj(pipeline["$defs"], "$defs")
    secret = struct("SecretRef", obj(definitions["SecretRef"], "SecretRef"))
    ts = replace_section(
        ts,
        "SecretRef",
        "\n".join(
            [
                "  /** A reference to a secret declared in `export const secrets`. */",
                "  export interface SecretRef {",
                *ts_fields(secret.fields, "    ", "readonly "),
                "  }",
            ]
        ),
        "  //",
    )
    ts = replace_section(
        ts,
        "pipeline types",
        "\n\n".join("\n".join(d.lines) for d in pipeline_types(pipeline, "ts")),
        "//",
    )
    ts = replace_section(ts, "call errors", failure_types(events), "//")
    python = pipeline_types(pipeline, "py")
    py_body = "\n".join(
        ("\n\n" if previous_class or item.lines[0].startswith("class ") else "\n")
        + "\n".join(item.lines)
        for item, previous_class in zip(
            python,
            [False, *(d.lines[0].startswith("class ") for d in python[:-1])],
            strict=True,
        )
    )
    py = replace_section(py, "pipeline types", py_body.lstrip("\n"), "#")
    names = sorted({d.name for d in python} - {"Effort"})
    init = sync_init(init, "_types", names)
    return {TS_OUT: ts, PY_OUT: py, INIT_OUT: init}


def load_schema(path: Path) -> Schema:
    return obj(json.loads(path.read_text()), str(path))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true", help="fail on drift instead of writing"
    )
    args = parser.parse_args()
    outputs = generate(
        load_schema(PIPELINE_SCHEMA),
        load_schema(EVENTS_SCHEMA),
        TS_OUT.read_text(),
        PY_OUT.read_text(),
        INIT_OUT.read_text(),
    )
    return sync_outputs(outputs, args.check, "scripts/generate_pipeline_types.py")


if __name__ == "__main__":
    raise SystemExit(main())
