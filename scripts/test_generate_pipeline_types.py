"""Schema fixtures for SDK type generation and its drift checks."""

import ast
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from _schema_codegen import INIT_OUT, ROOT, Schema, load_schema, struct, sync_init
from generate_event_types import (
    PY,
    PYTHON_OUT,
    SCHEMA as EVENTS_SCHEMA,
    TS,
    TS_OUT,
    build_model,
    field_type,
    public_names,
)
from generate_pipeline_types import (
    PIPELINE_SCHEMA,
    PY_OUT,
    TS_OUT as PIPELINE_TS,
    pipeline_types,
    schema_type,
)


def test_nullable_union_and_tag_order() -> None:
    union: Schema = {"anyOf": [{"type": "string"}, {"type": "null"}]}
    assert schema_type(union, "ts") == "string | null"
    assert schema_type(union, "py") == "str | None"
    assert field_type({"type": "array", "items": union}, "fixture", TS) == (
        "readonly (string | null)[]"
    )
    assert field_type({"type": "array", "items": union}, "fixture", PY) == (
        "list[str | None]"
    )

    schema: Schema = {
        "properties": {
            "type": {"const": "event"},
            "kind": {"const": "failure"},
            "message": {"type": "string"},
            "context": {"type": "object"},
        },
        "required": ["type", "kind", "message"],
    }
    assert [f.name for f in struct("Event", schema, "type").fields] == [
        "type",
        "context",
        "kind",
        "message",
    ]
    assert [f.name for f in struct("Failure", schema, "kind").fields] == [
        "kind",
        "context",
        "message",
        "type",
    ]


def test_pipeline_generation_ignores_schema_object_key_order() -> None:
    schema = load_schema(PIPELINE_SCHEMA)
    reversed_defs = load_schema(PIPELINE_SCHEMA)
    defs = reversed_defs["$defs"]
    assert isinstance(defs, dict)
    reversed_defs["$defs"] = dict(reversed(list(defs.items())))
    assert pipeline_types(schema, "ts") == pipeline_types(reversed_defs, "ts")
    assert pipeline_types(schema, "py") == pipeline_types(reversed_defs, "py")


@pytest.mark.parametrize(
    ("generator", "candidate", "before", "after"),
    [
        (
            "generate_pipeline_types.py",
            PIPELINE_TS,
            "node_kind?: string;",
            "node_kind: string;",
        ),
        (
            "generate_pipeline_types.py",
            PY_OUT,
            "git: NotRequired[GitSpec | None]",
            "git: NotRequired[GitSpec]",
        ),
        (
            "generate_event_types.py",
            TS_OUT,
            "readonly node_kind: string;",
            "readonly node_kind: number;",
        ),
        ("generate_event_types.py", PYTHON_OUT, "node_kind: str", "node_kind: int"),
        ("generate_event_types.py", INIT_OUT, '    "RunFinishedEvent",\n', ""),
    ],
)
def test_check_rejects_drift_without_writing(
    tmp_path: Path, generator: str, candidate: Path, before: str, after: str
) -> None:
    for path in (
        ROOT / "scripts/_schema_codegen.py",
        ROOT / "scripts/generate_pipeline_types.py",
        ROOT / "scripts/generate_event_types.py",
        PIPELINE_SCHEMA,
        EVENTS_SCHEMA,
        PIPELINE_TS,
        PY_OUT,
        TS_OUT,
        PYTHON_OUT,
        INIT_OUT,
    ):
        dest = tmp_path / path.relative_to(ROOT)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)
    command = [sys.executable, str(tmp_path / "scripts" / generator), "--check"]
    subprocess.run(command, check=True, capture_output=True)
    target = tmp_path / candidate.relative_to(ROOT)
    original = target.read_bytes()
    assert before.encode() in original
    edited = original.replace(before.encode(), after.encode(), 1)
    target.write_bytes(edited)
    rejected = subprocess.run(command, check=False, capture_output=True, text=True)
    assert rejected.returncode == 1
    assert f"{target} is stale" in rejected.stderr
    assert target.read_bytes() == edited


def test_python_event_exports_match_and_preserve_hooks() -> None:
    names = set(public_names(build_model(load_schema(EVENTS_SCHEMA))))
    source = INIT_OUT.read_text()
    tree = ast.parse(source)
    assignments = {
        target.id: ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name) and target.id == "__all__"
    }
    event_imports = {
        alias.name
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module == "_events"
        for alias in node.names
    }
    assert event_imports == names
    assert names <= set(assignments["__all__"])
    assert {
        "AssistantTurn",
        "HookAbort",
        "HookContext",
        "LlmCallKind",
        "LoopHooks",
    } <= set(assignments["__all__"])
    assert sync_init(source, "_events", sorted(names)) == source
