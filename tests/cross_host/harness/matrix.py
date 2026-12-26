"""Matrix types, fixture builders, binary resolution, and output/tape parsing."""

from __future__ import annotations

import json
import os
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, TypedDict

from harness.processes import spy_pid_log_for

Host = Literal["cli", "python", "node"]
HOSTS: tuple[Host, ...] = ("cli", "python", "node")

WORKFLOW_NAME = "cross_host_matrix_v1"
BUDGET_TIMEOUT_SECS = 90
CLI_TIMEOUT_S = 25.0
CLI_TERM_GRACE_S = 2.0
PYTHON_TIMEOUT_S = 25.0
NODE_INNER_TIMEOUT_MS = 15_000
NODE_OUTER_TIMEOUT_S = 40.0
FORCED_INNER_TIMEOUT_MS = 60_000
FORCED_OUTER_TIMEOUT_S = 0.2
MARKER_WAIT_TIMEOUT_S = 15.0

_STRIPPED_ENV_KEYS: tuple[str, ...] = (
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "OPENROUTER_API_KEY",
    "ORNO_TEST_LLM_TRANSPORT",
)

REPO_ROOT = Path(__file__).resolve().parents[3]
NODE_DRIVER = Path(__file__).resolve().parents[1] / "_cross_host_node.mjs"
_NODE_SDK_ENTRY = REPO_ROOT / "npm" / "orno" / "dist" / "index.js"

RECORDED_ENV: dict[str, str] = {"MODE": "recorded", "TAG": "alpha"}
RESUMED_ENV: dict[str, str] = {"MODE": "resumed", "TAG": "alpha"}
WRONG_ENV: dict[str, str] = {"MODE": "wrong", "TAG": "wrong"}

SPY_SOURCE = """\
import os
import sys
from pathlib import Path

log_path = Path(sys.argv[1])
pid_log = log_path.with_suffix(".pids")
pgid = os.getpgrp() if hasattr(os, "getpgrp") else os.getpid()
with pid_log.open("a", encoding="utf-8") as pid_fh:
    pid_fh.write(f"{os.getpid()} {pgid}\\n")
    pid_fh.flush()
step = sys.argv[2]
arg = sys.argv[3]
entry = f"{step}:{arg}"
with log_path.open("a", encoding="utf-8") as fh:
    fh.write(entry + "\\n")
    fh.flush()
sys.stdout.write(entry + "\\n")
sys.stdout.flush()
"""

SLOW_SPY_SOURCE = """\
import os
import sys
import time
from pathlib import Path

marker = Path(sys.argv[1])
pid_log = marker.with_suffix(".pids")
pgid = os.getpgrp() if hasattr(os, "getpgrp") else os.getpid()
with pid_log.open("a", encoding="utf-8") as pid_fh:
    pid_fh.write(f"{os.getpid()} {pgid}\\n")
    pid_fh.flush()
tmp = marker.with_suffix(".tmp")
tmp.write_text(f"{os.getpid()} {pgid}\\n", encoding="utf-8")
os.replace(tmp, marker)
time.sleep(60)
"""


class MatrixOutput(TypedDict):
    mode: str
    tag: str
    results: list[str]


@dataclass(frozen=True, slots=True)
class HostRunResult:
    exit_code: int
    run_id: str
    output: MatrixOutput
    plan_env: dict[str, str] | None = None
    run_env: dict[str, str] | None = None


@dataclass(frozen=True, slots=True)
class NodeProcessOutcome:
    exit_code: int | None
    stdout: str
    stderr: str
    fallback_triggered: bool
    worker_pid: int | None
    spy_pid: int | None
    spy_pgid: int | None
    spy_pids: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class MatrixHarness:
    binary: Path
    node_exe: str
    work_dir: Path
    spy_script: Path
    effect_log: Path
    pipeline_js: Path

    @property
    def spy_pid_log(self) -> Path:
        return spy_pid_log_for(self.effect_log)

    def reset_effects(self) -> None:
        self.effect_log.write_bytes(b"")
        self.spy_pid_log.write_bytes(b"")

    def read_effects(self) -> list[str]:
        if not self.effect_log.exists():
            return []
        text = self.effect_log.read_text(encoding="utf-8")
        return [line for line in text.splitlines() if line]


def resolve_binary() -> Path:
    configured = os.environ.get("ORNO_BINARY")
    if configured:
        binary = Path(configured).resolve()
    else:
        exe = "orno.exe" if os.name == "nt" else "orno"
        binary = (REPO_ROOT / "target" / "debug" / exe).resolve()
    assert binary.is_file(), f"Normal Orno binary not found: {binary}"
    return binary


def resolve_node() -> str:
    node_exe = shutil.which("node")
    assert node_exe is not None, "node executable must be on PATH"
    assert _NODE_SDK_ENTRY.is_file(), (
        f"Built Node SDK is missing: {_NODE_SDK_ENTRY}; run `npm run build` in npm/orno"
    )
    assert NODE_DRIVER.is_file(), f"Node driver is missing: {NODE_DRIVER}"
    return node_exe


def sanitized_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _STRIPPED_ENV_KEYS}
    if extra is not None:
        env.update(extra)
    return env


def build_pipeline_js(
    python_executable: str, spy_script: Path, effect_log: Path
) -> str:
    py = json.dumps(python_executable)
    spy = json.dumps(str(spy_script))
    log = json.dumps(str(effect_log))
    workflow = json.dumps(WORKFLOW_NAME)
    return f"""\
export const env = ["MODE", "TAG"];

export function plan() {{
  return {{
    workflow: {workflow},
    budget: {{
      max_agent_calls: 1,
      max_cmd_calls: 8,
      timeout_secs: {BUDGET_TIMEOUT_SECS},
    }},
    commands: {{
      step_a: {{ argv: [{py}, {spy}, {log}, "a"] }},
      step_b: {{ argv: [{py}, {spy}, {log}, "b"] }},
      step_c: {{ argv: [{py}, {spy}, {log}, "c"] }},
    }},
  }};
}}

export async function run(ctx) {{
  const a = await ctx.cmd.step_a(["one"]);
  const bArg = ctx.env.MODE === "resumed" ? "two-changed" : "two";
  const b = await ctx.cmd.step_b([bArg]);
  const c = await ctx.cmd.step_c(["three"]);
  return {{
    mode: ctx.env.MODE,
    tag: ctx.env.TAG,
    results: [a.stdout.trim(), b.stdout.trim(), c.stdout.trim()],
  }};
}}
"""


def parse_matrix_output(raw: object) -> MatrixOutput:
    assert isinstance(raw, dict), f"expected output object, got {raw!r}"
    mode = raw.get("mode")
    tag = raw.get("tag")
    results = raw.get("results")
    assert isinstance(mode, str), f"expected str mode, got {mode!r}"
    assert isinstance(tag, str), f"expected str tag, got {tag!r}"
    assert isinstance(results, list) and all(
        isinstance(item, str) for item in results
    ), f"expected list[str] results, got {results!r}"
    return {
        "mode": mode,
        "tag": tag,
        "results": [item for item in results if isinstance(item, str)],
    }


def parse_string_dict(raw: object) -> dict[str, str]:
    assert isinstance(raw, dict), f"expected dict[str, str], got {raw!r}"
    parsed: dict[str, str] = {}
    for key, value in raw.items():
        assert isinstance(key, str) and isinstance(value, str), (
            f"expected str entry, got {key!r}: {value!r}"
        )
        parsed[key] = value
    return parsed


def read_tape_header(tape_path: Path) -> dict[str, object]:
    lines = tape_path.read_text(encoding="utf-8").splitlines()
    assert lines, f"tape {tape_path} is empty"
    header: object = json.loads(lines[0])
    assert isinstance(header, dict), f"expected JSON object header, got {header!r}"
    assert header.get("type") == "header", f"unexpected first tape line: {header!r}"
    assert header.get("format_version") == 2, f"unexpected format_version: {header!r}"
    assert header.get("workflow") == WORKFLOW_NAME, f"unexpected workflow: {header!r}"
    typed: dict[str, object] = {}
    for key, value in header.items():
        assert isinstance(key, str)
        typed[key] = value
    return typed


def parse_cli_run_finished(stdout: str, stderr: str) -> tuple[str, MatrixOutput]:
    finished: dict[str, object] | None = None
    for line in stdout.splitlines():
        if not line.strip():
            continue
        envelope: object = json.loads(line)
        assert isinstance(envelope, dict), f"bad event envelope: {envelope!r}"
        event: object = envelope.get("event")
        if isinstance(event, dict) and event.get("type") == "run_finished":
            finished = {str(k): v for k, v in event.items()}
    assert finished is not None, (
        f"CLI stdout missing run_finished event.\nstdout:\n{stdout}\nstderr:\n{stderr}"
    )
    assert finished.get("ok") is True, (
        f"CLI run_finished not ok: {finished!r}\nstderr:\n{stderr}"
    )
    run_id = finished.get("run_id")
    assert isinstance(run_id, str) and run_id, f"missing run_id: {finished!r}"
    output = parse_matrix_output(finished.get("output"))
    return run_id, output
