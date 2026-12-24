"""Delivery Check #3: 18-scenario cross-host matrix, combined-tape strict replays,
CLI --script guidance for SDK tapes, and forced Node watchdog cleanup."""

from __future__ import annotations

import asyncio
import ctypes
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal, TypedDict

import pytest

import orno
from orno import PlanContext, PlanSpec, RunContext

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
REAP_WAIT_TIMEOUT_S = 5.0
PS_TIMEOUT_S = 2.0

_PR_SET_CHILD_SUBREAPER = 36

_STRIPPED_ENV_KEYS: tuple[str, ...] = (
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "OPENROUTER_API_KEY",
    "ORNO_TEST_LLM_TRANSPORT",
)

_REPO_ROOT = Path(__file__).resolve().parents[2]
_NODE_DRIVER = Path(__file__).resolve().with_name("_cross_host_node.mjs")
_NODE_SDK_ENTRY = _REPO_ROOT / "npm" / "orno" / "dist" / "index.js"

_RECORDED_ENV: dict[str, str] = {"MODE": "recorded", "TAG": "alpha"}
_RESUMED_ENV: dict[str, str] = {"MODE": "resumed", "TAG": "alpha"}
_WRONG_ENV: dict[str, str] = {"MODE": "wrong", "TAG": "wrong"}

_SPY_SOURCE = """\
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

_SLOW_SPY_SOURCE = """\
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
        return _spy_pid_log_for(self.effect_log)

    def reset_effects(self) -> None:
        self.effect_log.write_bytes(b"")
        self.spy_pid_log.write_bytes(b"")

    def read_effects(self) -> list[str]:
        if not self.effect_log.exists():
            return []
        text = self.effect_log.read_text(encoding="utf-8")
        return [line for line in text.splitlines() if line]


def _resolve_binary() -> Path:
    configured = os.environ.get("ORNO_BINARY")
    if configured:
        binary = Path(configured).resolve()
    else:
        exe = "orno.exe" if os.name == "nt" else "orno"
        binary = (_REPO_ROOT / "target" / "debug" / exe).resolve()
    assert binary.is_file(), f"Normal Orno binary not found: {binary}"
    return binary


def _resolve_node() -> str:
    node_exe = shutil.which("node")
    assert node_exe is not None, "node executable must be on PATH"
    assert _NODE_SDK_ENTRY.is_file(), (
        f"Built Node SDK is missing: {_NODE_SDK_ENTRY}; run `npm run build` in npm/orno"
    )
    assert _NODE_DRIVER.is_file(), f"Node driver is missing: {_NODE_DRIVER}"
    return node_exe


def _sanitized_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k not in _STRIPPED_ENV_KEYS}
    if extra is not None:
        env.update(extra)
    return env


def _build_pipeline_js(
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


def _write_pid_shim(work_dir: Path, name: str = "orno-pid-shim.sh") -> Path:
    shim = work_dir / name
    shim.write_text(
        '#!/bin/sh\necho $$ > "$ORNO_MATRIX_PID_FILE"\n'
        'exec "$ORNO_MATRIX_REAL_BINARY" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o700)
    return shim


def _read_pid_file(path: Path) -> int | None:
    if not path.is_file():
        return None
    raw = path.read_text(encoding="utf-8")
    if not raw.endswith("\n"):
        return None
    stripped = raw.strip()
    if not stripped.isdigit():
        return None
    return int(stripped)


def _read_spy_marker(path: Path) -> tuple[int, int] | None:
    if not path.is_file():
        return None
    raw = path.read_text(encoding="utf-8")
    if not raw.endswith("\n"):
        return None
    parts = raw.strip().split()
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        return None
    return int(parts[0]), int(parts[1])


def _spy_pid_log_for(path: Path) -> Path:
    return path.with_suffix(".pids")


def _file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def _read_spy_pid_log(path: Path, *, start_offset: int = 0) -> list[tuple[int, int]]:
    if not path.is_file():
        return []
    size = _file_size(path)
    effective_offset = start_offset if 0 < start_offset <= size else 0
    with path.open("rb") as fh:
        if effective_offset > 0:
            fh.seek(effective_offset)
        raw = fh.read().decode("utf-8", errors="replace")
    entries: list[tuple[int, int]] = []
    for line in raw.splitlines():
        parts = line.strip().split()
        if len(parts) == 2 and all(part.isdigit() for part in parts):
            entries.append((int(parts[0]), int(parts[1])))
    return entries


def _probe_cmdline(pid: int, expected_tokens: tuple[str, ...]) -> bool | None:
    if not expected_tokens:
        return False
    proc_root = Path("/proc")
    if proc_root.is_dir():
        try:
            raw = (proc_root / str(pid) / "cmdline").read_bytes()
        except FileNotFoundError:
            return False
        except OSError:
            return None
        if not raw:
            return False
        argv = [
            part.decode("utf-8", errors="surrogateescape")
            for part in raw.split(b"\x00")
            if part
        ]
        return any(token in arg for arg in argv for token in expected_tokens)
    if os.name != "posix":
        return None
    try:
        completed = subprocess.run(
            ["ps", "-o", "args=", "-p", str(pid)],
            capture_output=True,
            text=True,
            check=False,
            timeout=PS_TIMEOUT_S,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return False
    cmdline = completed.stdout.strip()
    if not cmdline:
        return False
    return any(token in cmdline for token in expected_tokens)


def _cmdline_matches(pid: int, expected_tokens: tuple[str, ...]) -> bool:
    return _probe_cmdline(pid, expected_tokens) is True


def _kill_group_or_pid(pgid: int, pid: int, sig: int) -> None:
    if os.name == "posix":
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            pass
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass


def _kill_verified_group_or_pid(
    pgid: int,
    pid: int,
    sig: int,
    *,
    expected_tokens: tuple[str, ...],
) -> bool:
    if pid <= 0 or pid == os.getpid():
        return False
    if not _cmdline_matches(pid, expected_tokens):
        return False
    if os.name == "posix" and pgid > 0 and pgid != os.getpgrp():
        try:
            current_pgid = os.getpgid(pid)
        except OSError:
            return False
        if current_pgid == pgid:
            try:
                os.killpg(pgid, sig)
            except ProcessLookupError:
                pass
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass
    return True


def _is_pid_dead(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _is_verified_pid_alive(pid: int, *, expected_tokens: tuple[str, ...]) -> bool:
    if _is_pid_dead(pid):
        return False
    return _probe_cmdline(pid, expected_tokens) is not False


def _assert_pid_dead(pid: int, *, timeout_s: float = REAP_WAIT_TIMEOUT_S) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if _is_pid_dead(pid):
            return
        time.sleep(0.02)
    raise AssertionError(f"PID {pid} is still alive after {timeout_s:.1f}s")


def _assert_verified_pids_dead(
    pids: list[int],
    *,
    expected_tokens: tuple[str, ...],
    timeout_s: float = REAP_WAIT_TIMEOUT_S,
) -> None:
    if not pids:
        return
    deadline = time.monotonic() + timeout_s
    remaining = list(dict.fromkeys(pids))
    while time.monotonic() < deadline:
        remaining = [
            pid
            for pid in remaining
            if _is_verified_pid_alive(pid, expected_tokens=expected_tokens)
        ]
        if not remaining:
            return
        time.sleep(0.02)
    raise AssertionError(
        f"Verified PID(s) {remaining} still alive after {timeout_s:.1f}s "
        f"(tokens={expected_tokens!r})"
    )


def _cleanup_verified_worker_pid(
    worker_pid: int | None,
    *,
    expected_tokens: tuple[str, ...],
    wait_dead: bool = True,
) -> bool:
    if worker_pid is None:
        return False
    signaled = _kill_verified_group_or_pid(
        worker_pid,
        worker_pid,
        signal.SIGKILL,
        expected_tokens=expected_tokens,
    )
    if signaled and wait_dead:
        _assert_verified_pids_dead([worker_pid], expected_tokens=expected_tokens)
    return signaled


def _cleanup_recorded_spy_processes(
    spy_pid_log: Path,
    *,
    spy_script: Path,
    start_offset: int = 0,
    wait_dead: bool = True,
) -> list[int]:
    entries = _read_spy_pid_log(spy_pid_log, start_offset=start_offset)
    tokens = (str(spy_script),)
    signaled: list[int] = []
    seen: set[int] = set()
    for spy_pid, spy_pgid in entries:
        if spy_pid in seen:
            continue
        seen.add(spy_pid)
        if _kill_verified_group_or_pid(
            spy_pgid,
            spy_pid,
            signal.SIGKILL,
            expected_tokens=tokens,
        ):
            signaled.append(spy_pid)
    if wait_dead and signaled:
        _assert_verified_pids_dead(signaled, expected_tokens=tokens)
    return signaled


def _parse_matrix_output(raw: object) -> MatrixOutput:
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


def _parse_string_dict(raw: object) -> dict[str, str]:
    assert isinstance(raw, dict), f"expected dict[str, str], got {raw!r}"
    parsed: dict[str, str] = {}
    for key, value in raw.items():
        assert isinstance(key, str) and isinstance(value, str), (
            f"expected str entry, got {key!r}: {value!r}"
        )
        parsed[key] = value
    return parsed


def _read_tape_header(tape_path: Path) -> dict[str, object]:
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


def _run_cli_process(
    args: list[str],
    *,
    cwd: Path,
    timeout_s: float = CLI_TIMEOUT_S,
    spy_pid_log: Path | None = None,
    spy_script: Path | None = None,
) -> tuple[int, str, str]:
    grouped = os.name == "posix"
    pid_log_offset = _file_size(spy_pid_log) if spy_pid_log is not None else 0
    proc = subprocess.Popen(
        args,
        cwd=cwd,
        env=_sanitized_env(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=grouped,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout_s)
        assert proc.returncode is not None
        if spy_pid_log is not None and spy_script is not None and os.name == "posix":
            recorded_spy_pids = [
                pid
                for pid, _ in _read_spy_pid_log(
                    spy_pid_log, start_offset=pid_log_offset
                )
            ]
            _assert_verified_pids_dead(
                recorded_spy_pids,
                expected_tokens=(str(spy_script),),
            )
        return proc.returncode, stdout, stderr
    except BaseException:
        try:
            if proc.poll() is None:
                if grouped:
                    _kill_group_or_pid(proc.pid, proc.pid, signal.SIGTERM)
                else:
                    proc.terminate()
                try:
                    proc.wait(timeout=CLI_TERM_GRACE_S)
                except subprocess.TimeoutExpired:
                    if grouped:
                        _kill_group_or_pid(proc.pid, proc.pid, signal.SIGKILL)
                    else:
                        proc.kill()
                    proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
        finally:
            try:
                if spy_pid_log is not None and spy_script is not None:
                    _cleanup_recorded_spy_processes(
                        spy_pid_log,
                        spy_script=spy_script,
                        start_offset=pid_log_offset,
                        wait_dead=True,
                    )
            finally:
                if proc.stdout is not None:
                    proc.stdout.close()
                if proc.stderr is not None:
                    proc.stderr.close()
        raise


def _parse_cli_run_finished(stdout: str, stderr: str) -> tuple[str, MatrixOutput]:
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
    output = _parse_matrix_output(finished.get("output"))
    return run_id, output


def _run_cli_leg(
    harness: MatrixHarness,
    *,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
    explicit_script: bool = True,
) -> HostRunResult:
    if replay is not None:
        args = [str(harness.binary), "replay", str(replay)]
        if explicit_script:
            args.append(f"--script={harness.pipeline_js}")
    else:
        args = [str(harness.binary), "run", str(harness.pipeline_js)]
        if env is not None:
            for key, value in env.items():
                args.extend(["-e", f"{key}={value}"])
        if resume is not None:
            args.append(f"--resume={resume}")
        if record is not None:
            args.append(f"--record={record}")
    code, stdout, stderr = _run_cli_process(
        args,
        cwd=harness.work_dir,
        spy_pid_log=harness.spy_pid_log,
        spy_script=harness.spy_script,
    )
    assert code == 0, (
        f"CLI command {args} failed with exit {code}.\nstdout:\n{stdout}\nstderr:\n{stderr}"
    )
    run_id, output = _parse_cli_run_finished(stdout, stderr)
    return HostRunResult(exit_code=code, run_id=run_id, output=output)


def _run_python_leg(
    harness: MatrixHarness,
    *,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
) -> HostRunResult:
    plan_env: dict[str, str] = {}
    run_env: dict[str, str] = {}
    seen_plan_env_type: list[type[object]] = []

    def plan(ctx: PlanContext) -> PlanSpec:
        seen_plan_env_type.append(type(ctx.env))
        plan_env.clear()
        plan_env.update(ctx.env)
        return {
            "workflow": WORKFLOW_NAME,
            "budget": {
                "max_agent_calls": 1,
                "max_cmd_calls": 8,
                "timeout_secs": BUDGET_TIMEOUT_SECS,
            },
            "commands": {
                "step_a": {
                    "argv": [
                        sys.executable,
                        str(harness.spy_script),
                        str(harness.effect_log),
                        "a",
                    ]
                },
                "step_b": {
                    "argv": [
                        sys.executable,
                        str(harness.spy_script),
                        str(harness.effect_log),
                        "b",
                    ]
                },
                "step_c": {
                    "argv": [
                        sys.executable,
                        str(harness.spy_script),
                        str(harness.effect_log),
                        "c",
                    ]
                },
            },
        }

    async def callback(ctx: RunContext) -> MatrixOutput:
        run_env.clear()
        run_env.update(ctx.env)
        a = await ctx.cmd["step_a"](["one"])
        b_arg = "two-changed" if ctx.env["MODE"] == "resumed" else "two"
        b = await ctx.cmd["step_b"]([b_arg])
        c = await ctx.cmd["step_c"](["three"])
        return {
            "mode": ctx.env["MODE"],
            "tag": ctx.env["TAG"],
            "results": [a.stdout.strip(), b.stdout.strip(), c.stdout.strip()],
        }

    grouped = os.name == "posix"
    pid_file = harness.work_dir / f"python-worker-{time.monotonic_ns()}.pid"
    if pid_file.exists():
        pid_file.unlink()
    shim = _write_pid_shim(harness.work_dir) if grouped else harness.binary
    worker_tokens = (
        (str(harness.binary), str(shim)) if grouped else (str(harness.binary),)
    )
    worker_env = _sanitized_env(
        {
            "ORNO_MATRIX_REAL_BINARY": str(harness.binary),
            "ORNO_MATRIX_PID_FILE": str(pid_file),
        }
        if grouped
        else None
    )

    async def invoke() -> orno.RunResult[MatrixOutput]:
        return await asyncio.wait_for(
            orno.run(
                plan,
                callback,
                cwd=harness.work_dir,
                env=env,
                worker_env=worker_env,
                record=record,
                replay=replay,
                resume=resume,
            ),
            timeout=PYTHON_TIMEOUT_S,
        )

    pid_log_offset = _file_size(harness.spy_pid_log)
    previous_orno_binary = os.environ.get("ORNO_BINARY")
    if grouped:
        os.environ["ORNO_BINARY"] = str(shim)
    try:
        result = asyncio.run(invoke())
        if grouped:
            worker_pid = _read_pid_file(pid_file)
            assert worker_pid is not None, (
                f"Python worker PID file was not written: {pid_file}"
            )
            _assert_verified_pids_dead(
                [worker_pid],
                expected_tokens=worker_tokens,
            )
            recorded_spy_pids = [
                pid
                for pid, _ in _read_spy_pid_log(
                    harness.spy_pid_log, start_offset=pid_log_offset
                )
            ]
            _assert_verified_pids_dead(
                recorded_spy_pids,
                expected_tokens=(str(harness.spy_script),),
            )
    except BaseException:
        try:
            _cleanup_verified_worker_pid(
                _read_pid_file(pid_file),
                expected_tokens=worker_tokens,
                wait_dead=True,
            )
        finally:
            _cleanup_recorded_spy_processes(
                harness.spy_pid_log,
                spy_script=harness.spy_script,
                start_offset=pid_log_offset,
                wait_dead=True,
            )
        raise
    finally:
        if grouped:
            if previous_orno_binary is None:
                os.environ.pop("ORNO_BINARY", None)
            else:
                os.environ["ORNO_BINARY"] = previous_orno_binary
    assert seen_plan_env_type == [MappingProxyType]
    return HostRunResult(
        exit_code=0,
        run_id=result.run_id,
        output=result.output,
        plan_env=plan_env,
        run_env=run_env,
    )


def _run_node_process(
    *,
    binary: Path,
    node_exe: str,
    work_dir: Path,
    spy_script: Path,
    effect_log: Path,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
    inner_timeout_ms: int = NODE_INNER_TIMEOUT_MS,
    outer_timeout_s: float = NODE_OUTER_TIMEOUT_S,
    node_pid_file: Path | None = None,
    worker_pid_file: Path | None = None,
    spy_marker_file: Path | None = None,
    wait_for_markers: bool = False,
) -> NodeProcessOutcome:
    pid_file = (
        worker_pid_file
        if worker_pid_file is not None
        else work_dir / f"node-worker-{time.monotonic_ns()}.pid"
    )
    if pid_file.exists():
        pid_file.unlink()
    if node_pid_file is not None and node_pid_file.exists():
        node_pid_file.unlink()
    spy_pid_log = _spy_pid_log_for(effect_log)
    pid_log_offset = _file_size(spy_pid_log)
    grouped = os.name == "posix"
    shim = _write_pid_shim(work_dir) if grouped else binary
    worker_tokens = (str(binary), str(shim)) if grouped else (str(binary),)
    spy_tokens = (str(spy_script),)

    config: dict[str, object] = {
        "workflow": WORKFLOW_NAME,
        "pythonExecutable": sys.executable,
        "spyScript": str(spy_script),
        "effectLog": str(effect_log),
        "cwd": str(work_dir),
        "innerTimeoutMs": inner_timeout_ms,
        "budgetTimeoutSecs": BUDGET_TIMEOUT_SECS,
    }
    if env is not None:
        config["env"] = dict(env)
    if record is not None:
        config["record"] = str(record)
    if replay is not None:
        config["replay"] = str(replay)
    if resume is not None:
        config["resume"] = str(resume)

    proc_env = _sanitized_env(
        {
            "ORNO_BINARY": str(shim),
            "ORNO_MATRIX_REAL_BINARY": str(binary),
            "ORNO_MATRIX_PID_FILE": str(pid_file),
        }
    )

    node_proc = subprocess.Popen(
        [node_exe, str(_NODE_DRIVER), json.dumps(config)],
        cwd=work_dir,
        env=proc_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=grouped,
    )
    if node_pid_file is not None:
        tmp_node_pid = node_pid_file.with_suffix(".tmp")
        tmp_node_pid.write_text(f"{node_proc.pid}\n", encoding="utf-8")
        os.replace(tmp_node_pid, node_pid_file)

    fallback_triggered = False
    stdout = ""
    stderr = ""
    worker_pid: int | None = None
    spy_pid: int | None = None
    spy_pgid: int | None = None

    def force_cleanup() -> None:
        nonlocal fallback_triggered, worker_pid, spy_pid, spy_pgid
        fallback_triggered = True
        signaled_worker: list[int] = []
        signaled_spies: list[int] = []
        try:
            if grouped:
                _kill_group_or_pid(node_proc.pid, node_proc.pid, signal.SIGKILL)
            else:
                node_proc.kill()

            worker_pid = _read_pid_file(pid_file)
            if worker_pid is not None and _kill_verified_group_or_pid(
                worker_pid,
                worker_pid,
                signal.SIGKILL,
                expected_tokens=worker_tokens,
            ):
                signaled_worker.append(worker_pid)

            spy_targets: dict[int, int] = {}
            if spy_marker_file is not None:
                spy_info = _read_spy_marker(spy_marker_file)
                if spy_info is not None:
                    spy_pid, spy_pgid = spy_info
                    spy_targets[spy_pid] = spy_pgid
            for recorded_pid, recorded_pgid in _read_spy_pid_log(
                spy_pid_log, start_offset=pid_log_offset
            ):
                spy_targets.setdefault(recorded_pid, recorded_pgid)
                if spy_pid is None:
                    spy_pid, spy_pgid = recorded_pid, recorded_pgid

            for target_pid, target_pgid in spy_targets.items():
                if _kill_verified_group_or_pid(
                    target_pgid,
                    target_pid,
                    signal.SIGKILL,
                    expected_tokens=spy_tokens,
                ):
                    signaled_spies.append(target_pid)

            node_proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
            if not wait_for_markers:
                if signaled_worker:
                    _assert_verified_pids_dead(
                        signaled_worker, expected_tokens=worker_tokens
                    )
                if signaled_spies:
                    _assert_verified_pids_dead(
                        signaled_spies, expected_tokens=spy_tokens
                    )
        finally:
            if node_proc.stdout is not None:
                node_proc.stdout.close()
            if node_proc.stderr is not None:
                node_proc.stderr.close()

    try:
        if wait_for_markers:
            assert spy_marker_file is not None
            deadline = time.monotonic() + MARKER_WAIT_TIMEOUT_S
            while time.monotonic() < deadline:
                worker_pid = _read_pid_file(pid_file)
                spy_info = _read_spy_marker(spy_marker_file)
                if worker_pid is not None and spy_info is not None:
                    spy_pid, spy_pgid = spy_info
                    break
                if node_proc.poll() is not None:
                    stdout, stderr = node_proc.communicate(timeout=REAP_WAIT_TIMEOUT_S)
                    raise AssertionError(
                        "Node driver exited before worker and spy markers appeared "
                        f"(code={node_proc.returncode}).\nstdout:\n{stdout}\nstderr:\n{stderr}"
                    )
                time.sleep(0.02)
            else:
                force_cleanup()
                raise AssertionError(
                    "Timed out waiting for worker PID and spy PID/PGID markers: "
                    f"worker_pid={worker_pid}, spy_pid={spy_pid}, spy_pgid={spy_pgid}"
                )

        try:
            stdout, stderr = node_proc.communicate(timeout=outer_timeout_s)
        except subprocess.TimeoutExpired:
            force_cleanup()
    except BaseException:
        if node_proc.poll() is None:
            force_cleanup()
        else:
            try:
                _cleanup_verified_worker_pid(
                    _read_pid_file(pid_file),
                    expected_tokens=worker_tokens,
                    wait_dead=True,
                )
            finally:
                _cleanup_recorded_spy_processes(
                    spy_pid_log,
                    spy_script=spy_script,
                    start_offset=pid_log_offset,
                    wait_dead=True,
                )
        raise

    if worker_pid is None:
        worker_pid = _read_pid_file(pid_file)
    if spy_marker_file is not None and spy_pid is None:
        spy_info = _read_spy_marker(spy_marker_file)
        if spy_info is not None:
            spy_pid, spy_pgid = spy_info

    observed_spy_pids: list[int] = []
    if spy_pid is not None:
        observed_spy_pids.append(spy_pid)
    for recorded_pid, recorded_pgid in _read_spy_pid_log(
        spy_pid_log, start_offset=pid_log_offset
    ):
        if spy_pid is None:
            spy_pid, spy_pgid = recorded_pid, recorded_pgid
        if recorded_pid not in observed_spy_pids:
            observed_spy_pids.append(recorded_pid)

    return NodeProcessOutcome(
        exit_code=node_proc.returncode,
        stdout=stdout,
        stderr=stderr,
        fallback_triggered=fallback_triggered,
        worker_pid=worker_pid,
        spy_pid=spy_pid,
        spy_pgid=spy_pgid,
        spy_pids=tuple(observed_spy_pids),
    )


def _run_node_leg(
    harness: MatrixHarness,
    *,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
) -> HostRunResult:
    pid_log_offset = _file_size(harness.spy_pid_log)
    worker_tokens = (
        str(harness.binary),
        str(harness.work_dir / "orno-pid-shim.sh"),
    )
    outcome = _run_node_process(
        binary=harness.binary,
        node_exe=harness.node_exe,
        work_dir=harness.work_dir,
        spy_script=harness.spy_script,
        effect_log=harness.effect_log,
        env=env,
        record=record,
        replay=replay,
        resume=resume,
    )
    try:
        if outcome.worker_pid is not None and os.name == "posix":
            _assert_verified_pids_dead(
                [outcome.worker_pid],
                expected_tokens=worker_tokens,
            )
        if outcome.spy_pids and os.name == "posix":
            _assert_verified_pids_dead(
                list(outcome.spy_pids),
                expected_tokens=(str(harness.spy_script),),
            )
    except BaseException:
        try:
            _cleanup_verified_worker_pid(
                outcome.worker_pid,
                expected_tokens=worker_tokens,
                wait_dead=True,
            )
        finally:
            _cleanup_recorded_spy_processes(
                harness.spy_pid_log,
                spy_script=harness.spy_script,
                start_offset=pid_log_offset,
                wait_dead=True,
            )
        raise
    assert not outcome.fallback_triggered, (
        f"Node outer watchdog fired unexpectedly.\nstderr:\n{outcome.stderr}"
    )
    assert outcome.exit_code == 0, (
        f"Node leg failed with exit {outcome.exit_code}.\n"
        f"stdout:\n{outcome.stdout}\nstderr:\n{outcome.stderr}"
    )
    payload: object = json.loads(outcome.stdout)
    assert isinstance(payload, dict), f"unexpected Node JSON payload: {payload!r}"
    run_id = payload.get("run_id")
    assert isinstance(run_id, str) and run_id, f"missing Node run_id: {payload!r}"
    output = _parse_matrix_output(payload.get("output"))
    plan_env = _parse_string_dict(payload.get("plan_env"))
    run_env = _parse_string_dict(payload.get("run_env"))
    return HostRunResult(
        exit_code=0,
        run_id=run_id,
        output=output,
        plan_env=plan_env,
        run_env=run_env,
    )


def _run_host(
    host: Host,
    harness: MatrixHarness,
    *,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
    cli_explicit_script: bool = True,
) -> HostRunResult:
    if host == "cli":
        return _run_cli_leg(
            harness,
            env=env,
            record=record,
            replay=replay,
            resume=resume,
            explicit_script=cli_explicit_script,
        )
    if host == "python":
        return _run_python_leg(
            harness,
            env=env,
            record=record,
            replay=replay,
            resume=resume,
        )
    return _run_node_leg(
        harness,
        env=env,
        record=record,
        replay=replay,
        resume=resume,
    )


@pytest.fixture
def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MatrixHarness:
    binary = _resolve_binary()
    node_exe = _resolve_node()
    monkeypatch.setenv("ORNO_BINARY", str(binary))

    spy_script = tmp_path / "spy.py"
    spy_script.write_text(_SPY_SOURCE, encoding="utf-8")
    effect_log = tmp_path / "effects.log"
    effect_log.write_bytes(b"")
    pipeline_js = tmp_path / "pipeline.js"
    pipeline_js.write_text(
        _build_pipeline_js(sys.executable, spy_script, effect_log),
        encoding="utf-8",
    )
    return MatrixHarness(
        binary=binary,
        node_exe=node_exe,
        work_dir=tmp_path,
        spy_script=spy_script,
        effect_log=effect_log,
        pipeline_js=pipeline_js,
    )


@pytest.mark.parametrize("source", HOSTS)
@pytest.mark.parametrize("target", HOSTS)
def test_cross_host_strict_replay(
    source: Host, target: Host, harness: MatrixHarness
) -> None:
    source_tape = harness.work_dir / f"source-{source}-to-{target}.ndjson"
    expected_output: MatrixOutput = {
        "mode": "recorded",
        "tag": "alpha",
        "results": ["a:one", "b:two", "c:three"],
    }

    harness.reset_effects()
    recorded = _run_host(
        source,
        harness,
        env=_RECORDED_ENV,
        record=source_tape,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]
    assert recorded.output == expected_output

    source_header = _read_tape_header(source_tape)
    assert source_header["host"] == source
    assert source_header["env"] == _RECORDED_ENV
    assert source_header["run_id"] == recorded.run_id

    harness.reset_effects()
    source_snapshot = source_tape.read_bytes()

    replayed = _run_host(
        target,
        harness,
        env=None if target == "cli" else _WRONG_ENV,
        replay=source_tape,
        cli_explicit_script=(source != "cli"),
    )
    assert replayed.exit_code == 0
    assert harness.read_effects() == []
    assert replayed.output == expected_output
    assert replayed.run_id == recorded.run_id
    if target in ("python", "node"):
        assert replayed.plan_env == _RECORDED_ENV
        assert replayed.run_env == _RECORDED_ENV
    assert source_tape.read_bytes() == source_snapshot


@pytest.mark.parametrize("source", HOSTS)
@pytest.mark.parametrize("target", HOSTS)
def test_cross_host_resume_and_combined_strict_replay(
    source: Host, target: Host, harness: MatrixHarness
) -> None:
    source_tape = harness.work_dir / f"resume-source-{source}-to-{target}.ndjson"
    combined_tape = harness.work_dir / f"resume-combined-{source}-to-{target}.ndjson"
    expected_recorded: MatrixOutput = {
        "mode": "recorded",
        "tag": "alpha",
        "results": ["a:one", "b:two", "c:three"],
    }
    expected_resumed: MatrixOutput = {
        "mode": "resumed",
        "tag": "alpha",
        "results": ["a:one", "b:two-changed", "c:three"],
    }

    harness.reset_effects()
    recorded = _run_host(
        source,
        harness,
        env=_RECORDED_ENV,
        record=source_tape,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]
    assert recorded.output == expected_recorded

    harness.reset_effects()
    source_snapshot = source_tape.read_bytes()

    resumed = _run_host(
        target,
        harness,
        env=_RESUMED_ENV,
        resume=source_tape,
        record=combined_tape,
    )
    assert resumed.exit_code == 0
    assert harness.read_effects() == ["b:two-changed", "c:three"]
    assert resumed.output == expected_resumed
    assert resumed.run_id == recorded.run_id
    assert source_tape.read_bytes() == source_snapshot

    combined_header = _read_tape_header(combined_tape)
    assert combined_header["host"] == target
    assert combined_header["env"] == _RESUMED_ENV
    assert combined_header["run_id"] == recorded.run_id

    harness.reset_effects()
    combined_snapshot = combined_tape.read_bytes()

    replayed_combined = _run_host(
        target,
        harness,
        env=None if target == "cli" else _WRONG_ENV,
        replay=combined_tape,
        cli_explicit_script=(target != "cli"),
    )
    assert replayed_combined.exit_code == 0
    assert harness.read_effects() == []
    assert replayed_combined.output == expected_resumed
    assert replayed_combined.run_id == recorded.run_id
    if target in ("python", "node"):
        assert replayed_combined.plan_env == _RESUMED_ENV
        assert replayed_combined.run_env == _RESUMED_ENV
    assert combined_tape.read_bytes() == combined_snapshot


@pytest.mark.parametrize("sdk_host", ("python", "node"))
def test_sdk_tape_cli_replay_requires_explicit_script(
    sdk_host: Literal["python", "node"], harness: MatrixHarness
) -> None:
    tape_path = harness.work_dir / f"sdk-{sdk_host}.ndjson"
    expected_output: MatrixOutput = {
        "mode": "recorded",
        "tag": "alpha",
        "results": ["a:one", "b:two", "c:three"],
    }

    harness.reset_effects()
    recorded = _run_host(
        sdk_host,
        harness,
        env=_RECORDED_ENV,
        record=tape_path,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]

    harness.reset_effects()
    tape_snapshot = tape_path.read_bytes()

    code, stdout, stderr = _run_cli_process(
        [str(harness.binary), "replay", str(tape_path)],
        cwd=harness.work_dir,
        spy_pid_log=harness.spy_pid_log,
        spy_script=harness.spy_script,
    )
    assert code != 0
    assert stdout.strip() == ""
    assert f"was recorded by {sdk_host}" in stderr
    assert "--script" in stderr
    assert harness.read_effects() == []
    assert tape_path.read_bytes() == tape_snapshot

    replayed = _run_cli_leg(harness, replay=tape_path, explicit_script=True)
    assert replayed.exit_code == 0
    assert harness.read_effects() == []
    assert replayed.output == expected_output
    assert replayed.run_id == recorded.run_id
    assert tape_path.read_bytes() == tape_snapshot


def _enable_linux_subreaper() -> None:
    if not sys.platform.startswith("linux"):
        return
    libc = ctypes.CDLL(None, use_errno=True)
    prctl = libc.prctl
    prctl.argtypes = [
        ctypes.c_int,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
    ]
    prctl.restype = ctypes.c_int
    rc: object = prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
    if rc != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


def _reap_subreaper_descendants(
    expected_pids: set[int], *, timeout_s: float = REAP_WAIT_TIMEOUT_S
) -> list[int]:
    reaped: list[int] = []
    if not sys.platform.startswith("linux"):
        return reaped
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        progressed = False
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return reaped
            if pid == 0:
                break
            reaped.append(pid)
            progressed = True
        if expected_pids.issubset(reaped):
            return reaped
        if not progressed:
            time.sleep(0.02)
    return reaped


def _cleanup_detached_forced_descendants(
    *,
    node_pid_file: Path,
    worker_pid_file: Path,
    spy_marker_file: Path,
    spy_pid_log: Path,
    node_tokens: tuple[str, ...],
    worker_tokens: tuple[str, ...],
    spy_tokens: tuple[str, ...],
) -> None:
    signaled_node: list[int] = []
    node_pid = _read_pid_file(node_pid_file)
    if node_pid is not None and _kill_verified_group_or_pid(
        node_pid,
        node_pid,
        signal.SIGKILL,
        expected_tokens=node_tokens,
    ):
        signaled_node.append(node_pid)

    signaled_worker: list[int] = []
    worker_pid = _read_pid_file(worker_pid_file)
    if worker_pid is not None and _kill_verified_group_or_pid(
        worker_pid,
        worker_pid,
        signal.SIGKILL,
        expected_tokens=worker_tokens,
    ):
        signaled_worker.append(worker_pid)

    spy_targets: dict[int, int] = {}
    spy_info = _read_spy_marker(spy_marker_file)
    if spy_info is not None:
        spy_targets[spy_info[0]] = spy_info[1]
    for recorded_pid, recorded_pgid in _read_spy_pid_log(spy_pid_log):
        spy_targets.setdefault(recorded_pid, recorded_pgid)

    signaled_spies: list[int] = []
    for target_pid, target_pgid in spy_targets.items():
        if _kill_verified_group_or_pid(
            target_pgid,
            target_pid,
            signal.SIGKILL,
            expected_tokens=spy_tokens,
        ):
            signaled_spies.append(target_pid)

    if signaled_node:
        _assert_verified_pids_dead(signaled_node, expected_tokens=node_tokens)
    if signaled_worker:
        _assert_verified_pids_dead(signaled_worker, expected_tokens=worker_tokens)
    if signaled_spies:
        _assert_verified_pids_dead(signaled_spies, expected_tokens=spy_tokens)


def _run_subreaper_watchdog_helper(raw_config: str) -> int:
    _enable_linux_subreaper()
    payload: object = json.loads(raw_config)
    assert isinstance(payload, dict)
    binary = Path(str(payload["binary"]))
    node_exe = str(payload["node_exe"])
    work_dir = Path(str(payload["work_dir"]))
    slow_spy = Path(str(payload["slow_spy"]))
    node_pid_file = Path(str(payload["node_pid_file"]))
    worker_pid_file = Path(str(payload["worker_pid_file"]))
    spy_marker_file = Path(str(payload["spy_marker_file"]))

    outcome = _run_node_process(
        binary=binary,
        node_exe=node_exe,
        work_dir=work_dir,
        spy_script=slow_spy,
        effect_log=spy_marker_file,
        env=_RECORDED_ENV,
        inner_timeout_ms=FORCED_INNER_TIMEOUT_MS,
        outer_timeout_s=FORCED_OUTER_TIMEOUT_S,
        node_pid_file=node_pid_file,
        worker_pid_file=worker_pid_file,
        spy_marker_file=spy_marker_file,
        wait_for_markers=True,
    )

    assert outcome.fallback_triggered is True
    assert outcome.worker_pid is not None
    assert outcome.spy_pid is not None
    assert outcome.spy_pgid is not None

    reaped_pids = _reap_subreaper_descendants({outcome.worker_pid, outcome.spy_pid})
    _assert_pid_dead(outcome.worker_pid)
    _assert_pid_dead(outcome.spy_pid)

    report = {
        "fallback_triggered": outcome.fallback_triggered,
        "worker_pid": outcome.worker_pid,
        "spy_pid": outcome.spy_pid,
        "spy_pgid": outcome.spy_pgid,
        "reaped_pids": reaped_pids,
        "worker_dead": _is_pid_dead(outcome.worker_pid),
        "spy_dead": _is_pid_dead(outcome.spy_pid),
    }
    sys.stdout.write(json.dumps(report) + "\n")
    sys.stdout.flush()
    return 0


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_node_watchdog_forced_cleanup_reaps_worker_and_grouped_spy_child(
    harness: MatrixHarness,
) -> None:
    slow_spy = harness.work_dir / "slow_spy.py"
    slow_spy.write_text(_SLOW_SPY_SOURCE, encoding="utf-8")
    node_pid_file = harness.work_dir / "forced-node.pid"
    worker_pid_file = harness.work_dir / "forced-worker.pid"
    spy_marker_file = harness.work_dir / "forced-spy.marker"
    spy_pid_log = _spy_pid_log_for(spy_marker_file)

    helper_payload = {
        "binary": str(harness.binary),
        "node_exe": harness.node_exe,
        "work_dir": str(harness.work_dir),
        "slow_spy": str(slow_spy),
        "node_pid_file": str(node_pid_file),
        "worker_pid_file": str(worker_pid_file),
        "spy_marker_file": str(spy_marker_file),
    }
    python_src = str(_REPO_ROOT / "python" / "src")
    existing_pythonpath = os.environ.get("PYTHONPATH", "")
    helper_pythonpath = (
        f"{_REPO_ROOT}{os.pathsep}{python_src}{os.pathsep}{existing_pythonpath}"
        if existing_pythonpath
        else f"{_REPO_ROOT}{os.pathsep}{python_src}"
    )
    helper_env = _sanitized_env({"PYTHONPATH": helper_pythonpath})

    helper_proc = subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--subreaper-watchdog-helper",
            json.dumps(helper_payload),
        ],
        cwd=harness.work_dir,
        env=helper_env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )

    helper_stdout = ""
    helper_stderr = ""
    helper_returncode: int | None = None
    node_tokens = (str(_NODE_DRIVER),)
    worker_tokens = (str(harness.binary), str(harness.work_dir / "orno-pid-shim.sh"))
    spy_tokens = (str(slow_spy),)

    try:
        helper_stdout, helper_stderr = helper_proc.communicate(timeout=35.0)
        helper_returncode = helper_proc.returncode
    finally:
        try:
            if helper_proc.poll() is None:
                _kill_group_or_pid(helper_proc.pid, helper_proc.pid, signal.SIGKILL)
                helper_proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
        finally:
            if helper_proc.stdout is not None:
                helper_proc.stdout.close()
            if helper_proc.stderr is not None:
                helper_proc.stderr.close()
            if helper_returncode != 0:
                _cleanup_detached_forced_descendants(
                    node_pid_file=node_pid_file,
                    worker_pid_file=worker_pid_file,
                    spy_marker_file=spy_marker_file,
                    spy_pid_log=spy_pid_log,
                    node_tokens=node_tokens,
                    worker_tokens=worker_tokens,
                    spy_tokens=spy_tokens,
                )

    assert helper_returncode == 0, (
        f"Watchdog subreaper helper failed (code={helper_returncode}).\n"
        f"stdout:\n{helper_stdout}\nstderr:\n{helper_stderr}"
    )

    report: object = json.loads(helper_stdout)
    assert isinstance(report, dict), f"unexpected helper report: {report!r}"
    assert report.get("fallback_triggered") is True
    worker_pid = report.get("worker_pid")
    spy_pid = report.get("spy_pid")
    spy_pgid = report.get("spy_pgid")
    assert isinstance(worker_pid, int) and worker_pid > 0
    assert isinstance(spy_pid, int) and spy_pid > 0
    assert isinstance(spy_pgid, int) and spy_pgid > 0
    assert spy_pgid != worker_pid, (
        f"expected spy child in its own process group, got spy_pgid={spy_pgid}, worker_pid={worker_pid}"
    )
    assert report.get("worker_dead") is True
    assert report.get("spy_dead") is True
    if sys.platform.startswith("linux"):
        reaped = report.get("reaped_pids")
        assert isinstance(reaped, list)
        assert worker_pid in reaped
        assert spy_pid in reaped


if (
    __name__ == "__main__"
    and len(sys.argv) == 3
    and sys.argv[1] == "--subreaper-watchdog-helper"
):
    raise SystemExit(_run_subreaper_watchdog_helper(sys.argv[2]))
