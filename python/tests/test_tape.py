"""Tests for public Python SDK tape options (record, replay, resume) and Ready.env."""

import asyncio
import os
import re
import signal
import subprocess
import sys
from collections.abc import Awaitable, Coroutine
from pathlib import Path
from typing import Literal, TypeVar, cast

import pytest

from orno import (
    MiddlewareConfig,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    run,
)

RUN_TIMEOUT_SECS = 20.0
_ResultT = TypeVar("_ResultT")
_TapeOption = Literal["record", "replay", "resume"]

SPY_SCRIPT = """\
import sys
log_path = sys.argv[1]
payload = ":".join(sys.argv[2:])
with open(log_path, "a", encoding="utf-8") as handle:
    handle.write(payload + "\\n")
sys.stdout.write(payload + "\\n")
sys.stdout.flush()
"""

SLOW_SCRIPT = """\
import os, sys, time
marker_path = sys.argv[1]
delay = float(sys.argv[2])
pid = os.getpid()
pgid = os.getpgrp() if hasattr(os, "getpgrp") else pid
tmp_path = f"{marker_path}.tmp"
with open(tmp_path, "w", encoding="utf-8") as handle:
    handle.write(f"{pid} {pgid}\\n")
    handle.flush()
os.replace(tmp_path, marker_path)
time.sleep(delay)
sys.stdout.write("done\\n")
sys.stdout.flush()
"""


class _BytesPath(os.PathLike[bytes]):
    def __fspath__(self) -> bytes:
        return b"tape.ndjson"


async def _bounded(coro: Awaitable[_ResultT]) -> _ResultT:
    return await asyncio.wait_for(coro, timeout=RUN_TIMEOUT_SECS)


def _budget_plan(_ctx: PlanContext) -> PlanSpec:
    return {"budget": {"max_agent_calls": 1, "timeout_secs": 10}}


def _spy_plan(
    script: Path,
    log: Path,
    *,
    workflow: str | None = "tape_test_v1",
    middleware: MiddlewareConfig | None = None,
) -> PlanSpec:
    spec: PlanSpec = {
        "budget": {"max_agent_calls": 1, "timeout_secs": 15},
        "commands": {"spy": {"argv": [sys.executable, str(script), str(log)]}},
    }
    if workflow is not None:
        spec["workflow"] = workflow
    if middleware is not None:
        spec["middleware"] = middleware
    return spec


def _callback_tool_plan(base_url: str) -> PlanSpec:
    return cast(
        PlanSpec,
        {
            "workflow": "tape_callback_v1",
            "budget": {"max_agent_calls": 1, "timeout_secs": 15},
            "agents": {
                "helper": {
                    "provider": "anthropic",
                    "model": "claude-test",
                    "base_url": base_url,
                    "allowed_tools": ["callback.lookup"],
                    "policy": {
                        "max_iterations": 2,
                        "max_total_tokens": 10_000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_network": False,
                        "allow_mutations": False,
                        "max_parse_retries": 0,
                    },
                }
            },
            "callback_tools": {
                "lookup": {
                    "description": "Look a user up by name.",
                    "input_schema": {
                        "type": "object",
                        "properties": {"q": {"type": "string"}},
                    },
                    "effect": "read_only",
                }
            },
        },
    )


def _read_lines(path: Path) -> list[str]:
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8")
    return [line for line in text.splitlines() if line]


def _truncate(path: Path) -> None:
    path.write_text("", encoding="utf-8")


def _read_pid_pgid(path: Path) -> tuple[int, int] | None:
    if not path.exists():
        return None
    parts = path.read_text(encoding="utf-8").strip().split()
    if len(parts) != 2:
        return None
    return int(parts[0]), int(parts[1])


def _pid_matches_script(pid: int, script_marker: str) -> bool:
    if pid <= 0 or not script_marker:
        return False
    if sys.platform.startswith("linux"):
        try:
            raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        except OSError:
            return False
        args = raw.decode("utf-8", errors="replace").split("\x00")
        return script_marker in args
    if os.name != "posix":
        return False
    try:
        proc = subprocess.run(
            ["ps", "-o", "args=", "-p", str(pid)],
            capture_output=True,
            text=True,
            check=False,
            timeout=2.0,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    if proc.returncode != 0:
        return False
    return script_marker in proc.stdout


def _force_kill_process_group(pid: int, pgid: int, script_marker: str) -> None:
    if not _pid_matches_script(pid, script_marker):
        return
    sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
    if (
        hasattr(os, "killpg")
        and hasattr(os, "getpgrp")
        and pgid > 0
        and pgid != os.getpgrp()
    ):
        try:
            os.killpg(pgid, sigkill)
            return
        except ProcessLookupError:
            pass
        except OSError:
            pass
    try:
        os.kill(pid, sigkill)
    except ProcessLookupError:
        pass


@pytest.fixture
def no_worker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> list[tuple[object, ...]]:
    """Point ORNO_BINARY at a missing file and record/reject any spawn attempt."""
    spawn_calls: list[tuple[object, ...]] = []
    monkeypatch.setenv("ORNO_BINARY", str(tmp_path / "no-such-orno"))

    async def reject_spawn(*args: object, **_kwargs: object) -> object:
        spawn_calls.append(args)
        raise AssertionError(f"unexpected worker spawn: {args!r}")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", reject_spawn)
    return spawn_calls


@pytest.fixture
def spy_fixture(tmp_path: Path) -> tuple[Path, Path]:
    script = tmp_path / "spy.py"
    script.write_text(SPY_SCRIPT, encoding="utf-8")
    log = tmp_path / "effects.log"
    return script, log


def _call_with_tape_option(
    option: _TapeOption,
    value: object,
    plan_calls: list[int],
    run_calls: list[int],
) -> Coroutine[object, object, RunResult[None]]:
    def plan(_ctx: PlanContext) -> PlanSpec:
        plan_calls.append(1)
        return _budget_plan(_ctx)

    def callback(_ctx: RunContext) -> None:
        run_calls.append(1)

    if option == "record":
        return _bounded(run(plan, callback, record=value))  # type: ignore[arg-type]
    if option == "replay":
        return _bounded(run(plan, callback, replay=value))  # type: ignore[arg-type]
    return _bounded(run(plan, callback, resume=value))  # type: ignore[arg-type]


@pytest.mark.usefixtures("no_worker")
class TestPreSpawnValidation:
    def test_replay_cannot_combine_with_record(self) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(
                _bounded(run(plan, callback, replay="a.ndjson", record="b.ndjson"))
            )
        assert failure.value.kind == "invalid_options"
        assert failure.value.details is not None
        assert failure.value.details["kind"] == "invalid_options"
        assert plan_calls == []
        assert run_calls == []

    def test_replay_cannot_combine_with_resume(self) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(
                _bounded(run(plan, callback, replay="a.ndjson", resume="b.ndjson"))
            )
        assert failure.value.kind == "invalid_options"
        assert failure.value.details is not None
        assert failure.value.details["kind"] == "invalid_options"
        assert plan_calls == []
        assert run_calls == []

    @pytest.mark.parametrize(
        "case",
        [
            "relative_dot_slash",
            "parent_dotdot",
            "relative_cwd_vs_absolute_resume",
            "relative_cwd_vs_absolute_record",
        ],
    )
    def test_record_and_resume_same_normalized_path_rejected(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, case: str
    ) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []
        sub = tmp_path / "sub"
        sub.mkdir()
        monkeypatch.chdir(tmp_path)

        cwd: str | Path | None = None
        record: str | Path
        resume: str | Path
        if case == "relative_dot_slash":
            record = "a.ndjson"
            resume = "./a.ndjson"
        elif case == "parent_dotdot":
            record = tmp_path / "a.ndjson"
            resume = tmp_path / "sub" / ".." / "a.ndjson"
        elif case == "relative_cwd_vs_absolute_resume":
            cwd = "sub"
            record = "a.ndjson"
            resume = str((sub / "a.ndjson").resolve())
        else:
            cwd = "sub"
            record = str((sub / "a.ndjson").resolve())
            resume = "./a.ndjson"

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(
                _bounded(run(plan, callback, cwd=cwd, record=record, resume=resume))
            )
        assert failure.value.kind == "invalid_options"
        assert failure.value.details is not None
        assert failure.value.details["kind"] == "invalid_options"
        assert plan_calls == []
        assert run_calls == []

    @pytest.mark.parametrize("option", ["record", "replay", "resume"])
    @pytest.mark.parametrize(
        "bad_path",
        [
            pytest.param("", id="empty"),
            pytest.param("   ", id="spaces"),
            pytest.param("\t\n", id="whitespace"),
            pytest.param("a\x00b.ndjson", id="nul-byte"),
        ],
    )
    def test_blank_or_nul_path_rejected(
        self, option: _TapeOption, bad_path: str
    ) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []
        with pytest.raises(OrnoError) as failure:
            asyncio.run(_call_with_tape_option(option, bad_path, plan_calls, run_calls))
        assert failure.value.kind == "invalid_options"
        assert failure.value.details is not None
        assert failure.value.details["kind"] == "invalid_options"
        assert plan_calls == []
        assert run_calls == []

    @pytest.mark.parametrize("option", ["record", "replay", "resume"])
    @pytest.mark.parametrize(
        "bad_value",
        [
            pytest.param(123, id="int"),
            pytest.param(True, id="bool"),
            pytest.param(b"tape.ndjson", id="bytes"),
            pytest.param(_BytesPath(), id="bytes-pathlike"),
        ],
    )
    def test_non_path_and_bytes_pathlike_rejected(
        self,
        no_worker: list[tuple[object, ...]],
        option: _TapeOption,
        bad_value: object,
    ) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []
        with pytest.raises(TypeError) as exc_info:
            asyncio.run(
                _call_with_tape_option(option, bad_value, plan_calls, run_calls)
            )
        message = str(exc_info.value)
        assert "unexpected keyword argument" not in message
        assert re.search(rf"{option}.*(str|path)", message, re.IGNORECASE), message
        assert len(plan_calls) == 0
        assert len(run_calls) == 0
        assert len(no_worker) == 0

    @pytest.mark.parametrize(
        "bad_cwd",
        [
            pytest.param(123, id="int"),
            pytest.param(_BytesPath(), id="bytes-pathlike"),
        ],
    )
    def test_invalid_cwd_checked_before_tape_options(
        self,
        no_worker: list[tuple[object, ...]],
        bad_cwd: object,
    ) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(TypeError) as exc_info:
            asyncio.run(
                _bounded(
                    run(
                        plan,
                        callback,
                        cwd=bad_cwd,  # type: ignore[arg-type]
                        replay="a.ndjson",
                        record="b.ndjson",
                    )
                )
            )
        message = str(exc_info.value)
        assert "unexpected keyword argument" not in message
        assert re.search(
            r"(cwd.*(str|path)|expected str|os\.PathLike)", message, re.IGNORECASE
        ), message
        assert len(plan_calls) == 0
        assert len(run_calls) == 0
        assert len(no_worker) == 0


def test_pathlib_path_accepted_for_record_replay_and_resume(
    tmp_path: Path, spy_fixture: tuple[Path, Path]
) -> None:
    script, log = spy_fixture
    tape = tmp_path / "pathlib-run.ndjson"
    combined = tmp_path / "pathlib-combined.ndjson"
    spec = _spy_plan(script, log)

    async def callback(ctx: RunContext) -> str:
        res = await ctx.cmd["spy"]([ctx.env["STEP"]])
        assert res.ok
        return res.stdout.strip()

    recorded = asyncio.run(
        _bounded(run(lambda _: spec, callback, env={"STEP": "one"}, record=tape))
    )
    assert recorded.output == "one"
    assert tape.is_file()
    assert _read_lines(log) == ["one"]

    _truncate(log)
    replayed = asyncio.run(_bounded(run(lambda _: spec, callback, replay=tape)))
    assert replayed.output == "one"
    assert replayed.run_id == recorded.run_id
    assert _read_lines(log) == []

    resumed = asyncio.run(
        _bounded(
            run(
                lambda _: spec,
                callback,
                env={"STEP": "two"},
                resume=tape,
                record=combined,
            )
        )
    )
    assert resumed.output == "two"
    assert resumed.run_id == recorded.run_id
    assert combined.is_file()
    assert _read_lines(log) == ["two"]

    _truncate(log)
    replayed_combined = asyncio.run(
        _bounded(run(lambda _: spec, callback, replay=combined))
    )
    assert replayed_combined.output == "two"
    assert replayed_combined.run_id == recorded.run_id
    assert _read_lines(log) == []


def test_leading_hyphen_relative_filenames_against_real_worker(
    tmp_path: Path, spy_fixture: tuple[Path, Path]
) -> None:
    script, log = spy_fixture
    spec = _spy_plan(script, log)

    async def callback(ctx: RunContext) -> str:
        res = await ctx.cmd["spy"]([ctx.env["TAG"]])
        assert res.ok
        return res.stdout.strip()

    recorded = asyncio.run(
        _bounded(
            run(
                lambda _: spec,
                callback,
                cwd=tmp_path,
                env={"TAG": "first"},
                record="-run.ndjson",
            )
        )
    )
    assert (tmp_path / "-run.ndjson").is_file()
    assert recorded.output == "first"
    assert _read_lines(log) == ["first"]

    _truncate(log)
    replayed = asyncio.run(
        _bounded(run(lambda _: spec, callback, cwd=tmp_path, replay="-run.ndjson"))
    )
    assert replayed.output == "first"
    assert replayed.run_id == recorded.run_id
    assert _read_lines(log) == []

    resumed = asyncio.run(
        _bounded(
            run(
                lambda _: spec,
                callback,
                cwd=tmp_path,
                env={"TAG": "second"},
                resume="-run.ndjson",
                record="-combined.ndjson",
            )
        )
    )
    assert (tmp_path / "-combined.ndjson").is_file()
    assert resumed.output == "second"
    assert resumed.run_id == recorded.run_id
    assert _read_lines(log) == ["second"]

    _truncate(log)
    replayed_combined = asyncio.run(
        _bounded(run(lambda _: spec, callback, cwd=tmp_path, replay="-combined.ndjson"))
    )
    assert replayed_combined.output == "second"
    assert _read_lines(log) == []
