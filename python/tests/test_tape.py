"""Tests for public Python SDK tape options (record, replay, resume) and Ready.env."""

import asyncio
import json
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Coroutine, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Literal, TypeVar, cast

import pytest

from orno import (
    JsonValue,
    MiddlewareConfig,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    run,
)
from orno.testing import FakeLlm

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


class TestWorkerRefusals:
    def test_stage1_missing_replay_tape_refuses_before_plan(
        self, tmp_path: Path
    ) -> None:
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(
                _bounded(run(plan, callback, replay=tmp_path / "missing-tape.ndjson"))
            )
        assert failure.value.kind == "tape_io"
        assert failure.value.details == {"kind": "tape_io"}
        assert plan_calls == []
        assert run_calls == []

    def test_stage1_corrupt_replay_tape_refuses_before_plan(
        self, tmp_path: Path
    ) -> None:
        corrupt = tmp_path / "corrupt.ndjson"
        corrupt.write_text("{not valid json\n", encoding="utf-8")
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(_bounded(run(plan, callback, replay=corrupt)))
        assert failure.value.kind == "tape_format"
        assert failure.value.details == {"kind": "tape_format"}
        assert plan_calls == []
        assert run_calls == []

    def test_stage1_existing_record_file_refuses_before_plan(
        self, tmp_path: Path
    ) -> None:
        existing = tmp_path / "existing.ndjson"
        existing.write_text("already exists\n", encoding="utf-8")
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return _budget_plan(ctx)

        def callback(_ctx: RunContext) -> None:
            run_calls.append(1)

        with pytest.raises(OrnoError) as failure:
            asyncio.run(_bounded(run(plan, callback, record=existing)))
        assert failure.value.kind == "tape_io"
        assert failure.value.details == {"kind": "tape_io"}
        assert plan_calls == []
        assert run_calls == []

    def test_stage1_symlink_record_resume_collision_refuses_before_plan(
        self, tmp_path: Path, spy_fixture: tuple[Path, Path]
    ) -> None:
        script, log = spy_fixture
        source = tmp_path / "source.ndjson"
        alias = tmp_path / "alias.ndjson"
        spec = _spy_plan(script, log)

        asyncio.run(_bounded(run(lambda _: spec, lambda _: "ok", record=source)))
        try:
            os.symlink(source, alias)
        except OSError as exc:
            pytest.skip(f"symlinks unavailable: {exc}")

        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(_ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return spec

        def callback(_ctx: RunContext) -> str:
            run_calls.append(1)
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(_bounded(run(plan, callback, resume=source, record=alias)))
        assert failure.value.kind == "invalid_options"
        assert failure.value.details == {"kind": "invalid_options"}
        assert plan_calls == []
        assert run_calls == []

    def test_stage2_workflow_mismatch_refuses_after_plan_before_run(
        self, tmp_path: Path, spy_fixture: tuple[Path, Path]
    ) -> None:
        script, log = spy_fixture
        tape = tmp_path / "wf.ndjson"
        recorded_spec = _spy_plan(script, log, workflow="wf-alpha")
        asyncio.run(_bounded(run(lambda _: recorded_spec, lambda _: "ok", record=tape)))

        mismatched_spec = _spy_plan(script, log, workflow="wf-beta")
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(_ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return mismatched_spec

        def callback(_ctx: RunContext) -> str:
            run_calls.append(1)
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(_bounded(run(plan, callback, replay=tape)))
        assert failure.value.kind == "tape_identity"
        assert failure.value.details == {"kind": "tape_identity"}
        assert plan_calls == [1]
        assert run_calls == []

    def test_stage2_policy_mismatch_refuses_after_plan_before_run(
        self, tmp_path: Path, spy_fixture: tuple[Path, Path]
    ) -> None:
        script, log = spy_fixture
        tape = tmp_path / "policy.ndjson"
        recorded_spec = _spy_plan(script, log, workflow="wf-policy")
        asyncio.run(_bounded(run(lambda _: recorded_spec, lambda _: "ok", record=tape)))

        mismatched_spec = _spy_plan(
            script, log, workflow="wf-policy", middleware={"pii": {}}
        )
        plan_calls: list[int] = []
        run_calls: list[int] = []

        def plan(_ctx: PlanContext) -> PlanSpec:
            plan_calls.append(1)
            return mismatched_spec

        def callback(_ctx: RunContext) -> str:
            run_calls.append(1)
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(_bounded(run(plan, callback, replay=tape)))
        assert failure.value.kind == "tape_identity"
        assert failure.value.details == {"kind": "tape_identity"}
        assert plan_calls == [1]
        assert run_calls == []


def test_ready_env_binds_during_strict_replay_and_resume_keeps_live_env(
    tmp_path: Path, spy_fixture: tuple[Path, Path]
) -> None:
    script, log = spy_fixture
    tape = tmp_path / "env-recorded.ndjson"
    combined = tmp_path / "env-resumed.ndjson"
    spec = _spy_plan(script, log)
    recorded_env = {"STAGE": "prod", "COUNT": "3"}

    async def execute(ctx: RunContext) -> dict[str, str]:
        res = await ctx.cmd["spy"]([ctx.env["STAGE"], ctx.env["COUNT"]])
        assert res.ok
        return {
            "stage": ctx.env["STAGE"],
            "count": ctx.env["COUNT"],
            "stdout": res.stdout.strip(),
        }

    recorded = asyncio.run(
        _bounded(run(lambda _: spec, execute, env=recorded_env, record=tape))
    )
    assert recorded.output == {"stage": "prod", "count": "3", "stdout": "prod:3"}
    assert _read_lines(log) == ["prod:3"]
    tape_bytes = tape.read_bytes()

    for replay_env in (None, {"STAGE": "wrong", "EXTRA": "ignored"}):
        _truncate(log)
        seen_plan_envs: list[Mapping[str, str]] = []
        seen_run_envs: list[Mapping[str, str]] = []
        seen_run_ids: list[str] = []

        def plan(ctx: PlanContext) -> PlanSpec:
            seen_plan_envs.append(ctx.env)
            assert isinstance(ctx.env, MappingProxyType)
            assert ctx.run.id == recorded.run_id
            return spec

        async def callback(ctx: RunContext) -> dict[str, str]:
            seen_run_envs.append(ctx.env)
            seen_run_ids.append(ctx.run.id)
            assert isinstance(ctx.env, MappingProxyType)
            return await execute(ctx)

        replayed = asyncio.run(
            _bounded(run(plan, callback, env=replay_env, replay=tape))
        )
        assert seen_plan_envs == [recorded_env]
        assert seen_run_envs == [recorded_env]
        assert seen_run_ids == [recorded.run_id]
        assert replayed.run_id == recorded.run_id
        assert replayed.output == recorded.output
        assert _read_lines(log) == []
        assert tape.read_bytes() == tape_bytes

    # Resume keeps the caller's live options.env in both PlanContext and RunContext.
    _truncate(log)
    live_resume_env = {"STAGE": "staging", "COUNT": "4"}
    resume_plan_envs: list[Mapping[str, str]] = []
    resume_run_envs: list[Mapping[str, str]] = []

    def resume_plan(ctx: PlanContext) -> PlanSpec:
        resume_plan_envs.append(ctx.env)
        assert isinstance(ctx.env, MappingProxyType)
        return spec

    async def resume_callback(ctx: RunContext) -> dict[str, str]:
        resume_run_envs.append(ctx.env)
        assert isinstance(ctx.env, MappingProxyType)
        return await execute(ctx)

    resumed = asyncio.run(
        _bounded(
            run(
                resume_plan,
                resume_callback,
                env=live_resume_env,
                resume=tape,
                record=combined,
            )
        )
    )
    assert resume_plan_envs == [live_resume_env]
    assert resume_run_envs == [live_resume_env]
    assert resumed.output == {
        "stage": "staging",
        "count": "4",
        "stdout": "staging:4",
    }
    assert resumed.run_id == recorded.run_id
    assert _read_lines(log) == ["staging:4"]
    assert tape.read_bytes() == tape_bytes

    # Strict replay binds an empty recorded Ready.env ({}) rather than falling
    # back to the caller's live env via truthiness.
    empty_env_tape = tmp_path / "env-empty.ndjson"

    async def execute_empty(ctx: RunContext) -> str:
        res = await ctx.cmd["spy"](["empty-env"])
        assert res.ok
        return res.stdout.strip()

    _truncate(log)
    recorded_empty = asyncio.run(
        _bounded(run(lambda _: spec, execute_empty, env={}, record=empty_env_tape))
    )
    assert recorded_empty.output == "empty-env"
    assert _read_lines(log) == ["empty-env"]

    _truncate(log)
    empty_plan_envs: list[Mapping[str, str]] = []
    empty_run_envs: list[Mapping[str, str]] = []

    def empty_plan(ctx: PlanContext) -> PlanSpec:
        empty_plan_envs.append(ctx.env)
        assert isinstance(ctx.env, MappingProxyType)
        assert ctx.run.id == recorded_empty.run_id
        return spec

    async def empty_callback(ctx: RunContext) -> str:
        empty_run_envs.append(ctx.env)
        assert isinstance(ctx.env, MappingProxyType)
        return await execute_empty(ctx)

    replayed_empty = asyncio.run(
        _bounded(
            run(
                empty_plan,
                empty_callback,
                env={"EXTRA": "ignored"},
                replay=empty_env_tape,
            )
        )
    )
    assert empty_plan_envs == [{}]
    assert empty_run_envs == [{}]
    assert replayed_empty.run_id == recorded_empty.run_id
    assert replayed_empty.output == "empty-env"
    assert _read_lines(log) == []


def test_offline_strict_replay_of_callback_tools(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    tape = tmp_path / "callback-tools.ndjson"
    record_invocations: list[dict[str, JsonValue]] = []

    async def record_lookup(args: dict[str, JsonValue]) -> JsonValue:
        record_invocations.append(args)
        return {"name": "ada", "role": "maintainer"}

    async def ask(ctx: RunContext) -> str:
        reply = await ctx.agent["helper"]("Who is ada?")
        return reply.text

    async def record_phase() -> tuple[PlanSpec, RunResult[str]]:
        async with FakeLlm() as fake:
            fake.reply(tool_calls=[{"name": "callback_lookup", "input": {"q": "ada"}}])
            fake.reply(text="done")
            plan = _callback_tool_plan(fake.base_url)
            result = await _bounded(
                run(
                    lambda _: plan,
                    ask,
                    cwd=tmp_path,
                    tools={"lookup": record_lookup},
                    record=tape,
                )
            )
            return plan, result

    spec, recorded = asyncio.run(record_phase())
    assert recorded.output == "done"
    assert record_invocations == [{"q": "ada"}]

    # 1. Omitted tools=None succeeds completely offline (FakeLlm is already closed).
    replayed_omitted = asyncio.run(
        _bounded(run(lambda _: spec, ask, cwd=tmp_path, replay=tape))
    )
    assert replayed_omitted.output == "done"
    assert replayed_omitted.run_id == recorded.run_id

    # 2. Explicit empty tools={} preserves normal callback_tools validation failure.
    empty_run_calls: list[int] = []

    async def never_runs(ctx: RunContext) -> str:
        empty_run_calls.append(1)
        return await ask(ctx)

    with pytest.raises(ValueError, match="lookup"):
        asyncio.run(
            _bounded(
                run(lambda _: spec, never_runs, cwd=tmp_path, tools={}, replay=tape)
            )
        )
    assert empty_run_calls == []

    # 3. Explicit spy handler passes validation and is never invoked during replay.
    spy_invocations: list[dict[str, JsonValue]] = []

    async def spy_lookup(args: dict[str, JsonValue]) -> JsonValue:
        spy_invocations.append(args)
        return "should not run"

    replayed_spy = asyncio.run(
        _bounded(
            run(
                lambda _: spec,
                ask,
                cwd=tmp_path,
                tools={"lookup": spy_lookup},
                replay=tape,
            )
        )
    )
    assert replayed_spy.output == "done"
    assert replayed_spy.run_id == recorded.run_id
    assert spy_invocations == []


def test_host_cancellation_during_recording_writes_replayable_interrupted_tape(
    tmp_path: Path, spy_fixture: tuple[Path, Path]
) -> None:
    spy_script, spy_log = spy_fixture
    slow_script = tmp_path / "slow.py"
    slow_script.write_text(SLOW_SCRIPT, encoding="utf-8")
    slow_pid_file = tmp_path / "slow.pid"
    tape = tmp_path / "cancelled.ndjson"

    spec: PlanSpec = {
        "workflow": "tape_cancel_v1",
        "budget": {"max_agent_calls": 1, "timeout_secs": 60},
        "commands": {
            "spy": {"argv": [sys.executable, str(spy_script), str(spy_log)]},
            "slow": {
                "argv": [
                    sys.executable,
                    str(slow_script),
                    str(slow_pid_file),
                    "60",
                ]
            },
        },
    }

    slow_identity: tuple[int, int] | None = None
    slow_exited = False

    async def record_and_cancel() -> None:
        nonlocal slow_identity, slow_exited

        async def callback(ctx: RunContext) -> str:
            first = await ctx.cmd["spy"](["before-cancel"])
            assert first.ok
            second = await ctx.cmd["slow"]()
            return second.stdout

        task = asyncio.create_task(
            run(lambda _: spec, callback, cwd=tmp_path, record=tape)
        )
        try:
            deadline = time.monotonic() + 10.0
            while True:
                slow_identity = _read_pid_pgid(slow_pid_file)
                if slow_identity is not None:
                    break
                if task.done():
                    await asyncio.wait_for(task, timeout=RUN_TIMEOUT_SECS)
                    pytest.fail("recording finished before slow command became ready")
                if time.monotonic() >= deadline:
                    pytest.fail("slow command did not write its PID marker in time")
                await asyncio.sleep(0.02)

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, timeout=RUN_TIMEOUT_SECS)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.wait_for(
                    asyncio.gather(task, return_exceptions=True),
                    timeout=RUN_TIMEOUT_SECS,
                )

        assert slow_identity is not None
        slow_pid, slow_pgid = slow_identity
        exit_deadline = time.monotonic() + 5.0
        while True:
            try:
                os.kill(slow_pid, 0)
            except ProcessLookupError:
                slow_exited = True
                break
            if time.monotonic() >= exit_deadline:
                pytest.fail(
                    f"slow spy child (pid={slow_pid}, pgid={slow_pgid}) "
                    "still alive after host cancellation"
                )
            await asyncio.sleep(0.05)

    try:
        asyncio.run(record_and_cancel())

        assert slow_exited
        assert tape.is_file()
        raw_lines = _read_lines(tape)
        assert raw_lines, "interrupted recording must not be empty"
        parsed: list[dict[str, JsonValue]] = [
            cast(dict[str, JsonValue], json.loads(line)) for line in raw_lines
        ]
        header = parsed[0]
        assert header["type"] == "header"
        assert header["format_version"] == 2
        assert header["host"] == "python"
        assert any(
            line.get("type") == "interrupted"
            and line.get("stage") == "during_script"
            and line.get("run_started") is True
            for line in parsed
        ), parsed

        # Strict replay reproduces the settled prefix and recorded interruption offline.
        _truncate(spy_log)
        slow_pid_file.unlink(missing_ok=True)
        slow_identity = None
        slow_exited = False
        replayed_first: list[str] = []

        async def replay_callback(ctx: RunContext) -> str:
            first = await ctx.cmd["spy"](["before-cancel"])
            assert first.ok
            replayed_first.append(first.stdout.strip())
            second = await ctx.cmd["slow"]()
            return second.stdout

        with pytest.raises(OrnoError, match="interrupted"):
            asyncio.run(
                _bounded(
                    run(lambda _: spec, replay_callback, cwd=tmp_path, replay=tape)
                )
            )
        assert replayed_first == ["before-cancel"]
        assert _read_lines(spy_log) == []
        assert not slow_pid_file.exists()
    finally:
        if not slow_exited:
            identity = slow_identity or _read_pid_pgid(slow_pid_file)
            if identity is not None:
                _force_kill_process_group(identity[0], identity[1], str(slow_script))
