"""Tests for worker tape refusals, Ready.env replay/resume binding, and cancellation."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType
from typing import cast

import pytest

from orno import (
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    run,
)
from orno.testing import FakeLlm
from test_tape import (
    RUN_TIMEOUT_SECS,
    SLOW_SCRIPT,
    _bounded,
    _budget_plan,
    _callback_tool_plan,
    _force_kill_process_group,
    _read_lines,
    _read_pid_pgid,
    _spy_plan,
    _truncate,
    spy_fixture as spy_fixture,
)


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
