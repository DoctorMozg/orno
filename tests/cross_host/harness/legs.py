"""CLI, Python, and top-level host leg runners for the cross-host matrix."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

import orno
from orno import PlanContext, PlanSpec, RunContext
from harness.matrix import (
    BUDGET_TIMEOUT_SECS,
    CLI_TERM_GRACE_S,
    CLI_TIMEOUT_S,
    PYTHON_TIMEOUT_S,
    WORKFLOW_NAME,
    Host,
    HostRunResult,
    MatrixHarness,
    MatrixOutput,
    parse_cli_run_finished,
    sanitized_env,
)
from harness.node_leg import run_node_leg
from harness.processes import (
    REAP_WAIT_TIMEOUT_S,
    assert_verified_pids_dead,
    cleanup_recorded_spy_processes,
    cleanup_verified_worker_pid,
    file_size,
    kill_group_or_pid,
    read_pid_file,
    read_spy_pid_log,
    write_pid_shim,
)


def run_cli_process(
    args: list[str],
    *,
    cwd: Path,
    timeout_s: float = CLI_TIMEOUT_S,
    spy_pid_log: Path | None = None,
    spy_script: Path | None = None,
) -> tuple[int, str, str]:
    grouped = os.name == "posix"
    pid_log_offset = file_size(spy_pid_log) if spy_pid_log is not None else 0
    proc = subprocess.Popen(
        args,
        cwd=cwd,
        env=sanitized_env(),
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
                for pid, _ in read_spy_pid_log(spy_pid_log, start_offset=pid_log_offset)
            ]
            assert_verified_pids_dead(
                recorded_spy_pids,
                expected_tokens=(str(spy_script),),
            )
        return proc.returncode, stdout, stderr
    except BaseException:
        try:
            if proc.poll() is None:
                if grouped:
                    kill_group_or_pid(proc.pid, proc.pid, signal.SIGTERM)
                else:
                    proc.terminate()
                try:
                    proc.wait(timeout=CLI_TERM_GRACE_S)
                except subprocess.TimeoutExpired:
                    if grouped:
                        kill_group_or_pid(proc.pid, proc.pid, signal.SIGKILL)
                    else:
                        proc.kill()
                    proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
        finally:
            try:
                if spy_pid_log is not None and spy_script is not None:
                    cleanup_recorded_spy_processes(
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


def run_cli_leg(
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
    code, stdout, stderr = run_cli_process(
        args,
        cwd=harness.work_dir,
        spy_pid_log=harness.spy_pid_log,
        spy_script=harness.spy_script,
    )
    assert code == 0, (
        f"CLI command {args} failed with exit {code}.\nstdout:\n{stdout}\nstderr:\n{stderr}"
    )
    run_id, output = parse_cli_run_finished(stdout, stderr)
    return HostRunResult(exit_code=code, run_id=run_id, output=output)


def run_python_leg(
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
    shim = write_pid_shim(harness.work_dir) if grouped else harness.binary
    worker_tokens = (
        (str(harness.binary), str(shim)) if grouped else (str(harness.binary),)
    )
    worker_env = sanitized_env(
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

    pid_log_offset = file_size(harness.spy_pid_log)
    previous_orno_binary = os.environ.get("ORNO_BINARY")
    if grouped:
        os.environ["ORNO_BINARY"] = str(shim)
    try:
        result = asyncio.run(invoke())
        if grouped:
            worker_pid = read_pid_file(pid_file)
            assert worker_pid is not None, (
                f"Python worker PID file was not written: {pid_file}"
            )
            assert_verified_pids_dead(
                [worker_pid],
                expected_tokens=worker_tokens,
            )
            recorded_spy_pids = [
                pid
                for pid, _ in read_spy_pid_log(
                    harness.spy_pid_log, start_offset=pid_log_offset
                )
            ]
            assert_verified_pids_dead(
                recorded_spy_pids,
                expected_tokens=(str(harness.spy_script),),
            )
    except BaseException:
        try:
            cleanup_verified_worker_pid(
                read_pid_file(pid_file),
                expected_tokens=worker_tokens,
                wait_dead=True,
            )
        finally:
            cleanup_recorded_spy_processes(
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


def run_host(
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
        return run_cli_leg(
            harness,
            env=env,
            record=record,
            replay=replay,
            resume=resume,
            explicit_script=cli_explicit_script,
        )
    if host == "python":
        return run_python_leg(
            harness,
            env=env,
            record=record,
            replay=replay,
            resume=resume,
        )
    return run_node_leg(
        harness,
        env=env,
        record=record,
        replay=replay,
        resume=resume,
    )
