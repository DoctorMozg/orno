"""Node SDK subprocess leg runner and subreaper watchdog helper."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path

from harness.matrix import (
    BUDGET_TIMEOUT_SECS,
    FORCED_INNER_TIMEOUT_MS,
    FORCED_OUTER_TIMEOUT_S,
    MARKER_WAIT_TIMEOUT_S,
    NODE_DRIVER,
    NODE_INNER_TIMEOUT_MS,
    NODE_OUTER_TIMEOUT_S,
    RECORDED_ENV,
    WORKFLOW_NAME,
    HostRunResult,
    MatrixHarness,
    NodeProcessOutcome,
    parse_matrix_output,
    parse_string_dict,
    sanitized_env,
)
from harness.processes import (
    REAP_WAIT_TIMEOUT_S,
    assert_pid_dead,
    assert_verified_pids_dead,
    cleanup_recorded_spy_processes,
    cleanup_verified_worker_pid,
    enable_linux_subreaper,
    file_size,
    is_pid_dead,
    kill_group_or_pid,
    kill_verified_group_or_pid,
    read_pid_file,
    read_spy_marker,
    read_spy_pid_log,
    reap_subreaper_descendants,
    spy_pid_log_for,
    write_pid_shim,
)


def run_node_process(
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
    spy_pid_log = spy_pid_log_for(effect_log)
    pid_log_offset = file_size(spy_pid_log)
    grouped = os.name == "posix"
    shim = write_pid_shim(work_dir) if grouped else binary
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

    proc_env = sanitized_env(
        {
            "ORNO_BINARY": str(shim),
            "ORNO_MATRIX_REAL_BINARY": str(binary),
            "ORNO_MATRIX_PID_FILE": str(pid_file),
        }
    )

    node_proc = subprocess.Popen(
        [node_exe, str(NODE_DRIVER), json.dumps(config)],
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
                kill_group_or_pid(node_proc.pid, node_proc.pid, signal.SIGKILL)
            else:
                node_proc.kill()

            worker_pid = read_pid_file(pid_file)
            if worker_pid is not None and kill_verified_group_or_pid(
                worker_pid,
                worker_pid,
                signal.SIGKILL,
                expected_tokens=worker_tokens,
            ):
                signaled_worker.append(worker_pid)

            spy_targets: dict[int, int] = {}
            if spy_marker_file is not None:
                spy_info = read_spy_marker(spy_marker_file)
                if spy_info is not None:
                    spy_pid, spy_pgid = spy_info
                    spy_targets[spy_pid] = spy_pgid
            for recorded_pid, recorded_pgid in read_spy_pid_log(
                spy_pid_log, start_offset=pid_log_offset
            ):
                spy_targets.setdefault(recorded_pid, recorded_pgid)
                if spy_pid is None:
                    spy_pid, spy_pgid = recorded_pid, recorded_pgid

            for target_pid, target_pgid in spy_targets.items():
                if kill_verified_group_or_pid(
                    target_pgid,
                    target_pid,
                    signal.SIGKILL,
                    expected_tokens=spy_tokens,
                ):
                    signaled_spies.append(target_pid)

            node_proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
            if not wait_for_markers:
                if signaled_worker:
                    assert_verified_pids_dead(
                        signaled_worker, expected_tokens=worker_tokens
                    )
                if signaled_spies:
                    assert_verified_pids_dead(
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
                worker_pid = read_pid_file(pid_file)
                spy_info = read_spy_marker(spy_marker_file)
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
                cleanup_verified_worker_pid(
                    read_pid_file(pid_file),
                    expected_tokens=worker_tokens,
                    wait_dead=True,
                )
            finally:
                cleanup_recorded_spy_processes(
                    spy_pid_log,
                    spy_script=spy_script,
                    start_offset=pid_log_offset,
                    wait_dead=True,
                )
        raise

    if worker_pid is None:
        worker_pid = read_pid_file(pid_file)
    if spy_marker_file is not None and spy_pid is None:
        spy_info = read_spy_marker(spy_marker_file)
        if spy_info is not None:
            spy_pid, spy_pgid = spy_info

    observed_spy_pids: list[int] = []
    if spy_pid is not None:
        observed_spy_pids.append(spy_pid)
    for recorded_pid, recorded_pgid in read_spy_pid_log(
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


def run_node_leg(
    harness: MatrixHarness,
    *,
    env: Mapping[str, str] | None = None,
    record: Path | None = None,
    replay: Path | None = None,
    resume: Path | None = None,
) -> HostRunResult:
    pid_log_offset = file_size(harness.spy_pid_log)
    worker_tokens = (
        str(harness.binary),
        str(harness.work_dir / "orno-pid-shim.sh"),
    )
    outcome = run_node_process(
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
            assert_verified_pids_dead(
                [outcome.worker_pid],
                expected_tokens=worker_tokens,
            )
        if outcome.spy_pids and os.name == "posix":
            assert_verified_pids_dead(
                list(outcome.spy_pids),
                expected_tokens=(str(harness.spy_script),),
            )
    except BaseException:
        try:
            cleanup_verified_worker_pid(
                outcome.worker_pid,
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
    output = parse_matrix_output(payload.get("output"))
    plan_env = parse_string_dict(payload.get("plan_env"))
    run_env = parse_string_dict(payload.get("run_env"))
    return HostRunResult(
        exit_code=0,
        run_id=run_id,
        output=output,
        plan_env=plan_env,
        run_env=run_env,
    )


def run_subreaper_watchdog_helper(raw_config: str) -> int:
    enable_linux_subreaper()
    payload: object = json.loads(raw_config)
    assert isinstance(payload, dict)
    binary = Path(str(payload["binary"]))
    node_exe = str(payload["node_exe"])
    work_dir = Path(str(payload["work_dir"]))
    slow_spy = Path(str(payload["slow_spy"]))
    node_pid_file = Path(str(payload["node_pid_file"]))
    worker_pid_file = Path(str(payload["worker_pid_file"]))
    spy_marker_file = Path(str(payload["spy_marker_file"]))

    outcome = run_node_process(
        binary=binary,
        node_exe=node_exe,
        work_dir=work_dir,
        spy_script=slow_spy,
        effect_log=spy_marker_file,
        env=RECORDED_ENV,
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

    reaped_pids = reap_subreaper_descendants({outcome.worker_pid, outcome.spy_pid})
    assert_pid_dead(outcome.worker_pid)
    assert_pid_dead(outcome.spy_pid)

    report = {
        "fallback_triggered": outcome.fallback_triggered,
        "worker_pid": outcome.worker_pid,
        "spy_pid": outcome.spy_pid,
        "spy_pgid": outcome.spy_pgid,
        "reaped_pids": reaped_pids,
        "worker_dead": is_pid_dead(outcome.worker_pid),
        "spy_dead": is_pid_dead(outcome.spy_pid),
    }
    sys.stdout.write(json.dumps(report) + "\n")
    sys.stdout.flush()
    return 0
