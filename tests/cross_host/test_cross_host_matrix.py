"""Cross-host replay and resume matrix across CLI, Python, and Node hosts."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import Literal

import pytest

from harness.legs import run_cli_leg, run_cli_process, run_host
from harness.matrix import (
    HOSTS,
    NODE_DRIVER,
    RECORDED_ENV,
    REPO_ROOT,
    RESUMED_ENV,
    SLOW_SPY_SOURCE,
    SPY_SOURCE,
    WRONG_ENV,
    Host,
    MatrixHarness,
    MatrixOutput,
    build_pipeline_js,
    read_tape_header,
    resolve_binary,
    resolve_node,
    sanitized_env,
)
from harness.node_leg import run_subreaper_watchdog_helper
from harness.processes import (
    REAP_WAIT_TIMEOUT_S,
    cleanup_detached_forced_descendants,
    kill_group_or_pid,
    spy_pid_log_for,
)


@pytest.fixture
def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> MatrixHarness:
    binary = resolve_binary()
    node_exe = resolve_node()
    monkeypatch.setenv("ORNO_BINARY", str(binary))

    spy_script = tmp_path / "spy.py"
    spy_script.write_text(SPY_SOURCE, encoding="utf-8")
    effect_log = tmp_path / "effects.log"
    effect_log.write_bytes(b"")
    pipeline_js = tmp_path / "pipeline.js"
    pipeline_js.write_text(
        build_pipeline_js(sys.executable, spy_script, effect_log),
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
    recorded = run_host(
        source,
        harness,
        env=RECORDED_ENV,
        record=source_tape,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]
    assert recorded.output == expected_output

    source_header = read_tape_header(source_tape)
    assert source_header["host"] == source
    assert source_header["env"] == RECORDED_ENV
    assert source_header["run_id"] == recorded.run_id

    harness.reset_effects()
    source_snapshot = source_tape.read_bytes()

    replayed = run_host(
        target,
        harness,
        env=None if target == "cli" else WRONG_ENV,
        replay=source_tape,
        cli_explicit_script=(source != "cli"),
    )
    assert replayed.exit_code == 0
    assert harness.read_effects() == []
    assert replayed.output == expected_output
    assert replayed.run_id == recorded.run_id
    if target in ("python", "node"):
        assert replayed.plan_env == RECORDED_ENV
        assert replayed.run_env == RECORDED_ENV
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
    recorded = run_host(
        source,
        harness,
        env=RECORDED_ENV,
        record=source_tape,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]
    assert recorded.output == expected_recorded

    harness.reset_effects()
    source_snapshot = source_tape.read_bytes()

    resumed = run_host(
        target,
        harness,
        env=RESUMED_ENV,
        resume=source_tape,
        record=combined_tape,
    )
    assert resumed.exit_code == 0
    assert harness.read_effects() == ["b:two-changed", "c:three"]
    assert resumed.output == expected_resumed
    assert resumed.run_id == recorded.run_id
    assert source_tape.read_bytes() == source_snapshot

    combined_header = read_tape_header(combined_tape)
    assert combined_header["host"] == target
    assert combined_header["env"] == RESUMED_ENV
    assert combined_header["run_id"] == recorded.run_id

    harness.reset_effects()
    combined_snapshot = combined_tape.read_bytes()

    replayed_combined = run_host(
        target,
        harness,
        env=None if target == "cli" else WRONG_ENV,
        replay=combined_tape,
        cli_explicit_script=(target != "cli"),
    )
    assert replayed_combined.exit_code == 0
    assert harness.read_effects() == []
    assert replayed_combined.output == expected_resumed
    assert replayed_combined.run_id == recorded.run_id
    if target in ("python", "node"):
        assert replayed_combined.plan_env == RESUMED_ENV
        assert replayed_combined.run_env == RESUMED_ENV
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
    recorded = run_host(
        sdk_host,
        harness,
        env=RECORDED_ENV,
        record=tape_path,
    )
    assert recorded.exit_code == 0
    assert harness.read_effects() == ["a:one", "b:two", "c:three"]

    harness.reset_effects()
    tape_snapshot = tape_path.read_bytes()

    code, stdout, stderr = run_cli_process(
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

    replayed = run_cli_leg(harness, replay=tape_path, explicit_script=True)
    assert replayed.exit_code == 0
    assert harness.read_effects() == []
    assert replayed.output == expected_output
    assert replayed.run_id == recorded.run_id
    assert tape_path.read_bytes() == tape_snapshot


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups required")
def test_node_watchdog_forced_cleanup_reaps_worker_and_grouped_spy_child(
    harness: MatrixHarness,
) -> None:
    slow_spy = harness.work_dir / "slow_spy.py"
    slow_spy.write_text(SLOW_SPY_SOURCE, encoding="utf-8")
    node_pid_file = harness.work_dir / "forced-node.pid"
    worker_pid_file = harness.work_dir / "forced-worker.pid"
    spy_marker_file = harness.work_dir / "forced-spy.marker"
    spy_pid_log = spy_pid_log_for(spy_marker_file)

    helper_payload = {
        "binary": str(harness.binary),
        "node_exe": harness.node_exe,
        "work_dir": str(harness.work_dir),
        "slow_spy": str(slow_spy),
        "node_pid_file": str(node_pid_file),
        "worker_pid_file": str(worker_pid_file),
        "spy_marker_file": str(spy_marker_file),
    }
    cross_host_dir = str(Path(__file__).resolve().parent)
    python_src = str(REPO_ROOT / "python" / "src")
    path_parts = [cross_host_dir, str(REPO_ROOT), python_src]
    existing_pythonpath = os.environ.get("PYTHONPATH", "")
    if existing_pythonpath:
        path_parts.append(existing_pythonpath)
    helper_pythonpath = os.pathsep.join(path_parts)
    helper_env = sanitized_env({"PYTHONPATH": helper_pythonpath})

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
    node_tokens = (str(NODE_DRIVER),)
    worker_tokens = (str(harness.binary), str(harness.work_dir / "orno-pid-shim.sh"))
    spy_tokens = (str(slow_spy),)

    try:
        helper_stdout, helper_stderr = helper_proc.communicate(timeout=35.0)
        helper_returncode = helper_proc.returncode
    finally:
        try:
            if helper_proc.poll() is None:
                kill_group_or_pid(helper_proc.pid, helper_proc.pid, signal.SIGKILL)
                helper_proc.wait(timeout=REAP_WAIT_TIMEOUT_S)
        finally:
            if helper_proc.stdout is not None:
                helper_proc.stdout.close()
            if helper_proc.stderr is not None:
                helper_proc.stderr.close()
            if helper_returncode != 0:
                cleanup_detached_forced_descendants(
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
    raise SystemExit(run_subreaper_watchdog_helper(sys.argv[2]))
