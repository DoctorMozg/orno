"""Process tracking, cmdline verification, subreaper reaping, and cleanup helpers."""

from __future__ import annotations

import ctypes
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

REAP_WAIT_TIMEOUT_S = 5.0
PS_TIMEOUT_S = 2.0
_PR_SET_CHILD_SUBREAPER = 36


def write_pid_shim(work_dir: Path, name: str = "orno-pid-shim.sh") -> Path:
    shim = work_dir / name
    shim.write_text(
        '#!/bin/sh\necho $$ > "$ORNO_MATRIX_PID_FILE"\n'
        'exec "$ORNO_MATRIX_REAL_BINARY" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o700)
    return shim


def read_pid_file(path: Path) -> int | None:
    if not path.is_file():
        return None
    raw = path.read_text(encoding="utf-8")
    if not raw.endswith("\n"):
        return None
    stripped = raw.strip()
    if not stripped.isdigit():
        return None
    return int(stripped)


def read_spy_marker(path: Path) -> tuple[int, int] | None:
    if not path.is_file():
        return None
    raw = path.read_text(encoding="utf-8")
    if not raw.endswith("\n"):
        return None
    parts = raw.strip().split()
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        return None
    return int(parts[0]), int(parts[1])


def spy_pid_log_for(path: Path) -> Path:
    return path.with_suffix(".pids")


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def read_spy_pid_log(path: Path, *, start_offset: int = 0) -> list[tuple[int, int]]:
    if not path.is_file():
        return []
    size = file_size(path)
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


def probe_cmdline(pid: int, expected_tokens: tuple[str, ...]) -> bool | None:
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


def cmdline_matches(pid: int, expected_tokens: tuple[str, ...]) -> bool:
    return probe_cmdline(pid, expected_tokens) is True


def kill_group_or_pid(pgid: int, pid: int, sig: int) -> None:
    if os.name == "posix":
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            pass
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass


def kill_verified_group_or_pid(
    pgid: int,
    pid: int,
    sig: int,
    *,
    expected_tokens: tuple[str, ...],
) -> bool:
    if pid <= 0 or pid == os.getpid():
        return False
    if not cmdline_matches(pid, expected_tokens):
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


def is_pid_dead(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def is_verified_pid_alive(pid: int, *, expected_tokens: tuple[str, ...]) -> bool:
    if is_pid_dead(pid):
        return False
    return probe_cmdline(pid, expected_tokens) is not False


def assert_pid_dead(pid: int, *, timeout_s: float = REAP_WAIT_TIMEOUT_S) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if is_pid_dead(pid):
            return
        time.sleep(0.02)
    raise AssertionError(f"PID {pid} is still alive after {timeout_s:.1f}s")


def assert_verified_pids_dead(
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
            if is_verified_pid_alive(pid, expected_tokens=expected_tokens)
        ]
        if not remaining:
            return
        time.sleep(0.02)
    raise AssertionError(
        f"Verified PID(s) {remaining} still alive after {timeout_s:.1f}s "
        f"(tokens={expected_tokens!r})"
    )


def cleanup_verified_worker_pid(
    worker_pid: int | None,
    *,
    expected_tokens: tuple[str, ...],
    wait_dead: bool = True,
) -> bool:
    if worker_pid is None:
        return False
    signaled = kill_verified_group_or_pid(
        worker_pid,
        worker_pid,
        signal.SIGKILL,
        expected_tokens=expected_tokens,
    )
    if signaled and wait_dead:
        assert_verified_pids_dead([worker_pid], expected_tokens=expected_tokens)
    return signaled


def cleanup_recorded_spy_processes(
    spy_pid_log: Path,
    *,
    spy_script: Path,
    start_offset: int = 0,
    wait_dead: bool = True,
) -> list[int]:
    entries = read_spy_pid_log(spy_pid_log, start_offset=start_offset)
    tokens = (str(spy_script),)
    signaled: list[int] = []
    seen: set[int] = set()
    for spy_pid, spy_pgid in entries:
        if spy_pid in seen:
            continue
        seen.add(spy_pid)
        if kill_verified_group_or_pid(
            spy_pgid,
            spy_pid,
            signal.SIGKILL,
            expected_tokens=tokens,
        ):
            signaled.append(spy_pid)
    if wait_dead and signaled:
        assert_verified_pids_dead(signaled, expected_tokens=tokens)
    return signaled


def enable_linux_subreaper() -> None:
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


def reap_subreaper_descendants(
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


def cleanup_detached_forced_descendants(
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
    node_pid = read_pid_file(node_pid_file)
    if node_pid is not None and kill_verified_group_or_pid(
        node_pid,
        node_pid,
        signal.SIGKILL,
        expected_tokens=node_tokens,
    ):
        signaled_node.append(node_pid)

    signaled_worker: list[int] = []
    worker_pid = read_pid_file(worker_pid_file)
    if worker_pid is not None and kill_verified_group_or_pid(
        worker_pid,
        worker_pid,
        signal.SIGKILL,
        expected_tokens=worker_tokens,
    ):
        signaled_worker.append(worker_pid)

    spy_targets: dict[int, int] = {}
    spy_info = read_spy_marker(spy_marker_file)
    if spy_info is not None:
        spy_targets[spy_info[0]] = spy_info[1]
    for recorded_pid, recorded_pgid in read_spy_pid_log(spy_pid_log):
        spy_targets.setdefault(recorded_pid, recorded_pgid)

    signaled_spies: list[int] = []
    for target_pid, target_pgid in spy_targets.items():
        if kill_verified_group_or_pid(
            target_pgid,
            target_pid,
            signal.SIGKILL,
            expected_tokens=spy_tokens,
        ):
            signaled_spies.append(target_pid)

    if signaled_node:
        assert_verified_pids_dead(signaled_node, expected_tokens=node_tokens)
    if signaled_worker:
        assert_verified_pids_dead(signaled_worker, expected_tokens=worker_tokens)
    if signaled_spies:
        assert_verified_pids_dead(signaled_spies, expected_tokens=spy_tokens)
