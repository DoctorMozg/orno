import os
import subprocess
import sys

from pathlib import Path

import pytest

from orno import _cli


@pytest.mark.skipif(os.name != "nt", reason="Windows console shim")
def test_windows_keyboard_interrupt_waits_for_worker(
    monkeypatch: pytest.MonkeyPatch, required_native_worker: Path
) -> None:
    popen = subprocess.Popen
    children: list[subprocess.Popen[bytes]] = []

    def launch(argv: list[str]) -> subprocess.Popen[bytes]:
        child = popen(argv)
        children.append(child)
        wait = child.wait
        interrupted = False

        def wait_once(timeout: float | None = None) -> int:
            nonlocal interrupted
            if not interrupted:
                interrupted = True
                raise KeyboardInterrupt
            return wait(timeout=10 if timeout is None else timeout)

        monkeypatch.setattr(child, "wait", wait_once)
        return child

    version = subprocess.run(
        [required_native_worker, "--version"],
        capture_output=True,
        check=True,
        timeout=10,
    )
    monkeypatch.setattr(subprocess, "Popen", launch)
    cases = [
        ([str(required_native_worker), "--version"], version.returncode),
        ([sys.executable, "-c", "import sys; sys.exit(130)"], 130),
    ]
    for argv, expected in cases:
        monkeypatch.setenv("ORNO_BINARY", argv[0])
        monkeypatch.setattr(sys, "argv", argv)
        try:
            assert _cli.main() == expected
            assert children[-1].returncode == expected
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)
