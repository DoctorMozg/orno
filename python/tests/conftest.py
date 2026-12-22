import os
import sys
from collections.abc import Callable
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def native_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    if os.environ.get("ORNO_BINARY"):
        return
    name = "orno.exe" if os.name == "nt" else "orno"
    binary = Path(__file__).resolve().parents[2] / "target" / "debug" / name
    if binary.is_file():
        monkeypatch.setenv("ORNO_BINARY", str(binary))


@pytest.fixture
def required_native_worker() -> Path:
    configured = os.environ.get("ORNO_BINARY")
    if not configured:
        pytest.fail("ORNO_BINARY must point to the native Windows worker")
    binary = Path(configured).resolve()
    assert binary.is_file(), f"Native Windows worker is missing: {binary}"
    return binary


@pytest.fixture
def stub_worker(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Callable[[str], Path]:
    """Install Python source as the ORNO_BINARY worker; returns the dir it may write to."""

    def install(source: str) -> Path:
        script = tmp_path / "stub-worker"
        script.write_text(f"#!{sys.executable}\n{source}")
        script.chmod(0o700)
        monkeypatch.setenv("ORNO_BINARY", str(script))
        return tmp_path

    return install
