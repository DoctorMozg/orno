import os
import stat
from pathlib import Path

import pytest

from orno import _binary

NAME = "orno.exe" if os.name == "nt" else "orno"


def write_executable(directory: Path, content: bytes) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / NAME
    path.write_bytes(content)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path.resolve()


@pytest.fixture
def scripts_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate lookup from the developer's environment: no override, no bundled binary."""
    monkeypatch.delenv("ORNO_BINARY", raising=False)
    monkeypatch.setattr(_binary, "_BUNDLED", tmp_path / "missing" / NAME)
    scripts = (tmp_path / "venv-scripts").resolve()
    monkeypatch.setattr(_binary, "_own_scripts_dirs", lambda: {scripts})
    monkeypatch.setenv("PATH", "")
    return scripts


def set_path(monkeypatch: pytest.MonkeyPatch, *entries: Path) -> None:
    monkeypatch.setenv("PATH", os.pathsep.join(str(entry) for entry in entries))


class TestBinaryPath:
    def test_override_wins_over_path(
        self, scripts_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        on_path = write_executable(tmp_path / "bin", b"\x7fELF native")
        set_path(monkeypatch, on_path.parent)
        monkeypatch.setenv("ORNO_BINARY", str(tmp_path / "custom"))
        assert _binary.binary_path() == (tmp_path / "custom").resolve()

    def test_bundled_binary_wins_over_path(
        self, scripts_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        bundled = write_executable(tmp_path / "_bin", b"\x7fELF bundled")
        monkeypatch.setattr(_binary, "_BUNDLED", bundled)
        set_path(monkeypatch, write_executable(tmp_path / "bin", b"\x7fELF").parent)
        assert _binary.binary_path() == bundled

    def test_falls_back_to_native_binary_on_path(
        self, scripts_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        native = write_executable(tmp_path / "cargo-bin", b"\x7fELF native")
        set_path(monkeypatch, tmp_path / "empty", native.parent)
        assert _binary.binary_path() == native

    def test_skips_shim_in_own_scripts_directory(
        self, scripts_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write_executable(scripts_dir, b"#!/usr/bin/python\nimport sys\n")
        native = write_executable(tmp_path / "cargo-bin", b"\x7fELF native")
        set_path(monkeypatch, scripts_dir, native.parent)
        assert _binary.binary_path() == native

    @pytest.mark.parametrize(
        "shim",
        [
            b"#!/other/venv/bin/python\nfrom orno._cli import main\n",
            b"MZ launcher"
            + b"\0" * 20000
            + b"PK__main__.py from orno._cli import main",
        ],
        ids=["posix-script", "windows-launcher"],
    )
    def test_skips_sdk_shim_from_another_environment(
        self,
        scripts_dir: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        shim: bytes,
    ) -> None:
        write_executable(tmp_path / "other-venv", shim)
        native = write_executable(tmp_path / "cargo-bin", b"\x7fELF native")
        set_path(monkeypatch, tmp_path / "other-venv", native.parent)
        assert _binary.binary_path() == native

    def test_reports_every_install_route_when_nothing_is_found(
        self, scripts_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write_executable(
            scripts_dir, b"#!/usr/bin/python\nfrom orno._cli import main\n"
        )
        set_path(monkeypatch, scripts_dir)
        with pytest.raises(FileNotFoundError) as excinfo:
            _binary.binary_path()
        message = str(excinfo.value)
        assert "platform wheel" in message
        assert "cargo install orno" in message
        assert "ORNO_BINARY" in message
