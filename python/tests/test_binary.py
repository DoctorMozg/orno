import importlib.metadata
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

import orno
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


@pytest.mark.parametrize("source", ["env", "bundled", "path"])
def test_worker_info_raises_file_not_found(
    scripts_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    missing = tmp_path / NAME
    if source == "env":
        monkeypatch.setenv("ORNO_BINARY", str(missing))
    elif source == "bundled":
        monkeypatch.setattr(_binary, "_BUNDLED", missing)
    else:
        set_path(monkeypatch, missing.parent)
    with pytest.raises(FileNotFoundError):
        orno.worker_info()


@pytest.mark.parametrize("generated", [False, True])
def test_version_without_distribution_metadata(
    monkeypatch: pytest.MonkeyPatch, generated: bool
) -> None:
    def missing_metadata(name: str) -> str:
        raise importlib.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(importlib.metadata, "version", missing_metadata)
    if generated:
        version = ModuleType("orno._version")
        setattr(version, "VERSION", "3.0.7")
        monkeypatch.setitem(sys.modules, version.__name__, version)
    else:
        monkeypatch.setitem(sys.modules, "orno._version", None)
    assert _binary.sdk_version() == ("3.0.7" if generated else "0+unknown")


def fake_worker(version: str) -> bytes:
    """Answers `--version`; any other call leaves a marker using only shell builtins (PATH is empty)."""
    return f"""#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "orno {version}"
    exit 0
fi
: > "$0.session"
exit 3
""".encode()


def expected_sdk_version() -> str:
    try:
        return importlib.metadata.version("orno")
    except importlib.metadata.PackageNotFoundError:
        generated = Path(orno.__file__).with_name("_version.py")
        return (
            generated.read_text(encoding="utf-8").split('"')[1]
            if generated.exists()
            else "0+unknown"
        )


def patch_sdk_version(monkeypatch: pytest.MonkeyPatch, version: str) -> None:
    """Make the installed `orno` distribution report `version`."""
    real = importlib.metadata.version

    def version_of(name: str) -> str:
        return version if name == "orno" else real(name)

    monkeypatch.setattr(importlib.metadata, "version", version_of)


@pytest.mark.skipif(os.name == "nt", reason="shell-script fake worker")
class TestWorkerInfo:
    def test_fake_worker_marks_a_session_under_an_empty_path(
        self, scripts_dir: Path, tmp_path: Path
    ) -> None:
        worker = write_executable(tmp_path / "sanity", fake_worker("9.9.0"))
        finished = subprocess.run([worker, "sdk-run"], env={"PATH": ""}, check=False)
        assert finished.returncode == 3
        assert worker.with_name(f"{NAME}.session").exists()

    @pytest.mark.parametrize("source", ["env", "bundled", "path"])
    def test_reports_an_incompatible_worker_without_starting_a_session(
        self,
        scripts_dir: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        source: str,
    ) -> None:
        worker = write_executable(tmp_path / source, fake_worker("9.9.0"))
        if source == "env":
            monkeypatch.setenv("ORNO_BINARY", str(worker))
        elif source == "bundled":
            monkeypatch.setattr(_binary, "_BUNDLED", worker)
        else:
            set_path(monkeypatch, worker.parent)

        info = orno.worker_info()

        assert Path(info.path) == worker
        assert info.source == source
        assert info.version == "9.9.0"
        assert info.sdk_version == orno.__version__
        assert info.compatible is False
        assert not worker.with_name(f"{NAME}.session").exists()

    @pytest.mark.parametrize(
        ("sdk", "worker_version", "compatible"),
        [
            ("3.0.2", "3.0.2", True),
            ("3.0.2", "3.0.7", True),
            ("3.0.2", "3.1.0", False),
            ("3.0.2", "4.0.2", False),
        ],
    )
    def test_compatible_compares_major_and_minor(
        self,
        scripts_dir: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        sdk: str,
        worker_version: str,
        compatible: bool,
    ) -> None:
        patch_sdk_version(monkeypatch, sdk)
        worker = write_executable(tmp_path / "env", fake_worker(worker_version))
        monkeypatch.setenv("ORNO_BINARY", str(worker))

        info = orno.worker_info()

        assert info.sdk_version == sdk
        assert info.version == worker_version
        assert info.compatible is compatible

    def test_sdk_version_comes_from_the_installed_distribution(self) -> None:
        assert orno.__version__ == expected_sdk_version()
