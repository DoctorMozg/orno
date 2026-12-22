import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from python import package_wheel

OLD_WHEEL = "orno-2.0.0-py3-none-any.whl"
NEW_WHEEL = "orno-2.1.0-py3-none-any.whl"


@pytest.fixture
def destination(tmp_path: Path) -> Path:
    (tmp_path / OLD_WHEEL).write_bytes(b"old wheel")
    return tmp_path


@pytest.fixture
def stub_wheel_build(monkeypatch: pytest.MonkeyPatch) -> Callable[[bytes | None], None]:
    def install(payload: bytes | None) -> None:
        def run(
            args: Sequence[str | Path], *, check: bool, env: dict[str, str]
        ) -> subprocess.CompletedProcess[bytes]:
            if payload is not None:
                outdir = Path(args[args.index("--outdir") + 1])
                (outdir / NEW_WHEEL).write_bytes(payload)
            return subprocess.CompletedProcess(args, 0)

        monkeypatch.setattr(subprocess, "run", run)

    return install


def test_wheel_build_ignores_older_artifact(
    destination: Path, stub_wheel_build: Callable[[bytes | None], None]
) -> None:
    stub_wheel_build(b"new wheel")

    wheel = package_wheel.build_wheel(None, "any", destination)

    assert wheel == destination / NEW_WHEEL
    assert wheel.read_bytes() == b"new wheel"
    assert (destination / OLD_WHEEL).read_bytes() == b"old wheel"


def test_wheel_build_rejects_missing_artifact(
    destination: Path, stub_wheel_build: Callable[[bytes | None], None]
) -> None:
    stub_wheel_build(None)

    with pytest.raises(RuntimeError) as error:
        package_wheel.build_wheel(None, "any", destination)

    assert str(error.value) == "expected one Orno wheel with tag any"
    assert (destination / OLD_WHEEL).read_bytes() == b"old wheel"
