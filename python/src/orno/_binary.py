"""Locate the Orno executable: an override, the wheel's own copy, or PATH."""

import importlib.metadata
import os
import re
import shutil
import subprocess
import sysconfig
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Literal, NamedTuple, TypeAlias

from ._types import OrnoError

WorkerSource: TypeAlias = Literal["env", "bundled", "path"]

_NAME = "orno.exe" if os.name == "nt" else "orno"
_BUNDLED = Path(__file__).resolve().with_name("_bin") / _NAME
# Console-script shims carry this import in a text header on POSIX and in a
# zip appended to the launcher on Windows, so the head and tail suffice.
_SHIM_MARKER = b"orno._cli"
_SHIM_PROBE_BYTES = 8192
# Source checkouts run with PYTHONPATH and have no installed distribution.
UNKNOWN_VERSION = "0+unknown"
_VERSION_TIMEOUT = 10
_MAJOR_MINOR = re.compile(r"(\d+)\.(\d+)(?:\.|$)")


class _Location(NamedTuple):
    path: Path
    source: WorkerSource


@dataclass(frozen=True, slots=True)
class WorkerInfo:
    """The Orno worker ``run()`` would start, and whether it matches this SDK."""

    path: Path
    source: WorkerSource
    version: str
    sdk_version: str
    compatible: bool


def sdk_version() -> str:
    """The distribution or generated source version, or ``0+unknown``."""
    try:
        return importlib.metadata.version("orno")
    except importlib.metadata.PackageNotFoundError:
        module_name = f"{__package__}._version"
        try:
            version: object = import_module(module_name).VERSION
        except ModuleNotFoundError as exc:
            if exc.name != module_name:
                raise
            return UNKNOWN_VERSION
        if not isinstance(version, str):
            raise TypeError("orno._version.VERSION must be a string")
        return version


def compatible(sdk: str, worker: str) -> bool:
    """Whether two versions share their major.minor; an unknown SDK matches nothing."""
    if sdk == UNKNOWN_VERSION:
        return False
    ours, theirs = _MAJOR_MINOR.match(sdk), _MAJOR_MINOR.match(worker)
    return ours is not None and theirs is not None and ours.groups() == theirs.groups()


def worker_info() -> WorkerInfo:
    """Report the worker binary and its ``--version`` without opening a session."""
    location = _locate()
    try:
        completed = subprocess.run(
            [location.path, "--version"],
            capture_output=True,
            check=True,
            text=True,
            timeout=_VERSION_TIMEOUT,
        )
    except FileNotFoundError:
        raise
    except (OSError, subprocess.SubprocessError) as exc:
        raise OrnoError(
            f"Could not read the version of the Orno worker {location.path}: {exc}"
        ) from exc
    name, _, version = completed.stdout.strip().partition(" ")
    if name != "orno" or not version:
        raise OrnoError(
            f"The Orno worker {location.path} printed an unexpected version "
            f"{completed.stdout.strip()!r}"
        )
    sdk = sdk_version()
    return WorkerInfo(
        location.path, location.source, version, sdk, compatible(sdk, version)
    )


def binary_path() -> Path:
    return _locate().path


def _locate() -> _Location:
    override = os.environ.get("ORNO_BINARY")
    if override:
        return _Location(Path(override).resolve(), "env")
    if _BUNDLED.is_file():
        return _Location(_BUNDLED, "bundled")
    found = _path_binary()
    if found is None:
        raise FileNotFoundError(
            "Orno executable not found. Install a platform wheel, "
            "run `cargo install orno`, or set ORNO_BINARY."
        )
    return _Location(found, "path")


def _path_binary() -> Path | None:
    own_scripts = _own_scripts_dirs()
    for entry in os.environ.get("PATH", "").split(os.pathsep):
        if not entry:
            continue
        hit = shutil.which(_NAME, path=entry)
        if hit is None:
            continue
        candidate = Path(hit).resolve()
        # Running our own `orno` shim would exec this module again forever.
        if candidate.parent in own_scripts or _is_sdk_shim(candidate):
            continue
        return candidate
    return None


def _own_scripts_dirs() -> set[Path]:
    schemes = {sysconfig.get_default_scheme(), sysconfig.get_preferred_scheme("user")}
    return {Path(sysconfig.get_path("scripts", scheme)).resolve() for scheme in schemes}


def _is_sdk_shim(candidate: Path) -> bool:
    try:
        with candidate.open("rb") as stream:
            head = stream.read(_SHIM_PROBE_BYTES)
            size = stream.seek(0, os.SEEK_END)
            stream.seek(max(size - _SHIM_PROBE_BYTES, 0))
            tail = stream.read()
    except OSError:
        return False
    return _SHIM_MARKER in head or _SHIM_MARKER in tail
