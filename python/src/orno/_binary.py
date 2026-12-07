"""Locate the Orno executable: an override, the wheel's own copy, or PATH."""

import os
import shutil
import sysconfig
from pathlib import Path

_NAME = "orno.exe" if os.name == "nt" else "orno"
_BUNDLED = Path(__file__).resolve().with_name("_bin") / _NAME
# Console-script shims carry this import in a text header on POSIX and in a
# zip appended to the launcher on Windows, so the head and tail suffice.
_SHIM_MARKER = b"orno._cli"
_SHIM_PROBE_BYTES = 8192


def binary_path() -> Path:
    override = os.environ.get("ORNO_BINARY")
    if override:
        return Path(override).resolve()
    if _BUNDLED.is_file():
        return _BUNDLED
    found = _path_binary()
    if found is None:
        raise FileNotFoundError(
            "Orno executable not found. Install a platform wheel, "
            "run `cargo install orno`, or set ORNO_BINARY."
        )
    return found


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
