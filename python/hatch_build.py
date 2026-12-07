"""Use the Cargo version and include the executable in platform wheels."""

import os
import re
import shutil
import tomllib
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from packaging.version import Version

_PROJECT = Path(__file__).resolve().parent
_ROOT = _PROJECT.parent
_VERSION_FILE = _PROJECT / "src" / "orno" / "_version.py"


def _cargo_version() -> str:
    with (_ROOT / "Cargo.toml").open("rb") as manifest:
        version = tomllib.load(manifest)["workspace"]["package"]["version"]
    return str(Version(version))


def _recorded_version() -> str:
    text = _VERSION_FILE.read_text(encoding="utf-8")
    match = re.fullmatch(r'VERSION = "([^"]+)"\n', text)
    if match is None:
        raise ValueError(f"{_VERSION_FILE} does not hold a VERSION string: {text!r}")
    return match.group(1)


def project_version() -> str:
    """Return the Cargo version on a checkout and the recorded one in an sdist."""
    if not (_ROOT / "Cargo.toml").is_file():
        return _recorded_version()
    version = _cargo_version()
    # Hatchling resolves the version before it globs license files, so a
    # build hook would be too late to provide these sdist and wheel inputs.
    _VERSION_FILE.write_text(f'VERSION = "{version}"\n', encoding="utf-8")
    shutil.copyfile(_ROOT / "LICENSE", _PROJECT / "LICENSE")
    return version


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, object]) -> None:
        if version == "editable":
            return
        platform_tag = os.environ.get("ORNO_WHEEL_PLATFORM", "any")
        if platform_tag == "any":
            # The fallback wheel finds a native binary at run time instead.
            self.app.display_debug("building the py3-none-any fallback wheel")
            return
        executable_path = os.environ.get("ORNO_WHEEL_BINARY")
        if executable_path is None:
            raise RuntimeError(f"ORNO_WHEEL_BINARY is required for {platform_tag}")
        executable = Path(executable_path)
        build_data["tag"] = f"py3-none-{platform_tag}"
        build_data["pure_python"] = False
        build_data["force_include"] = {
            str(executable): f"orno/_bin/{executable.name}",
        }
