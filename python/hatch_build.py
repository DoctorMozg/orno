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
    manifest_path = _ROOT / "Cargo.toml"
    if not manifest_path.is_file():
        raise FileNotFoundError(
            f"{manifest_path} not found: build from an orno checkout or an sdist"
        )
    with manifest_path.open("rb") as manifest:
        package = tomllib.load(manifest).get("workspace", {}).get("package", {})
    version = package.get("version")
    if not isinstance(version, str):
        raise ValueError(f"{manifest_path} has no [workspace.package] version")
    return str(Version(version))


def _recorded_version() -> str:
    if not _VERSION_FILE.is_file():
        raise FileNotFoundError(f"{_VERSION_FILE} is missing from the sdist")
    text = _VERSION_FILE.read_text(encoding="utf-8")
    match = re.fullmatch(r'VERSION = "([^"]+)"\n', text)
    if match is None:
        raise ValueError(f"{_VERSION_FILE} does not hold a VERSION string: {text!r}")
    return match.group(1)


def _check_recorded_version(expected: str) -> None:
    recorded = _recorded_version()
    if recorded != expected:
        raise ValueError(
            f"{_VERSION_FILE} records {recorded}, but PKG-INFO has {expected}"
        )


def project_version() -> str:
    """Return the sdist's recorded version, or the Cargo version on a checkout."""
    # Hatchling takes an sdist's version from PKG-INFO and skips this function;
    # the branch keeps direct calls and other frontends off a foreign ../Cargo.toml.
    if (_PROJECT / "PKG-INFO").is_file():
        return _recorded_version()
    version = _cargo_version()
    # Hatchling resolves the version, then globs license-files, before any build hook,
    # so LICENSE is copied here; _version.py is written here to keep one version site.
    _VERSION_FILE.write_text(f'VERSION = "{version}"\n', encoding="utf-8")
    shutil.copyfile(_ROOT / "LICENSE", _PROJECT / "LICENSE")
    return version


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, object]) -> None:
        if version == "editable":
            return
        if (_PROJECT / "PKG-INFO").is_file():
            # project_version() never runs for an sdist, so check its _version.py here.
            self.app.display_debug(f"checking {_VERSION_FILE} against PKG-INFO")
            _check_recorded_version(self.metadata.version)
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
