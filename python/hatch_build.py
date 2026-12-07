"""Use the Cargo version and include the executable in platform wheels."""

import os
import tomllib
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from packaging.version import Version

_ROOT = Path(__file__).resolve().parent.parent


def cargo_version() -> str:
    with (_ROOT / "Cargo.toml").open("rb") as manifest:
        version = tomllib.load(manifest)["workspace"]["package"]["version"]
    return str(Version(version))


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, object]) -> None:
        if version == "editable":
            return
        platform_tag = os.environ.get("ORNO_WHEEL_PLATFORM")
        if platform_tag is None:
            raise RuntimeError("build release wheels with python/package_wheel.py")
        if platform_tag == "any":
            # The fallback wheel finds a native binary at run time instead.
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
