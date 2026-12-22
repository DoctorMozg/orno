"""Build PyPI wheels around a verified Orno release binary, or the fallback wheel."""

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile
from pathlib import Path
from typing import NamedTuple

PYTHON_PROJECT = Path(__file__).resolve().parent
FALLBACK = "any"


class Target(NamedTuple):
    runner_platform: str | None
    binary_name: str
    extension: str


# Static musl binaries run on glibc and musl alike, so each one ships under
# a fixed manylinux tag and a musllinux tag and may be packed on any host.
LINUX_TAGS = {
    "x86_64-unknown-linux-musl": ("manylinux_2_17_x86_64", "musllinux_1_2_x86_64"),
    "aarch64-unknown-linux-musl": ("manylinux_2_17_aarch64", "musllinux_1_2_aarch64"),
}
TARGETS = {
    **{target: Target(None, "orno", ".tar.gz") for target in LINUX_TAGS},
    "aarch64-apple-darwin": Target("darwin", "orno", ".tar.gz"),
    "x86_64-pc-windows-msvc": Target("win32", "orno.exe", ".zip"),
}


def extract_binary(archive: Path, executable: Path) -> None:
    sidecar = Path(f"{archive}.sha256")
    checksum = re.match(
        r"([0-9a-fA-F]{64})(?:\s|$)", sidecar.read_text(encoding="ascii")
    )
    if checksum is None:
        raise ValueError(f"invalid SHA-256 sidecar for {archive.name}")
    with archive.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != checksum.group(1).lower():
        raise ValueError(f"SHA-256 mismatch for {archive.name}")

    with executable.open("wb") as destination:
        if archive.suffix == ".zip":
            with (
                zipfile.ZipFile(archive) as zip_bundle,
                zip_bundle.open(executable.name) as zip_source,
            ):
                shutil.copyfileobj(zip_source, destination)
        else:
            with tarfile.open(archive, "r:gz") as tar_bundle:
                member = tar_bundle.getmember(executable.name)
                tar_source = tar_bundle.extractfile(member) if member.isfile() else None
                if tar_source is None:
                    raise ValueError(f"missing regular executable in {archive.name}")
                with tar_source:
                    shutil.copyfileobj(tar_source, destination)
    executable.chmod(0o755)


def build_wheel(executable: Path | None, platform_tag: str, destination: Path) -> Path:
    env = {**os.environ, "ORNO_WHEEL_PLATFORM": platform_tag}
    env.pop("ORNO_WHEEL_BINARY", None)
    if executable is not None:
        env["ORNO_WHEEL_BINARY"] = str(executable)
    with tempfile.TemporaryDirectory(prefix="orno-wheel-build-") as staging:
        output = Path(staging)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "build",
                "--wheel",
                "--outdir",
                output,
                PYTHON_PROJECT,
            ],
            check=True,
            env=env,
        )
        wheels = list(output.glob(f"orno-*-py3-none-{platform_tag}.whl"))
        if len(wheels) != 1:
            raise RuntimeError(f"expected one Orno wheel with tag {platform_tag}")
        destination.mkdir(parents=True, exist_ok=True)
        wheel = destination / wheels[0].name
        shutil.copyfile(wheels[0], wheel)
        return wheel


def require_static_elf(executable: Path) -> None:
    headers = subprocess.run(
        ["readelf", "--program-headers", "--dynamic", "--wide", executable],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout
    if re.search(r"^\s*INTERP\s", headers, re.MULTILINE) or "(NEEDED)" in headers:
        print(headers)
        raise ValueError(f"{executable.name} is not statically linked")


def macos_platform_tag(executable: Path) -> str:
    output = subprocess.run(
        ["otool", "-arch", "arm64", "-l", executable],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout
    match = re.search(r"(?m)^\s*minos\s+(\d+)\.(\d+)(?:\.(\d+))?\s*$", output)
    if match is None:
        raise ValueError("arm64 executable does not declare a macOS deployment target")
    major, minor, patch = match.groups()
    # For macOS 11 and later pip enumerates only major-release tags. Round
    # up a deployment target that requires a minor or patch release.
    minimum_major = int(major) + (int(minor) > 0 or int(patch or 0) > 0)
    return f"macosx_{minimum_major}_0_arm64"


def require_tag_matches_cargo(tag: str) -> None:
    with (PYTHON_PROJECT.parent / "Cargo.toml").open("rb") as manifest:
        cargo_version = tomllib.load(manifest)["workspace"]["package"]["version"]
    if tag != f"v{cargo_version}":
        raise ValueError(f"tag {tag} does not match the Cargo workspace version")


def package_wheels(
    tag: str, target: str, assets: Path | None, destination: Path
) -> list[Path]:
    require_tag_matches_cargo(tag)
    destination.mkdir(parents=True, exist_ok=True)
    if target == FALLBACK:
        return [build_wheel(None, FALLBACK, destination)]

    runner_platform, binary_name, extension = TARGETS[target]
    if runner_platform is not None and sys.platform != runner_platform:
        raise ValueError(f"pack {target} on a {runner_platform} runner")
    if assets is None:
        raise ValueError(f"--assets is required for {target}")
    archive = assets / f"orno-{tag}-{target}{extension}"
    with tempfile.TemporaryDirectory(prefix="orno-wheel-") as staging:
        executable = Path(staging) / binary_name
        extract_binary(archive, executable)
        if target in LINUX_TAGS:
            require_static_elf(executable)
            platform_tags = list(LINUX_TAGS[target])
        elif runner_platform == "darwin":
            platform_tags = [macos_platform_tag(executable)]
        else:
            platform_tags = ["win_amd64"]
        return [build_wheel(executable, p, destination) for p in platform_tags]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("target", choices=[*TARGETS, FALLBACK])
    parser.add_argument("destination", type=Path)
    parser.add_argument(
        "--assets", type=Path, help="directory with the release archive and sidecar"
    )
    args = parser.parse_args()
    for wheel in package_wheels(args.tag, args.target, args.assets, args.destination):
        print(wheel)


if __name__ == "__main__":
    main()
