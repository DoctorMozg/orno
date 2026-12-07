"""Build a PyPI wheel around a verified Orno release binary."""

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

PYTHON_PROJECT = Path(__file__).resolve().parent
TARGETS = {
    "x86_64-unknown-linux-gnu": ("linux", "orno", ".tar.gz"),
    "aarch64-apple-darwin": ("darwin", "orno", ".tar.gz"),
    "x86_64-pc-windows-msvc": ("win32", "orno.exe", ".zip"),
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
                zipfile.ZipFile(archive) as bundle,
                bundle.open(executable.name) as source,
            ):
                shutil.copyfileobj(source, destination)
        else:
            with tarfile.open(archive, "r:gz") as bundle:
                member = bundle.getmember(executable.name)
                source = bundle.extractfile(member) if member.isfile() else None
                if source is None:
                    raise ValueError(f"missing regular executable in {archive.name}")
                with source:
                    shutil.copyfileobj(source, destination)
    executable.chmod(0o755)


def build_wheel(executable: Path, platform_tag: str, destination: Path) -> Path:
    subprocess.run(
        [
            sys.executable,
            "-m",
            "build",
            "--wheel",
            "--outdir",
            destination,
            PYTHON_PROJECT,
        ],
        check=True,
        env={
            **os.environ,
            "ORNO_WHEEL_BINARY": str(executable),
            "ORNO_WHEEL_PLATFORM": platform_tag,
        },
    )
    wheels = list(destination.glob(f"orno-*-py3-none-{platform_tag}.whl"))
    if len(wheels) != 1:
        raise RuntimeError(f"expected one Orno wheel with tag {platform_tag}")
    return wheels[0]


def linux_platform_tag(wheel: Path) -> str:
    report = subprocess.run(
        [sys.executable, "-m", "auditwheel", "show", wheel],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout
    print(report)
    # Use the overall compatibility verdict. The symbol versions in the
    # explanation alone do not account for external libraries or CPU ISA.
    match = re.search(r'platform tag:\s*"(manylinux_\d+_\d+_x86_64)"', report)
    if match is None:
        raise ValueError("auditwheel did not verify a manylinux x86-64 platform tag")
    return match.group(1)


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


def package_wheel(tag: str, target: str, assets: Path, destination: Path) -> Path:
    runner_platform, binary_name, extension = TARGETS[target]
    if sys.platform != runner_platform:
        raise ValueError(f"pack {target} on a {runner_platform} runner")
    with (PYTHON_PROJECT.parent / "Cargo.toml").open("rb") as manifest:
        cargo_version = tomllib.load(manifest)["workspace"]["package"]["version"]
    if tag != f"v{cargo_version}":
        raise ValueError(f"tag {tag} does not match the Cargo workspace version")

    archive = assets / f"orno-{tag}-{target}{extension}"
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="orno-wheel-") as staging:
        directory = Path(staging)
        executable = directory / binary_name
        extract_binary(archive, executable)
        if runner_platform == "linux":
            candidate = build_wheel(executable, "linux_x86_64", directory / "audit")
            platform_tag = linux_platform_tag(candidate)
        elif runner_platform == "darwin":
            platform_tag = macos_platform_tag(executable)
        else:
            platform_tag = "win_amd64"
        return build_wheel(executable, platform_tag, destination)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("target", choices=TARGETS)
    parser.add_argument("assets", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    wheel = package_wheel(args.tag, args.target, args.assets, args.destination)
    print(wheel)


if __name__ == "__main__":
    main()
