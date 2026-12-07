"""Locate the worker shipped inside this platform's wheel."""

import os
from pathlib import Path


def binary_path() -> Path:
    override = os.environ.get("ORNO_BINARY")
    if override:
        return Path(override).resolve()

    name = "orno.exe" if os.name == "nt" else "orno"
    path = Path(__file__).resolve().with_name("_bin") / name
    if not path.is_file():
        raise FileNotFoundError(
            "Orno executable is missing. Install a platform wheel or set ORNO_BINARY."
        )
    return path
