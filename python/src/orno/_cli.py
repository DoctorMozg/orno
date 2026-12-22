"""Entry point for the Orno CLI installed by pip."""

import os
import subprocess
import sys

from ._binary import binary_path


def main() -> int:
    """Forward command-line arguments and preserve the native exit status."""
    try:
        executable = str(binary_path())
        arguments = [executable, *sys.argv[1:]]
        if os.name != "nt":
            # The native runner should receive terminal signals directly.
            os.execv(executable, arguments)
        worker = subprocess.Popen(arguments)
        while True:
            try:
                return worker.wait()
            except KeyboardInterrupt:
                # Windows also delivers Ctrl+C to the worker. Let it finish.
                continue
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
