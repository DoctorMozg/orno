"""Regression checks for malformed comparator observations."""

import io
import json
import runpy
import subprocess
import unittest
from contextlib import redirect_stdout
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))


class EvidenceTests(unittest.TestCase):
    def test_unexpected_http_methods_are_recorded(self) -> None:
        with TemporaryDirectory() as temporary:
            fixture = Path(temporary) / "fixture.txt"
            with DRIVER["upstream"]("openai", fixture) as server:
                for method in ("GET", "HEAD", "PUT"):
                    connection = HTTPConnection(*server.server_address, timeout=5)
                    try:
                        connection.request(method, "/fixture")
                        response = connection.getresponse()
                        self.assertGreaterEqual(response.status, 400)
                        response.read()
                    finally:
                        connection.close()
                self.assertEqual(server.errors, ["unexpected_upstream_method"] * 3)

    def test_empty_stdout_still_produces_all_evidence_rows(self) -> None:
        output = io.StringIO()
        completed = subprocess.CompletedProcess([], 0, stdout="", stderr="")
        with (
            patch("subprocess.check_output", return_value="orno fixture\n"),
            patch("subprocess.run", return_value=completed),
            patch("sys.argv", ["driver.py", "--orno", "fixture-or-no-binary"]),
            redirect_stdout(output),
        ):
            self.assertEqual(DRIVER["main"](), 1)
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(len(rows), 10)
        self.assertEqual(
            [(row["status"], row["reason"]) for row in rows if row["tool"] == "orno"],
            [("fail", "orno_no_events")] * 2,
        )


if __name__ == "__main__":
    unittest.main()
