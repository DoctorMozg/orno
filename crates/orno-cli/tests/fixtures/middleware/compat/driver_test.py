"""Regression checks for malformed comparator observations."""

import io
import json
import runpy
import subprocess
import unittest
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stdout
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))
DRIVER_GLOBALS = DRIVER["main"].__globals__


class EvidenceTests(unittest.TestCase):
    def test_rejected_request_keeps_observed_privacy_evidence(self) -> None:
        @contextmanager
        def local_proxy(tool: str, binary: str, upstream_url: str, home: Path) -> Iterator[str]:
            (home / "process.log").write_text(DRIVER["EMAIL"], encoding="utf-8")
            yield upstream_url

        def rejected_cli(orno: Path, dialect: str, base_url: str, root: Path) -> None:
            connection = HTTPConnection(base_url.removeprefix("http://"), timeout=5)
            try:
                connection.request("POST", "/wrong-route", body=json.dumps({"owner": DRIVER["EMAIL"]}))
                response = connection.getresponse()
                self.assertEqual(response.status, 400)
                response.read()
            finally:
                connection.close()
            raise ValueError("orno_exit_1")

        with (
            TemporaryDirectory() as temporary,
            patch.dict(DRIVER_GLOBALS, {"proxy": local_proxy, "run_cli": rejected_cli}),
        ):
            row = DRIVER["assert_wire"](Path("orno"), "headroom", "openai", "proxy", Path(temporary))
        self.assertEqual((row["status"], row["reason"]), ("fail", "unexpected_upstream_route"))
        self.assertEqual(row["pii"]["synthetic_email"], "visible")
        self.assertEqual(row["retention"], "plaintext_observed")
        self.assertEqual(row["retention_probe"]["canary_hits"], 1)
        self.assertNotIn(DRIVER["EMAIL"], json.dumps(row))

    def test_only_identified_startup_dependencies_are_skipped(self) -> None:
        with TemporaryDirectory() as temporary:
            startup_log = Path(temporary) / "process.log"
            startup_log.write_text("Details: No module named 'mcp'\n", encoding="utf-8")
            self.assertIsNone(DRIVER["proxy_startup_dependency"]("headroom", startup_log))
            startup_log.write_text(
                "Error: Proxy dependencies not installed. Run: pip install headroom-ai[proxy]\n"
                "Details: No module named 'mcp'\n",
                encoding="utf-8",
            )
            self.assertEqual(DRIVER["proxy_startup_dependency"]("headroom", startup_log), "mcp")
            self.assertIsNone(DRIVER["proxy_startup_dependency"]("tamp", startup_log))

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
