"""Regression checks for malformed comparator observations."""

import io
import json
import runpy
import socket
import subprocess
import time
import unittest
from collections.abc import Iterator
from contextlib import contextmanager, redirect_stdout
from http.client import HTTPConnection, HTTPResponse
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

DRIVER = runpy.run_path(str(Path(__file__).with_name("driver.py")))
DRIVER_GLOBALS = DRIVER["main"].__globals__
OPENAI_ROUTE = "/v1/chat/completions"


def request_status(base_url: str, method: str, path: str, body: str | None = None) -> int:
    connection = HTTPConnection(base_url.removeprefix("http://"), timeout=5)
    try:
        connection.request(method, path, body=body)
        response = connection.getresponse()
        response.read()
        return response.status
    finally:
        connection.close()


def first_turn(dialect: str = "openai") -> str:
    tool = {"function": {"name": "Read"}} if dialect == "openai" else {"name": "Read"}
    return json.dumps({
        "model": DRIVER["MODELS"][dialect],
        "tools": [tool],
        "messages": [{"role": "user", "content": "Read the fixture"}],
    })


def tool_turn(dialect: str, call_id: str, content: object) -> str:
    body = json.loads(first_turn(dialect))
    if dialect == "openai":
        body["messages"].extend([
            {"role": "assistant", "tool_calls": [{"id": DRIVER["CALL_ID"], "function": {"name": "Read"}}]},
            {"role": "tool", "tool_call_id": call_id, "content": content},
        ])
    else:
        body["messages"].extend([
            {"role": "assistant", "content": [{"type": "tool_use", "id": DRIVER["CALL_ID"], "name": "Read"}]},
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": call_id, "content": content}]},
        ])
    return json.dumps(body)


def connect(base_url: str) -> socket.socket:
    port = int(base_url.rsplit(":", 1)[1])
    return socket.create_connection(("127.0.0.1", port), timeout=5)


def request_head(framing: str) -> bytes:
    return f"POST {OPENAI_ROUTE} HTTP/1.1\r\nHost: localhost\r\n{framing}\r\n\r\n".encode()


def response_status(connection: socket.socket) -> int:
    response = HTTPResponse(connection)
    try:
        response.begin()
        response.read()
        return response.status
    finally:
        response.close()


def framed_post(base_url: str, framing: str, body: bytes) -> int:
    with connect(base_url) as connection:
        connection.sendall(request_head(framing))
        connection.sendall(body)
        connection.shutdown(socket.SHUT_WR)
        return response_status(connection)


class EvidenceTests(unittest.TestCase):
    def test_rejected_request_keeps_observed_privacy_evidence(self) -> None:
        @contextmanager
        def local_proxy(tool: str, binary: str, upstream_url: str, home: Path) -> Iterator[str]:
            (home / "process.log").write_text(DRIVER["EMAIL"], encoding="utf-8")
            yield upstream_url

        def rejected_cli(orno: Path, dialect: str, base_url: str, root: Path) -> None:
            self.assertEqual(request_status(base_url, method, path, payload), status)
            raise ValueError("orno_exit_1")

        email = DRIVER["EMAIL"]
        literal_object = json.dumps({"owner": email})
        escaped_object = literal_object.replace("@", r"\u0040")
        escaped_array = json.dumps([email]).replace("@", r"\u0040")
        duplicate_owner = escaped_object[:-1] + ', "owner": "removed"}'
        for method, path, payload, status, reason in (
            ("POST", "/wrong-route", literal_object, 400, "unexpected_upstream_route"),
            ("PUT", OPENAI_ROUTE, literal_object, 501, "unexpected_upstream_method"),
            ("PUT", OPENAI_ROUTE, escaped_object, 501, "unexpected_upstream_method"),
            ("POST", OPENAI_ROUTE, escaped_array, 400, "unexpected_request_body"),
            ("PUT", OPENAI_ROUTE, duplicate_owner, 501, "unexpected_upstream_method"),
            ("POST", "/wrong-route", duplicate_owner, 400, "unexpected_upstream_route"),
        ):
            with (
                self.subTest(method=method, path=path, escaped=email not in payload),
                TemporaryDirectory() as temporary,
                patch.dict(DRIVER_GLOBALS, {"proxy": local_proxy, "run_cli": rejected_cli}),
            ):
                row = DRIVER["assert_wire"](Path("orno"), "headroom", "openai", "proxy", Path(temporary))
                self.assertEqual((row["status"], row["reason"]), ("fail", reason))
                self.assertEqual(row["pii"]["synthetic_email"], "visible")
                self.assertEqual(row["retention"], "plaintext_observed")
                self.assertEqual(row["retention_probe"]["canary_hits"], 1)
                self.assertNotIn(DRIVER["EMAIL"], json.dumps(row))

    def test_unrelated_post_leaves_tool_result_canaries_unobserved(self) -> None:
        def rejected_cli(orno: Path, dialect: str, base_url: str, root: Path) -> None:
            self.assertEqual(request_status(base_url, "POST", OPENAI_ROUTE, first_turn()), 200)
            self.assertEqual(request_status(base_url, "POST", "/health", "{}"), 400)
            raise ValueError("orno_exit_1")

        with TemporaryDirectory() as temporary, patch.dict(DRIVER_GLOBALS, {"run_cli": rejected_cli}):
            row = DRIVER["assert_wire"](Path("orno"), "orno", "openai", None, Path(temporary))
        self.assertEqual(row["reason"], "unexpected_upstream_route")
        self.assertEqual(row["pii"], {"synthetic_email": "unobserved", "non_pii_control": "unobserved"})

    def test_absence_requires_an_accepted_matching_tool_result(self) -> None:
        def rejected_cli(orno: Path, dialect: str, base_url: str, root: Path) -> None:
            self.assertEqual(request_status(base_url, "POST", OPENAI_ROUTE, first_turn()), 200)
            self.assertEqual(request_status(base_url, "POST", OPENAI_ROUTE, tool_turn(dialect, call_id, content)), status)
            raise ValueError("orno_exit_1")

        for call_id, content, status, reason, observation in (
            (DRIVER["CALL_ID"], f'{DRIVER["EVIDENCE"]} fixture.rs:17', 200, "orno_exit_1", "absent"),
            (DRIVER["CALL_ID"], "redacted", 400, "missing_evidence", "unobserved"),
            ("unrelated_call", "redacted", 400, "wrong_call_id", "unobserved"),
        ):
            with (
                self.subTest(reason=reason),
                TemporaryDirectory() as temporary,
                patch.dict(DRIVER_GLOBALS, {"run_cli": rejected_cli}),
            ):
                row = DRIVER["assert_wire"](Path("orno"), "orno", "openai", None, Path(temporary))
                self.assertEqual(row["reason"], reason)
                self.assertEqual(row["pii"], {"synthetic_email": observation, "non_pii_control": observation})

    def test_evidence_must_be_in_tool_text(self) -> None:
        for dialect, path in DRIVER["ROUTES"].items():
            with self.subTest(dialect=dialect), TemporaryDirectory() as temporary:
                with DRIVER["upstream"](dialect, Path(temporary) / "fixture.txt") as server:
                    self.assertEqual(request_status(server.url, "POST", path, first_turn(dialect)), 200)
                    evidence = f'{DRIVER["EVIDENCE"]} fixture.rs:17'
                    blocks = [{"type": "text", "text": "", "extra": evidence}]
                    body = tool_turn(dialect, DRIVER["CALL_ID"], blocks)
                    self.assertEqual(request_status(server.url, "POST", path, body), 400)
                    self.assertEqual(server.errors, ["missing_evidence"])
                    blocks[0]["text"] = evidence
                    body = tool_turn(dialect, DRIVER["CALL_ID"], blocks)
                    self.assertEqual(request_status(server.url, "POST", path, body), 200)
                    self.assertEqual(len(server.requests), 2)

    def test_evidence_requires_exact_assertion_and_source_line(self) -> None:
        for dialect, path in DRIVER["ROUTES"].items():
            with self.subTest(dialect=dialect), TemporaryDirectory() as temporary:
                with DRIVER["upstream"](dialect, Path(temporary) / "fixture.txt") as server:
                    self.assertEqual(request_status(server.url, "POST", path, first_turn(dialect)), 200)
                    assertion = DRIVER["EVIDENCE"]
                    for text in (
                        f"{assertion} fixture.rs:170",
                        f"{assertion} wrong-fixture.rs:17",
                        f"{assertion}0 fixture.rs:17",
                        f"wrong-{assertion} fixture.rs:17",
                    ):
                        body = tool_turn(dialect, DRIVER["CALL_ID"], text)
                        self.assertEqual(request_status(server.url, "POST", path, body), 400)
                    self.assertEqual(server.errors, ["missing_evidence"] * 4)
                    self.assertEqual(len(server.requests), 1)
                    body = tool_turn(dialect, DRIVER["CALL_ID"], f"({assertion}) at fixture.rs:17:4.")
                    self.assertEqual(request_status(server.url, "POST", path, body), 200)

    def test_incomplete_current_turn_keeps_positive_wire_observation(self) -> None:
        def truncated_cli(orno: Path, dialect: str, base_url: str, root: Path) -> None:
            self.assertEqual(request_status(base_url, "POST", OPENAI_ROUTE, first_turn()), 200)
            text = f'{DRIVER["EVIDENCE"]} fixture.rs:17 {DRIVER["EMAIL"]}'
            payload = tool_turn(dialect, DRIVER["CALL_ID"], text).replace("@", r"\u0040").encode()
            status = framed_post(base_url, f"Content-Length: {len(payload) + 70}", payload)
            self.assertEqual(status, 400)
            raise ValueError("orno_exit_1")

        with TemporaryDirectory() as temporary, patch.dict(DRIVER_GLOBALS, {"run_cli": truncated_cli}):
            row = DRIVER["assert_wire"](Path("orno"), "orno", "openai", None, Path(temporary))
        self.assertEqual((row["reason"], row["requests"]), ("incomplete_request_body", 1))
        self.assertEqual(row["pii"], {"synthetic_email": "visible", "non_pii_control": "unobserved"})

    def test_chunked_observation_handles_boundaries_and_checks_terminator(self) -> None:
        with TemporaryDirectory() as temporary:
            with DRIVER["upstream"]("openai", Path(temporary) / "fixture.txt") as server:
                self.assertEqual(request_status(server.url, "POST", OPENAI_ROUTE, first_turn()), 200)
                text = f'{DRIVER["EVIDENCE"]} fixture.rs:17 {DRIVER["EMAIL"]}'
                payload = tool_turn("openai", DRIVER["CALL_ID"], text).encode()
                cut = payload.index(b"@")
                chunks = b"".join(
                    f"{len(part):x}\r\n".encode() + part + b"\r\n"
                    for part in (payload[:cut], payload[cut:])
                )
                framing = "Transfer-Encoding: chunked"
                self.assertEqual(framed_post(server.url, framing, chunks), 400)
                self.assertEqual(server.errors, ["incomplete_request_body"])
                self.assertEqual(server.seen_canaries, {"synthetic_email"})
                self.assertEqual(len(server.requests), 1)
                self.assertEqual(framed_post(server.url, framing, chunks + b"0\r\nNote: fixture\r\n\r\n"), 200)
                self.assertEqual(server.request_bytes[-1], len(payload))

    def test_ambiguous_and_oversized_framing_are_rejected(self) -> None:
        with TemporaryDirectory() as temporary:
            with DRIVER["upstream"]("openai", Path(temporary) / "fixture.txt") as server:
                self.assertEqual(framed_post(server.url, "Content-Length: 1\r\nContent-Length: 2", b"{}"), 400)
                ambiguous = "Content-Length: 2\r\nTransfer-Encoding: chunked"
                self.assertEqual(framed_post(server.url, ambiguous, b"0\r\n\r\n"), 400)
                oversized = f'{DRIVER["MAX_REQUEST_BYTES"] + 1:x}\r\n'.encode()
                self.assertEqual(framed_post(server.url, "Transfer-Encoding: chunked", oversized), 400)
                self.assertEqual(server.errors, ["unexpected_request_framing"] * 2 + ["unexpected_request_size"])
                self.assertEqual(server.requests, [])

    def test_a_body_sent_after_the_rejection_still_reads_it(self) -> None:
        with TemporaryDirectory() as temporary:
            with DRIVER["upstream"]("openai", Path(temporary) / "fixture.txt") as server:
                ambiguous = "Content-Length: 2\r\nTransfer-Encoding: chunked"
                with connect(server.url) as connection:
                    connection.sendall(request_head(ambiguous))
                    # Lets the server reject and close before the body arrives.
                    time.sleep(0.2)
                    connection.sendall(b"0\r\n\r\n")
                    connection.shutdown(socket.SHUT_WR)
                    self.assertEqual(response_status(connection), 400)
                self.assertEqual(server.errors, ["unexpected_request_framing"])
                self.assertEqual(server.requests, [])

    def test_json_null_is_rejected_without_consuming_a_turn(self) -> None:
        with TemporaryDirectory() as temporary:
            with DRIVER["upstream"]("openai", Path(temporary) / "fixture.txt") as server:
                self.assertEqual(request_status(server.url, "POST", OPENAI_ROUTE, "null"), 400)
                self.assertEqual(request_status(server.url, "POST", OPENAI_ROUTE, first_turn()), 200)
                self.assertEqual(server.errors, ["unexpected_request_body"])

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
                    self.assertEqual(request_status(server.url, method, "/fixture"), 501)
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
