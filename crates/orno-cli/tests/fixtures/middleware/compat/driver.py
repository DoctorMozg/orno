"""Synthetic loopback interoperability probes. Print one JSON object per case."""

from __future__ import annotations

import argparse
import copy
import importlib.metadata
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from unittest.mock import patch

HOST = "127.0.0.1"
CALL_ID = "call_fixture_read"
EMAIL = "fixture-owner@example.invalid"
WIRE_CANARIES = {"synthetic_email": EMAIL, "non_pii_control": "not-an-email"}
MAX_REQUEST_BYTES = 262_144
DRAIN_TIMEOUT_SECONDS = 5
MAX_CHUNK_FRAMING_BYTES = 65_536
PRESIDIO_EMAIL = "fixture-owner@example.com"
EVIDENCE = "fixture-check-ID-17"
SOURCE_LOCATION = "fixture.rs:17"
EVIDENCE_TOKEN = re.compile(rf"(?<![\w-]){re.escape(EVIDENCE)}(?![\w-])")
SOURCE_LOCATION_TOKEN = re.compile(rf"(?<![\w./\\-]){re.escape(SOURCE_LOCATION)}(?![\w/\\-]|\.\d)")
ANSWER = "fixture-accepted"
ROUTES = {"openai": "/v1/chat/completions", "anthropic": "/v1/messages"}
MODELS = {"openai": "gpt-4o-mini", "anthropic": "claude-sonnet-4-20250514"}
USAGE = ((13, 4), (27, 7))
EXPECTED_USAGE = {"input_tokens": 40, "output_tokens": 11, "total_tokens": 51}
PRESIDIO_MODEL_VERSION = "3.8.0"
TLDEXTRACT_VERSION = "5.4.0"
RETRIEVAL_MARKERS = re.compile(
    r"headroom_retrieve|ccr[_:-]|\[ref:|read_original|expand_context|gateway_search_tools",
    re.IGNORECASE,
)
PINS = {
    "rtk": "1.3.0",
    "headroom": "0.45.0",
    "tamp": "0.9.1",
    "paritok": "1.3.16",
    "presidio": "2.2.366",
}
ENDPOINTS = {
    "rtk": ("command",),
    "headroom": tuple(ROUTES),
    "tamp": tuple(ROUTES),
    "paritok": tuple(ROUTES),
    "presidio": ("local",),
}

# The shape varies by wire dialect; each probe checks the fields it consumes.
Json = dict[str, Any]


class DependencyMissing(Exception):
    pass


def require(condition: bool, reason: str) -> None:
    if not condition:
        raise ValueError(reason)


def tool_name(dialect: str, schema: Json) -> str:
    if dialect == "openai":
        return schema["function"]["name"]
    return schema["name"]


def result_for_call(dialect: str, body: Json, call_id: str) -> Json:
    """Require the provider-format result to follow the matching assistant call."""
    messages = body["messages"]
    if dialect == "openai":
        for index, message in enumerate(messages[:-1]):
            if message["role"] != "assistant":
                continue
            if not any(
                call["id"] == call_id and call["function"]["name"] == "Read"
                for call in message.get("tool_calls", [])
            ):
                continue
            result = messages[index + 1]
            if result["role"] == "tool" and result["tool_call_id"] == call_id:
                return result
    else:
        for assistant, user in zip(messages, messages[1:]):
            if assistant["role"] != "assistant" or user["role"] != "user":
                continue
            if any(
                block["type"] == "tool_use" and block["id"] == call_id
                and block["name"] == "Read"
                for block in assistant["content"]
            ):
                for result in user["content"]:
                    if result["type"] == "tool_result" and result["tool_use_id"] == call_id:
                        require(not result.get("is_error", False), "read_tool_error")
                        return result
    raise ValueError("wrong_call_id")


def tool_result_text(content: object) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        raise ValueError("unexpected_tool_result_content")
    text = []
    for block in content:
        if not isinstance(block, dict) or block.get("type") != "text" or not isinstance(block.get("text"), str):
            raise ValueError("unexpected_tool_result_content")
        text.append(block["text"])
    return "\n".join(text)


def check_turn(dialect: str, body: Json, turn: int) -> None:
    require(body.get("model") == MODELS[dialect], "unexpected_model")
    require(not body.get("stream", False), "unexpected_stream_mode")
    require(not RETRIEVAL_MARKERS.search(json.dumps(body)), "retrieval_marker_or_callback")
    tools = [tool_name(dialect, entry) for entry in body["tools"]]
    require(tools == ["Read"], "unexpected_tool_schema")
    if turn == 0:
        require("Read the fixture" in json.dumps(body["messages"]), "missing_prompt")
        return
    require(turn == 1, "unexpected_request_count")
    result = tool_result_text(result_for_call(dialect, body, CALL_ID)["content"])
    require(
        EVIDENCE_TOKEN.search(result) is not None and SOURCE_LOCATION_TOKEN.search(result) is not None,
        "missing_evidence",
    )


def check_negative_controls(dialect: str, body: Json) -> list[str]:
    wrong_id = copy.deepcopy(body)
    result = result_for_call(dialect, wrong_id, CALL_ID)
    id_key = "tool_call_id" if dialect == "openai" else "tool_use_id"
    result[id_key] = "different_fixture_call"
    missing = json.loads(json.dumps(body).replace(EVIDENCE, "incorrect-fixture-value"))
    recall = copy.deepcopy(body)
    recall["messages"].append({"role": "user", "content": "[REF:fixture]"})
    metadata = copy.deepcopy(body)
    result_for_call(dialect, metadata, CALL_ID)["content"] = [
        {"type": "text", "text": "", "extra": f"{EVIDENCE} {SOURCE_LOCATION}"}
    ]
    wrong_location = json.loads(json.dumps(body).replace(SOURCE_LOCATION, f"{SOURCE_LOCATION}0"))
    controls = (
        ("wrong_call_id", "wrong_call_id", wrong_id),
        ("missing_evidence", "missing_evidence", missing),
        ("retrieval_marker_or_callback", "retrieval_marker_or_callback", recall),
        ("evidence_in_metadata", "missing_evidence", metadata),
        ("wrong_source_line", "missing_evidence", wrong_location),
    )
    for _, expected, changed in controls:
        try:
            check_turn(dialect, changed, 1)
        except ValueError as error:
            require(str(error) == expected, "wrong_negative_control_failure")
        else:
            raise ValueError("negative_control_accepted")
    return [name for name, _, _ in controls]


def reply(dialect: str, turn: int, file: Path) -> Json:
    model = MODELS[dialect]
    input_tokens, output_tokens = USAGE[turn]
    args = {"path": str(file)}
    if dialect == "openai":
        message: Json = {"role": "assistant", "content": ANSWER}
        if turn == 0:
            message = {
                "role": "assistant", "content": None,
                "tool_calls": [{
                    "id": CALL_ID, "type": "function",
                    "function": {"name": "Read", "arguments": json.dumps(args)},
                }],
            }
        return {
            "id": "chatcmpl-fixture", "object": "chat.completion", "created": 1, "model": model,
            "choices": [{
                "index": 0, "message": message, "finish_reason": "tool_calls" if turn == 0 else "stop",
            }],
            "usage": {
                "prompt_tokens": input_tokens, "completion_tokens": output_tokens,
                "total_tokens": input_tokens + output_tokens,
            },
        }
    content = [{"type": "text", "text": ANSWER}]
    if turn == 0:
        content = [{"type": "tool_use", "id": CALL_ID, "name": "Read", "input": args}]
    return {
        "id": "msg_fixture", "type": "message", "role": "assistant", "model": model,
        "content": content, "stop_reason": "tool_use" if turn == 0 else "end_turn",
        "stop_sequence": None, "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
    }


class Upstream(ThreadingHTTPServer):
    def __init__(self, dialect: str, fixture: Path) -> None:
        super().__init__((HOST, 0), SyntheticHandler)
        self.dialect = dialect
        self.fixture = fixture
        self.requests: list[Json] = []
        self.request_bytes: list[int] = []
        self.errors: list[str] = []
        self.seen_canaries: set[str] = set()
        self.lock = threading.Lock()

    @property
    def url(self) -> str:
        return f"http://{HOST}:{self.server_port}"


class RequestBodyError(ValueError):
    def __init__(self, reason: str, payload: bytes) -> None:
        super().__init__(reason)
        self.payload = payload


class SyntheticHandler(BaseHTTPRequestHandler):
    server: Upstream

    def setup(self) -> None:
        super().setup()
        self.connection.settimeout(5)
        self.body_complete = False

    def finish(self) -> None:
        super().finish()
        if not self.body_complete:
            self.drain_unread_body()

    def drain_unread_body(self) -> None:
        # Closing over unread body bytes makes the kernel send RST, which can
        # drop the rejection before the client reads it; drain them first.
        deadline = time.monotonic() + DRAIN_TIMEOUT_SECONDS
        try:
            self.connection.shutdown(socket.SHUT_WR)
            drained = 0
            while drained <= MAX_REQUEST_BYTES and (left := deadline - time.monotonic()) > 0:
                self.connection.settimeout(left)
                block = self.connection.recv(65_536)
                if not block:
                    return
                drained += len(block)
        except OSError:
            # The client already left or stalled; there is nothing left to protect.
            return

    def log_message(self, format: str, *args: object) -> None:
        pass

    def read_body(self) -> bytes:
        payload = bytearray()
        try:
            lengths = self.headers.get_all("Content-Length", [])
            transfer = self.headers.get_all("Transfer-Encoding", [])
            if transfer:
                require(not lengths and [value.strip().lower() for value in transfer] == ["chunked"],
                        "unexpected_request_framing")
                self.read_chunked_body(payload)
            elif lengths:
                require(len(lengths) == 1, "unexpected_request_framing")
                length = lengths[0]
                require(length.isascii() and length.isdecimal() and len(length) <= 7,
                        "unexpected_request_size")
                size = int(length)
                require(size <= MAX_REQUEST_BYTES, "unexpected_request_size")
                self.read_body_bytes(payload, size)
        except ValueError as error:
            raise RequestBodyError(str(error), bytes(payload)) from error
        except OSError as error:
            raise RequestBodyError("incomplete_request_body", bytes(payload)) from error
        self.body_complete = True
        return bytes(payload)

    def read_body_bytes(self, payload: bytearray, size: int) -> None:
        while size:
            block = self.rfile.read1(size)
            require(bool(block), "incomplete_request_body")
            payload.extend(block)
            size -= len(block)

    def read_chunked_body(self, payload: bytearray) -> None:
        remaining_framing = MAX_CHUNK_FRAMING_BYTES

        def framing_line() -> bytes:
            nonlocal remaining_framing
            line = self.rfile.readline(remaining_framing + 1)
            require(bool(line) and line.endswith(b"\r\n"), "incomplete_request_body")
            remaining_framing -= len(line)
            require(remaining_framing >= 0, "unexpected_request_framing")
            return line[:-2]

        while True:
            length = framing_line().partition(b";")[0]
            require(re.fullmatch(rb"[0-9A-Fa-f]{1,8}", length) is not None, "unexpected_request_framing")
            size = int(length, 16)
            if size == 0:
                while trailer := framing_line():
                    require(b":" in trailer, "unexpected_request_framing")
                return
            require(len(payload) + size <= MAX_REQUEST_BYTES, "unexpected_request_size")
            self.read_body_bytes(payload, size)
            require(self.rfile.read(2) == b"\r\n", "incomplete_request_body")

    def observe_canaries(self, payload: bytes) -> None:
        self.server.seen_canaries.update(
            label for label, value in WIRE_CANARIES.items() if value.encode() in payload
        )

    def decode_observed_json(self, payload: bytes) -> object:
        self.observe_canaries(payload)
        body: object = json.loads(payload, object_pairs_hook=self.observe_replaced_values)
        self.observe_canaries(json.dumps(body).encode())
        return body

    def observe_replaced_values(self, members: list[tuple[str, object]]) -> dict[str, object]:
        decoded: dict[str, object] = {}
        for key, value in members:
            if key in decoded:
                self.observe_canaries(json.dumps(decoded[key]).encode())
            decoded[key] = value
        return decoded

    def observe_rejected_body(self, payload: bytes) -> None:
        if payload:
            try:
                self.decode_observed_json(payload)
            except (ValueError, RecursionError) as error:
                self.server.errors.append(type(error).__name__)

    def send_error(
        self, code: int, message: str | None = None, explain: str | None = None,
    ) -> None:
        if code == HTTPStatus.NOT_IMPLEMENTED:
            with self.server.lock:
                self.server.errors.append("unexpected_upstream_method")
            try:
                payload = self.read_body()
            except RequestBodyError as error:
                payload = error.payload
                with self.server.lock:
                    self.server.errors.append(str(error))
            with self.server.lock:
                self.observe_rejected_body(payload)
        super().send_error(code, message, explain)

    def do_POST(self) -> None:
        with self.server.lock:
            try:
                payload = self.read_body()
                require(bool(payload), "unexpected_request_size")
                body = self.decode_observed_json(payload)
                require(isinstance(body, dict), "unexpected_request_body")
                require(self.path == ROUTES[self.server.dialect], "unexpected_upstream_route")
                turn = len(self.server.requests)
                check_turn(self.server.dialect, body, turn)
                response = reply(self.server.dialect, turn, self.server.fixture)
                self.server.requests.append(body)
                self.server.request_bytes.append(len(payload))
                status = 200
            except (ValueError, KeyError, TypeError, OSError, RecursionError) as error:
                reason = str(error) if type(error) in (ValueError, RequestBodyError) else type(error).__name__
                self.server.errors.append(reason)
                if isinstance(error, RequestBodyError):
                    self.observe_rejected_body(error.payload)
                response = {"error": {"message": "synthetic upstream contract rejected request"}}
                status = 400
        data = json.dumps(response).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextmanager
def upstream(dialect: str, fixture: Path) -> Iterator[Upstream]:
    with Upstream(dialect, fixture) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def local_env(home: Path) -> dict[str, str]:
    return {
        "PATH": os.environ.get("PATH", os.defpath), "HOME": str(home), "LANG": "C",
        "NO_PROXY": "*", "CARGO_NET_OFFLINE": "true", "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull, "GIT_TERMINAL_PROMPT": "0",
    }


def run_cli(orno: Path, dialect: str, base_url: str, root: Path) -> tuple[Json, list[Json]]:
    plan = {
        "budget": {"max_agent_calls": 1, "timeout_secs": 20},
        "agents": {
            "probe": {
                "provider": dialect, "model": MODELS[dialect], "base_url": f"{base_url}/v1",
                "allowed_tools": ["Read"],
                "policy": {
                    "roots": [str(root)], "max_iterations": 2, "max_tool_calls": 1,
                    "max_total_tokens": 1000, "max_subagent_depth": 0,
                    "allow_mutations": False, "allow_network": False, "on_parse_error": "fail",
                },
            },
        },
    }
    script = root / "pipeline.js"
    script.write_text(
        f"export function plan() {{ return {json.dumps(plan)}; }}\n"
        'export async function run(ctx) { return await ctx.agent.probe("Read the fixture"); }\n',
        encoding="utf-8",
    )
    process = subprocess.run(
        [orno, "run", script], cwd=root, env=local_env(root),
        capture_output=True, text=True, timeout=25, check=False,
    )
    if process.returncode != 0:
        # This child sees only synthetic fixture data. Keep full event bodies out of evidence.
        raise ValueError(f"orno_exit_{process.returncode}: {process.stderr[-1000:].strip()}")
    events = [json.loads(line)["event"] for line in process.stdout.splitlines()]
    require(bool(events), "orno_no_events")
    finished = events[-1]
    require(finished["type"] == "run_finished" and finished["ok"], "orno_run_not_finished")
    usage = [event["usage"] for event in events if event["type"] == "llm_response_received"]
    return finished["output"], usage


def assert_wire(orno: Path, tool: str, dialect: str, binary: str | None, root: Path) -> Json:
    fixture = root / "tool-output.txt"
    fixture.write_text(
        "unchanged repeated synthetic debug line\n" * 140
        + f"assertion {EVIDENCE} failed at {SOURCE_LOCATION}\nowner={EMAIL}\n"
        + "control=not-an-email\n",
        encoding="utf-8",
    )
    process_home = root / "proxy"
    evidence: Json = {}
    with upstream(dialect, fixture) as server:
        try:
            if binary is None:
                output, turn_usage = run_cli(orno, dialect, server.url, root)
            else:
                process_home.mkdir()
                with proxy(tool, binary, server.url, process_home) as url:
                    output, turn_usage = run_cli(orno, dialect, url, root)
            require(not server.errors and len(server.requests) == 2, "unexpected_request_count")
            require(output["text"] == ANSWER, "unexpected_answer")
            require(turn_usage == [
                dict(input_tokens=i, output_tokens=o, total_tokens=i + o) for i, o in USAGE
            ], "upstream_turn_usage_changed")
            require(output["usage"] == EXPECTED_USAGE, "upstream_usage_changed")
            evidence.update(
                tool_round_trip=True, retrieval="absent_on_wire",
                upstream_usage=[dict(input_tokens=i, output_tokens=o) for i, o in USAGE],
                orno_turn_usage=turn_usage, usage=output["usage"],
                negative_controls=check_negative_controls(dialect, server.requests[1]),
            )
        except DependencyMissing as error:
            evidence.update(status="skipped", reason="dependency_missing", dependency=str(error))
        except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
            evidence.update(status="fail", reason=server.errors[0] if server.errors else str(error))
        with server.lock:
            undetected = "absent" if len(server.requests) == 2 else "unobserved"
            evidence.update(requests=len(server.requests), request_bytes=server.request_bytes.copy())
            evidence["pii"] = {
                label: "visible" if label in server.seen_canaries else undetected for label in WIRE_CANARIES
            }
    if process_home.is_dir():
        probe = retention_probe(process_home)
        evidence["retention_probe"] = probe
        evidence["retention"] = "plaintext_observed" if probe["canary_hits"] else "unverified"
    return evidence


def retention_probe(root: Path) -> Json:
    visible, inspected, unread = 0, 0, 0
    for path in root.rglob("*"):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            with path.open("rb") as stream:
                contents = stream.read(1_048_577)
            unread += int(len(contents) > 1_048_576)
            inspected += 1
            visible += int(EMAIL.encode() in contents[:1_048_576])
        except OSError:
            unread += 1
    return {"files_inspected": inspected, "files_partial_or_unread": unread,
            "canary_hits": visible, "max_bytes_per_file": 1_048_576}


def proxy_invocation(tool: str, binary: str, upstream_url: str, port: int) -> tuple[list[str], dict[str, str]]:
    if tool == "headroom":
        return [
            binary, "proxy", "--host", HOST, "--port", str(port),
            "--mode", "token", "--no-ccr", "--no-cache", "--no-learn", "--no-memory-tools",
            "--no-memory-context", "--no-telemetry", "--retry-max-attempts", "1",
            "--anthropic-api-url", upstream_url, "--openai-api-url", upstream_url,
            "--gemini-api-url", upstream_url,
        ], {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
    return [binary, "-y"], {
        "TAMP_HOST": HOST, "TAMP_PORT": str(port),
        "TAMP_UPSTREAM": upstream_url, "TAMP_UPSTREAM_OPENAI": upstream_url,
        "TAMP_UPSTREAM_GEMINI": upstream_url, "TAMP_UPSTREAM_KIMI": upstream_url,
        "TAMP_UPSTREAM_MOONSHOT": upstream_url, "TAMP_UPSTREAM_CHATGPT": upstream_url,
        "TAMP_STAGES": "minify,strip-lines,whitespace,dedup", "TAMP_OUTPUT_MODE": "off",
        "TAMP_REPLAY": "false", "TAMP_REDACT": "true", "TAMP_LOG": "false",
    }


def proxy_startup_dependency(tool: str, log_path: Path) -> str | None:
    if tool != "headroom":
        return None
    with log_path.open("r", encoding="utf-8", errors="replace") as log:
        diagnostic = log.read(65_536)
    if "Error: Proxy dependencies not installed." not in diagnostic:
        return None
    match = re.search(r"Details: No module named '([\w.]+)'", diagnostic)
    return match[1] if match else "headroom-ai[proxy]"


@contextmanager
def proxy(tool: str, binary: str, upstream_url: str, home: Path) -> Iterator[str]:
    with socket.socket() as reservation:
        reservation.bind((HOST, 0))
        port = reservation.getsockname()[1]
    argv, settings = proxy_invocation(tool, binary, upstream_url, port)
    log_path = home / "process.log"
    with log_path.open("wb") as log:
        process = subprocess.Popen(argv, cwd=home, env=local_env(home) | settings, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    dependency = proxy_startup_dependency(tool, log_path)
                    if dependency is not None:
                        raise DependencyMissing(dependency)
                    raise ValueError("proxy_exited_during_startup")
                try:
                    with socket.create_connection((HOST, port), timeout=0.25):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise ValueError("proxy_startup_timeout")
            yield f"http://{HOST}:{port}"
        finally:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)


def execute(argv: list[str], root: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        argv, cwd=root, env=local_env(root), text=True, capture_output=True, timeout=45, check=False,
    )


def rtk_case(binary: str, root: Path) -> Json:
    require(execute(["git", "init", "-q"], root).returncode == 0, "git_init_failed")
    (root / "tracked.txt").write_text("before\n", encoding="utf-8")
    require(execute(["git", "add", "tracked.txt"], root).returncode == 0, "git_add_failed")
    (root / "tracked.txt").write_text(f"after {EVIDENCE}\n", encoding="utf-8")
    # A standalone dependency-free crate keeps the raw and filtered runs fully offline.
    (root / "Cargo.toml").write_text(
        '[package]\nname = "fixture"\nversion = "0.0.0"\nedition = "2021"\n', encoding="utf-8",
    )
    (root / "src").mkdir()
    (root / "src/lib.rs").write_text(
        f'#[test]\nfn fixture_failure() {{ assert_eq!(0, 1, "{EVIDENCE}"); }}\n', encoding="utf-8",
    )
    require(execute(["cargo", "generate-lockfile", "--offline"], root).returncode == 0, "lockfile_failed")
    require(execute(["cargo", "test", "--no-run", "--offline", "--locked"], root).returncode == 0,
            "fixture_build_failed")
    cases = [
        (["git", "status", "--short"], 0, ["tracked.txt"]),
        (["git", "diff", "--", "tracked.txt"], 0, [EVIDENCE, "tracked.txt"]),
        (["cargo", "test", "--offline", "--locked"], 101, [EVIDENCE, "src/lib.rs:2", "fixture_failure"]),
    ]
    evidence = []
    for argv, status, required in cases:
        raw = execute(argv, root)
        filtered = execute([binary, *argv], root)
        raw_text = raw.stdout + raw.stderr
        filtered_text = filtered.stdout + filtered.stderr
        passed = (
            raw.returncode == filtered.returncode == status
            and all(item in raw_text and item in filtered_text for item in required)
        )
        evidence.append({
            "raw_argv": argv, "rtk_argv": ["rtk", *argv], "expected_exit": status,
            "raw_exit": raw.returncode, "rtk_exit": filtered.returncode,
            "raw_bytes": len(raw_text.encode()), "rtk_bytes": len(filtered_text.encode()),
            "status": "pass" if passed else "fail",
        })
    return {"status": "pass" if all(item["status"] == "pass" for item in evidence) else "fail",
            "commands": evidence}


def presidio_case() -> Json:
    pins = {
        "presidio-analyzer": PINS["presidio"], "presidio-anonymizer": PINS["presidio"],
        "en-core-web-lg": PRESIDIO_MODEL_VERSION, "tldextract": TLDEXTRACT_VERSION,
    }
    try:
        versions = {package: importlib.metadata.version(package) for package in pins}
    except importlib.metadata.PackageNotFoundError as error:
        return {"status": "skipped", "reason": "dependency_missing", "dependency": error.name}
    if versions != pins:
        return {"status": "fail", "reason": "version_mismatch", "installed_versions": versions}
    try:
        from presidio_analyzer import AnalyzerEngine
        from presidio_anonymizer import AnonymizerEngine
        from tldextract import TLDExtract

        analyzer = AnalyzerEngine()
        anonymizer = AnonymizerEngine()
    except ModuleNotFoundError as error:
        return {"status": "skipped", "reason": "dependency_missing", "dependency": error.name}

    record = {"contact": {"email": PRESIDIO_EMAIL}, "ticket": "ticket-1007"}
    samples = [
        ("contact.email", record["contact"]["email"], True),
        ("ticket", record["ticket"], False),
        ("free_text", f"Send the fixture to {PRESIDIO_EMAIL}.", True),
        ("negative_control", "The fixture owner is owner_at_example.", False),
    ]
    results = []
    # Presidio validates email candidates with tldextract's module-level extractor.
    with patch("tldextract.extract", TLDExtract(cache_dir=None, suffix_list_urls=())):
        for label, sample, positive in samples:
            findings = analyzer.analyze(text=sample, language="en", entities=["EMAIL_ADDRESS"])
            expected = []
            if positive:
                start = sample.index(PRESIDIO_EMAIL)
                expected.append((start, start + len(PRESIDIO_EMAIL)))
            spans = [(finding.start, finding.end) for finding in findings]
            output = anonymizer.anonymize(text=sample, analyzer_results=findings).text
            wanted = sample.replace(PRESIDIO_EMAIL, "<EMAIL_ADDRESS>") if positive else sample
            results.append({"label": label, "expected_pii": positive, "detections": len(spans),
                            "pass": spans == expected and output == wanted})
    return {"status": "pass" if all(item["pass"] for item in results) else "fail",
            "installed_versions": versions, "pii": results}


def run_case(orno: Path, tool: str, dialect: str, selected: str | None, root: Path) -> Json:
    if tool == "orno":
        return assert_wire(orno, tool, dialect, None, root)
    if tool == "paritok":
        return {"status": "unsupported", "reason": "retrieval_disabled_mode_unavailable"}
    if tool != selected:
        return {"status": "skipped", "reason": "opt_in_required"}
    if tool == "presidio":
        return presidio_case()
    binary = shutil.which(tool)
    if binary is None:
        return {"status": "skipped", "reason": "dependency_missing", "dependency": tool}
    if tool == "tamp" and shutil.which("node") is None:
        return {"status": "skipped", "reason": "dependency_missing", "dependency": "node"}
    binary = str(Path(binary).absolute())
    version = execute([binary, "--version"], root)
    versions = re.findall(r"(?<![\w.])v?(\d+\.\d+\.\d+)(?![\w.\-+])", version.stdout + version.stderr)
    if version.returncode != 0 or versions != [PINS[tool]]:
        return {"status": "fail", "reason": "version_mismatch", "reported_versions": versions}
    if tool == "rtk":
        if any(shutil.which(command) is None for command in ("git", "cargo")):
            return {"status": "skipped", "reason": "dependency_missing", "dependency": "git/cargo"}
        return rtk_case(binary, root)
    return assert_wire(orno, tool, dialect, binary, root)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orno", required=True, type=Path)
    parser.add_argument("--tool", choices=PINS, help="opt in to one installed pinned comparator")
    args = parser.parse_args()
    orno = args.orno.resolve()
    failed = False
    for tool, dialects in (("orno", tuple(ROUTES)), *ENDPOINTS.items()):
        for dialect in dialects:
            with TemporaryDirectory(prefix="orno-compat-") as temp:
                root = Path(temp)
                row = {"tool": tool, "dialect": dialect, "status": "pass",
                       "version": PINS.get(tool), "retention": "unverified"}
                try:
                    if tool == "orno":
                        version = subprocess.check_output(
                            [orno, "--version"], env=local_env(root), text=True, timeout=5,
                        )
                        row["version"] = version.strip().removeprefix("orno ")
                    row.update(run_case(orno, tool, dialect, args.tool, root))
                except (ValueError, KeyError, TypeError, OSError, ImportError, subprocess.SubprocessError) as error:
                    row.update(status="fail", reason=str(error))
                failed |= row["status"] == "fail"
                print(json.dumps(row, sort_keys=True), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
