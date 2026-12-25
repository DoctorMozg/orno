import asyncio
import importlib.metadata
import json
import logging
import os
import re
import sys
import threading
import time
import warnings
from collections.abc import Callable, Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Unpack, assert_type, cast

import pytest

from orno import (
    AgentOptions,
    AgentResult,
    EventEnvelope,
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunInfo,
    RunResult,
    is_reported_usage,
    run,
    secret,
)
from orno._context import create_run_context
from orno._protocol import CallRequest, DeltaCallback, decode_frame, encode_frame
from orno._run import _run_with_timeouts
from orno._worker import WorkerTimeouts
from orno.testing import FakeLlm, FakeToolCall, FakeUsage

if TYPE_CHECKING:
    from orno import ChatMessage


def command_plan(*args: str) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 5},
        "commands": {"python": {"argv": [sys.executable, *args]}},
    }


def test_error_details_are_a_read_only_copy() -> None:
    source: dict[str, JsonValue] = {"kind": "executor_error"}
    error = OrnoError("failed", kind="executor_error", details=source)
    source["kind"] = "cancelled"
    assert isinstance(error.details, MappingProxyType)
    assert error.details == {"kind": "executor_error"}


def test_frame_encoding_preserves_utf8_on_the_wire() -> None:
    frame = {"output": (MappingProxyType({"greeting": "שלום 世界"}),)}
    encoded = encode_frame(frame)
    assert "שלום 世界".encode() in encoded
    assert json.loads(encoded) == {"output": [{"greeting": "שלום 世界"}]}


@pytest.mark.parametrize("key", [1, True, 1.5, None, ("tuple",)])
def test_frame_encoding_rejects_non_string_keys_in_nested_mappings(key: object) -> None:
    with pytest.raises(TypeError, match="JSON object keys must be strings"):
        encode_frame({"output": [({"good": MappingProxyType({key: 1})},)]})


def test_callbacks_share_context_and_preserve_closures() -> None:
    greeting = "hello from Python"
    events: list[EventEnvelope] = []
    plan_ids: list[str] = []

    def plan(ctx: PlanContext) -> PlanSpec:
        plan_ids.append(ctx.run.id)
        assert ctx.env["GREETING"] == greeting
        return command_plan("-c", "import sys; print(sys.argv[1])")

    async def callback(ctx: RunContext) -> dict[str, str]:
        values = await asyncio.gather(
            ctx.cmd["python"]([greeting]),
            ctx.cmd["python"]([ctx.env["GREETING"] + " again"]),
        )
        assert all(result.ok for result in values)
        return {str(i): result.stdout.strip() for i, result in enumerate(values)}

    result = asyncio.run(
        run(plan, callback, env={"GREETING": greeting}, on_event=events.append)
    )
    assert_type(result, RunResult[dict[str, str]])
    assert result.output == {"0": greeting, "1": greeting + " again"}
    assert plan_ids == [result.run_id]
    assert events[0]["event"]["type"] == "run_started"
    assert events[-1]["event"]["type"] == "run_finished"


def test_reads_a_large_command_response() -> None:
    size = 128 * 1024

    async def callback(ctx: RunContext) -> int:
        result = await ctx.cmd["python"]()
        assert result.ok
        return len(result.stdout)

    plan: PlanSpec = command_plan("-c", f"print('x' * {size}, end='')")
    assert asyncio.run(run(lambda _: plan, callback)).output == size


@pytest.fixture
def isolated_worker_env() -> dict[str, str]:
    """An explicit worker environment holding only what the OS needs to start it."""
    required_env: dict[str, str] = {}
    if os.name == "nt":
        required_env["SystemRoot"] = os.environ["SystemRoot"]
    return required_env


def test_worker_environment_is_explicit_and_separate_from_pipeline_env(
    monkeypatch: pytest.MonkeyPatch, isolated_worker_env: dict[str, str]
) -> None:
    name = "ORNO_TEST_WORKER_TOKEN"
    inherited = "inherited-token"
    supplied = "explicit-worker-token"
    monkeypatch.setenv(name, inherited)
    events: list[EventEnvelope] = []

    def plan(ctx: PlanContext) -> PlanSpec:
        assert ctx.env == {"INPUT": "pipeline value"}
        spec = command_plan("-c", "import os; print(len(os.environ['WORKER_TOKEN']))")
        spec["commands"]["python"]["env"] = {"WORKER_TOKEN": secret(name)}
        return spec

    async def callback(ctx: RunContext) -> tuple[int, str]:
        assert ctx.env == {"INPUT": "pipeline value"}
        result = await ctx.cmd["python"]()
        assert result.ok
        return int(result.stdout), supplied

    # Secrets arrive by value: the worker never reads the inherited variable.
    assert asyncio.run(
        run(plan, callback, env={"INPUT": "pipeline value"}, secrets={name: supplied})
    ).output == (len(supplied), supplied)
    assert asyncio.run(
        run(
            plan,
            callback,
            env={"INPUT": "pipeline value"},
            secrets={name: supplied},
            worker_env=isolated_worker_env,
            on_event=events.append,
        )
    ).output == (len(supplied), supplied)
    assert events[-1]["event"]["output"] == [len(supplied), "***"]
    assert supplied not in str(events)
    assert os.environ[name] == inherited

    # A referenced secret missing from the map is refused, even when the
    # worker environment holds a variable of the same name.
    for worker_env in (
        isolated_worker_env,
        {**isolated_worker_env, name: inherited, "INPUT": "worker value"},
    ):
        with pytest.raises(OrnoError, match=name) as failure:
            asyncio.run(
                run(
                    plan,
                    callback,
                    env={"INPUT": "pipeline value"},
                    worker_env=worker_env,
                )
            )
        assert failure.value.kind == "plan_invalid"
        assert failure.value.details == {"kind": "plan_invalid"}
        assert inherited not in str(failure.value)


def test_invalid_command_options_do_not_dispatch_a_call() -> None:
    plan = command_plan("-c", "print('hello')")
    plan["budget"]["max_cmd_calls"] = 1

    async def callback(ctx: RunContext) -> str:
        with pytest.raises((TypeError, ValueError), match="timeout_secs"):
            await ctx.cmd["python"](timeout_secs=-1)
        with pytest.raises(TypeError, match="args"):
            await ctx.cmd["python"]("invalid")
        result = await ctx.cmd["python"](timeout_secs=2)
        return result.stdout.strip()

    assert asyncio.run(run(lambda _: plan, callback)).output == "hello"


def test_outputs_keep_callback_shape_and_redact_events() -> None:
    credential = "sdk-secret-test-value-123456"
    secrets: Mapping[str, str] = MappingProxyType({"SDK_SECRET": credential})
    events: list[EventEnvelope] = []

    result = asyncio.run(
        run(
            lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
            lambda _: {credential: credential},
            secrets=secrets,
            on_event=events.append,
        )
    )

    assert result.output == {credential: credential}
    assert credential not in str(events)
    assert events[-1]["event"]["type"] == "run_finished"


def test_middleware_protects_command_stdout_and_run_events() -> None:
    plan = command_plan("-c", "print('sdk-contact' + chr(64) + 'example.test')")
    plan["middleware"] = {
        "pii": {"recognizers": [{"id": "email", "kind": "email", "action": "redact"}]}
    }
    events: list[EventEnvelope] = []
    local_contact = "sdk-contact@example.test"

    async def callback(ctx: RunContext) -> dict[str, str]:
        result = await ctx.cmd["python"]()
        assert result.ok
        return {"stdout": result.stdout.strip(), "local_contact": local_contact}

    result = asyncio.run(run(lambda _: plan, callback, on_event=events.append))
    assert result.output == {
        "stdout": "[REDACTED:EMAIL]",
        "local_contact": local_contact,
    }
    assert local_contact not in str(events)
    assert events[-1]["event"]["output"] == {
        "stdout": "[REDACTED:EMAIL]",
        "local_contact": "[REDACTED:EMAIL]",
    }


def test_agent_middleware_blocks_structured_input_before_transport(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sdk-test-provider-key")
    plan: PlanSpec = {
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {
            "review": {
                "provider": "openai",
                "model": "gpt-4o-mini",
                "base_url": "http://127.0.0.1:9/v1",
                "middleware": {
                    "pii": {
                        "fields": [
                            {
                                "id": "contact",
                                "pointer": "/input/nested/contact",
                                "action": "block",
                            }
                        ]
                    }
                },
                "policy": {
                    "max_iterations": 1,
                    "max_total_tokens": 1000,
                    "max_tool_calls": 1,
                    "max_subagent_depth": 0,
                    "allow_network": False,
                    "allow_mutations": False,
                },
            }
        },
    }
    events: list[EventEnvelope] = []
    contact = "opaque-contact-fixture"

    async def callback(ctx: RunContext) -> str | None:
        with pytest.raises(OrnoError) as failure:
            await ctx.agent["review"]("Review.", input={"nested": {"contact": contact}})
        return failure.value.kind

    result = asyncio.run(
        run(lambda _: plan, callback, cwd=tmp_path, on_event=events.append)
    )
    assert result.output == "privacy_blocked"
    assert not any(event["event"]["type"] == "llm_request_started" for event in events)
    assert contact not in str(events)


class _UnlistedToolProvider(BaseHTTPRequestHandler):
    """An OpenAI-style endpoint whose every reply calls an unlisted tool."""

    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        call = {
            "id": "c1",
            "type": "function",
            "function": {"name": "Nope", "arguments": "{}"},
        }
        body = json.dumps(
            {
                "id": "fixture",
                "object": "chat.completion",
                "model": "gpt-4o-mini",
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [call],
                        },
                        "finish_reason": "tool_calls",
                    }
                ],
                "usage": {
                    "prompt_tokens": 4,
                    "completion_tokens": 2,
                    "total_tokens": 6,
                },
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def unlisted_tool_provider() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _UnlistedToolProvider)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}/v1"
    server.shutdown()
    server.server_close()


def test_call_error_carries_node_id_and_reason_code(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, unlisted_tool_provider: str
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sdk-test-provider-key")
    plan: PlanSpec = {
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {
            "review": {
                "provider": "openai",
                "model": "gpt-4o-mini",
                "base_url": unlisted_tool_provider,
                "policy": {
                    "max_iterations": 2,
                    "max_total_tokens": 1000,
                    "max_tool_calls": 1,
                    "max_subagent_depth": 0,
                    "allow_network": False,
                    "allow_mutations": False,
                },
            }
        },
    }

    async def callback(ctx: RunContext) -> list[str | None]:
        with pytest.raises(OrnoError) as failure:
            await ctx.agent["review"]("Review.")
        details = failure.value.details or {}
        return [
            failure.value.kind,
            str(details.get("node_id")),
            str(details.get("reason_code")),
            str(details.get("tool_name")),
        ]

    result = asyncio.run(run(lambda _: plan, callback, cwd=tmp_path))
    assert result.output == ["tool_denied", "review#1", "not_listed", "Nope"]


class _RecordingServer(ThreadingHTTPServer):
    """A loopback OpenAI-style provider that keeps every Authorization header."""

    def __init__(self) -> None:
        self.authorizations: list[str] = []
        super().__init__(("127.0.0.1", 0), _TextProvider)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}/v1"


class _TextProvider(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        server = cast(_RecordingServer, self.server)
        server.authorizations.append(self.headers.get("Authorization", ""))
        message = {"role": "assistant", "content": "authenticated"}
        body = json.dumps(
            {
                "id": "fixture",
                "object": "chat.completion",
                "model": "gpt-4o-mini",
                "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
                "usage": {
                    "prompt_tokens": 4,
                    "completion_tokens": 2,
                    "total_tokens": 6,
                },
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def recording_provider() -> Iterator[_RecordingServer]:
    server = _RecordingServer()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


def review_plan(base_url: str) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 10},
        "agents": {
            "review": {
                "provider": "openai",
                "model": "gpt-4o-mini",
                "base_url": base_url,
                "policy": {
                    "max_iterations": 1,
                    "max_total_tokens": 1000,
                    "max_tool_calls": 0,
                    "max_subagent_depth": 0,
                    "allow_network": False,
                    "allow_mutations": False,
                    "max_parse_retries": 0,
                },
            }
        },
    }


def test_provider_key_comes_from_the_secrets_map(
    tmp_path: Path,
    recording_provider: _RecordingServer,
    isolated_worker_env: dict[str, str],
) -> None:
    key = "sk-sdk-secrets-map-fixture-0042"
    events: list[EventEnvelope] = []

    async def callback(ctx: RunContext) -> str:
        return (await ctx.agent["review"]("Say hello.")).text

    result = asyncio.run(
        run(
            lambda _: review_plan(recording_provider.url),
            callback,
            cwd=tmp_path,
            secrets={"OPENAI_API_KEY": key},
            worker_env=isolated_worker_env,
            on_event=events.append,
        )
    )

    assert result.output == "authenticated"
    assert recording_provider.authorizations == [f"Bearer {key}"]
    assert key not in str(events)


@pytest.fixture
def no_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Point ORNO_BINARY at nothing, so reaching the worker fails with OrnoError."""
    monkeypatch.setenv("ORNO_BINARY", str(tmp_path / "no-such-orno"))


def budget_plan(_ctx: PlanContext) -> PlanSpec:
    return {"budget": {"max_agent_calls": 1, "timeout_secs": 5}}


@pytest.mark.usefixtures("no_worker")
class TestRunEntryValidation:
    @pytest.mark.parametrize(
        ("secrets", "named"),
        [
            pytest.param({"": "canary-empty"}, "empty", id="empty-name"),
            pytest.param({"API=TOKEN": "canary-equals"}, "API=TOKEN", id="equals"),
            pytest.param({"API_TOKEN": 271828182845}, "API_TOKEN", id="number-value"),
            pytest.param({"API_TOKEN": None}, "API_TOKEN", id="none-value"),
            pytest.param(["API_TOKEN"], None, id="names-list"),
            pytest.param("API_TOKEN", None, id="plain-string"),
        ],
    )
    def test_malformed_secrets_are_rejected(
        self, secrets: object, named: str | None
    ) -> None:
        with pytest.raises((TypeError, ValueError)) as failure:
            asyncio.run(
                run(budget_plan, never_called, secrets=secrets)  # type: ignore[arg-type]
            )
        message = str(failure.value)
        if named is not None:
            assert named in message
        for value in ("canary-empty", "canary-equals", "271828182845"):
            assert value not in message

    def test_an_async_on_event_is_rejected(self) -> None:
        async def on_event(_envelope: EventEnvelope) -> None:
            pass

        with pytest.raises(TypeError, match="on_event"):
            asyncio.run(
                run(budget_plan, never_called, on_event=on_event)  # type: ignore[arg-type]
            )

    def test_an_unknown_on_event_error_is_rejected(self) -> None:
        with pytest.raises((TypeError, ValueError)) as failure:
            asyncio.run(
                run(budget_plan, never_called, on_event_error="ignore")  # type: ignore[arg-type]
            )
        message = str(failure.value)
        assert "on_event_error" in message
        assert "ignore" in message


def test_an_out_of_range_run_option_is_refused() -> None:
    with pytest.raises((OrnoError, ValueError), match="max_parallel"):
        asyncio.run(run(budget_plan, never_called, max_parallel=0))


def test_callback_exception_is_the_cause_and_reports_a_stack_tail() -> None:
    def explode(_ctx: RunContext) -> None:
        raise ValueError("bad input")

    with pytest.raises(OrnoError, match="bad input") as failure:
        asyncio.run(run(budget_plan, explode))

    assert isinstance(failure.value.__cause__, ValueError)
    assert failure.value.kind == "exception"
    stack_tail = (failure.value.details or {}).get("stack_tail")
    assert isinstance(stack_tail, str)
    assert "explode" in stack_tail


class _EventHandlerBroke(Exception):
    pass


def raising_on_event(envelope: EventEnvelope) -> None:
    raise _EventHandlerBroke(f"cannot handle {envelope['event']['type']}")


def test_a_raising_on_event_is_logged_and_the_run_finishes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)

    result = asyncio.run(
        run(budget_plan, lambda _: "finished", on_event=raising_on_event)
    )

    assert result.output == "finished"
    logged = [
        record
        for record in caplog.records
        if (record.exc_info and isinstance(record.exc_info[1], _EventHandlerBroke))
        or "cannot handle" in record.getMessage()
    ]
    assert logged


def test_on_event_error_raise_aborts_the_run() -> None:
    with pytest.raises((_EventHandlerBroke, OrnoError)) as failure:
        asyncio.run(
            run(
                budget_plan,
                lambda _: "finished",
                on_event=raising_on_event,
                on_event_error="raise",
            )
        )
    error = failure.value
    assert isinstance(error, _EventHandlerBroke) or isinstance(
        error.__cause__, _EventHandlerBroke
    )


STUB_WORKER = """\
import json, os, sys, time
pid_path = os.environ.get("ORNO_TEST_STALLED_START_PID")
if pid_path is not None:
    with open(pid_path, "w") as pid_file:
        pid_file.write(str(os.getpid()))
def send(message):
    sys.stdout.write(json.dumps(message) + "\\n")
    sys.stdout.flush()
send({"type": "ready", "run_id": "run_stub", "version": "0.0.0", "protocol": 1})
if pid_path is not None:
    time.sleep(10)
    sys.exit(0)
start = json.loads(sys.stdin.readline())
with open(os.environ["ORNO_TEST_START_FILE"], "w") as record:
    json.dump(start, record)
send({"type": "started"})
# ORNO_TEST_RUN_FINISHED is "omit" or "failed", ORNO_TEST_RUN_USAGE is JSON or "absent".
mode = os.environ.get("ORNO_TEST_RUN_FINISHED", "ok")
event = {"type": "run_finished", "run_id": "run_stub", "ok": True, "failed_nodes": []}
usage = os.environ.get("ORNO_TEST_RUN_USAGE")
if usage != "absent":
    event["usage"] = json.loads(usage) if usage else {
        "input_tokens": 0, "output_tokens": 0, "total_tokens": 0
    }
if mode == "failed":
    event.update(ok=False, error={"kind": "budget_exceeded", "budget_kind": "tokens"})
else:
    event["output"] = None
for line in sys.stdin:
    if json.loads(line)["type"] in ("finish", "fail"):
        if mode != "omit":
            send({"type": "event", "event": {
                "schema_version": 10, "seq": 1,
                "timestamp": "2026-12-06T00:00:01Z", "event": event,
            }})
        if mode == "failed":
            error = "the run budget was exceeded (tokens)"
            send({"type": "finished", "ok": False, "error": error})
            sys.exit(1)
        send({"type": "finished", "ok": True})
        break
"""


@pytest.fixture
def start_frame(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a stub worker that saves the start frame to the returned path."""
    script = tmp_path / "stub-worker"
    script.write_text(f"#!{sys.executable}\n{STUB_WORKER}")
    script.chmod(0o700)
    frame = tmp_path / "start.json"
    monkeypatch.setenv("ORNO_BINARY", str(script))
    monkeypatch.setenv("ORNO_TEST_START_FILE", str(frame))
    return frame


@pytest.fixture
def stalled_start_worker(
    start_frame: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Path:
    pid_file = tmp_path / "worker.pid"
    monkeypatch.setenv("ORNO_TEST_STALLED_START_PID", str(pid_file))
    return pid_file


def read_frame(path: Path) -> dict[str, JsonValue]:
    frame: JsonValue = json.loads(path.read_text())
    assert isinstance(frame, dict)
    return frame


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestStartFrame:
    def test_run_timeout_includes_blocked_start_write(
        self, stalled_start_worker: Path
    ) -> None:
        async def scenario() -> None:
            with pytest.raises(OrnoError) as failure:
                await asyncio.wait_for(
                    _run_with_timeouts(
                        lambda _: command_plan("x" * (1024 * 1024)),
                        never_called,
                        timeout_secs=0.1,
                        timeouts=WorkerTimeouts(shutdown=0.3),
                    ),
                    timeout=3,
                )

            assert failure.value.kind == "worker_timeout"
            assert failure.value.details is not None
            assert failure.value.details["phase"] == "run"
            assert failure.value.details["timeout_secs"] == 0.1
            await assert_process_gone(stalled_start_worker)

        asyncio.run(scenario())

    def test_run_options_are_forwarded(self, start_frame: Path) -> None:
        asyncio.run(
            run(
                budget_plan,
                lambda _: None,
                max_parallel=2,
                excerpt_bytes=8192,
                max_node_output_bytes=1_000_000,
            )
        )
        frame = read_frame(start_frame)
        assert frame["max_parallel"] == 2
        assert frame["excerpt_bytes"] == 8192
        assert frame["max_node_output_bytes"] == 1_000_000

    def test_secrets_are_sent_as_a_name_to_value_map(self, start_frame: Path) -> None:
        asyncio.run(run(budget_plan, lambda _: None, secrets={"API_TOKEN": "value"}))
        assert read_frame(start_frame)["secrets"] == {"API_TOKEN": "value"}

    # The stub worker announces version 0.0.0.
    @pytest.mark.parametrize(
        ("sdk", "warned"),
        [
            pytest.param("3.0.0", True, id="other-major-minor"),
            pytest.param("0.0.9", False, id="same-major-minor"),
            pytest.param(None, False, id="not-installed"),
        ],
    )
    @pytest.mark.usefixtures("start_frame")
    def test_run_warns_once_when_the_worker_major_minor_differs(
        self, monkeypatch: pytest.MonkeyPatch, sdk: str | None, warned: bool
    ) -> None:
        real = importlib.metadata.version

        def version_of(name: str) -> str:
            if name != "orno":
                return real(name)
            if sdk is None:
                raise importlib.metadata.PackageNotFoundError(name)
            return sdk

        monkeypatch.setattr(importlib.metadata, "version", version_of)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            asyncio.run(run(budget_plan, lambda _: None))

        about_version = [str(w.message) for w in caught if "version" in str(w.message)]
        assert len(about_version) == (1 if warned else 0), about_version
        if warned:
            assert "0.0.0" in about_version[0]


class RunFinishedStub:
    """Runs against the stub worker with a chosen run_finished event."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._monkeypatch = monkeypatch
        self.events: list[EventEnvelope] = []

    def run(
        self,
        *,
        mode: str = "ok",
        usage: str | None = None,
        on_event: Callable[[EventEnvelope], None] | None = None,
    ) -> RunResult[str]:
        self._monkeypatch.setenv("ORNO_TEST_RUN_FINISHED", mode)
        if usage is not None:
            self._monkeypatch.setenv("ORNO_TEST_RUN_USAGE", usage)

        def deliver(envelope: EventEnvelope) -> None:
            self.events.append(envelope)
            if on_event is not None:
                on_event(envelope)

        return asyncio.run(run(budget_plan, lambda _: "done", on_event=deliver))

    def saw_run_finished(self) -> bool:
        return any(e["event"]["type"] == "run_finished" for e in self.events)


@pytest.fixture
def run_finished_stub(
    start_frame: Path, monkeypatch: pytest.MonkeyPatch
) -> RunFinishedStub:
    return RunFinishedStub(monkeypatch)


NO_USAGE = "absent"
VALID_USAGE: dict[str, JsonValue] = {
    "input_tokens": 16,
    "output_tokens": 7,
    "total_tokens": 23,
}
INVALID_USAGES = [
    pytest.param(NO_USAGE, id="absent"),
    pytest.param("null", id="null"),
    pytest.param(json.dumps({**VALID_USAGE, "total_tokens": -1}), id="negative-total"),
    pytest.param(json.dumps({**VALID_USAGE, "input_tokens": 1.5}), id="float-input"),
    pytest.param(
        json.dumps({**VALID_USAGE, "cache_read_tokens": -2}), id="negative-cache"
    ),
    pytest.param(
        json.dumps({**VALID_USAGE, "cache_read_tokens": "2"}), id="string-cache"
    ),
    pytest.param(
        json.dumps({**VALID_USAGE, "cache_write_tokens": True}), id="bool-cache"
    ),
    pytest.param(json.dumps({**VALID_USAGE, "cost_usd": "0.1"}), id="string-cost"),
    pytest.param(json.dumps({**VALID_USAGE, "cost_usd": -0.5}), id="negative-cost"),
    pytest.param(json.dumps({**VALID_USAGE, "cost_usd": 10**400}), id="oversized-cost"),
]


@pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
class TestRunFinishedProtocol:
    def test_usage_isolated_from_event_callback_mutation(
        self, run_finished_stub: RunFinishedStub
    ) -> None:
        zero_usage = {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}

        def mutate(envelope: EventEnvelope) -> None:
            event = envelope["event"]
            if event["type"] == "run_finished":
                usage = event["usage"]
                assert isinstance(usage, dict)
                usage["input_tokens"] = 42
                usage["output_tokens"] = 42
                usage["total_tokens"] = 42

        result = run_finished_stub.run(usage=json.dumps(zero_usage), on_event=mutate)

        event = run_finished_stub.events[-1]["event"]
        assert event["type"] == "run_finished"
        usage = event["usage"]
        assert isinstance(usage, dict)
        assert usage == dict.fromkeys(zero_usage, 42)
        assert dict(result.usage) == zero_usage
        usage["total_tokens"] = 84
        assert dict(result.usage) == zero_usage

    @pytest.mark.parametrize(
        ("mode", "kind"), [("ok", "protocol"), ("failed", "budget_exceeded")]
    )
    def test_invalid_usage_cannot_be_repaired_by_event_callback(
        self, run_finished_stub: RunFinishedStub, mode: str, kind: str
    ) -> None:
        original_totals: list[JsonValue] = []

        def repair(envelope: EventEnvelope) -> None:
            event = envelope["event"]
            if event["type"] == "run_finished":
                usage = event["usage"]
                assert isinstance(usage, dict)
                original_totals.append(usage["total_tokens"])
                usage["total_tokens"] = 23

        with pytest.raises(OrnoError) as failure:
            run_finished_stub.run(
                mode=mode,
                usage=json.dumps({**VALID_USAGE, "total_tokens": -1}),
                on_event=repair,
            )

        assert original_totals == [-1]
        assert failure.value.kind == kind
        assert "usage" in str(failure.value)
        if mode == "failed":
            assert failure.value.details == {
                "kind": "budget_exceeded",
                "budget_kind": "tokens",
            }

    def test_missing_run_finished_is_a_protocol_error(
        self, run_finished_stub: RunFinishedStub
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            run_finished_stub.run(mode="omit")

        assert failure.value.kind == "protocol"
        assert "run_finished" in str(failure.value)

    @pytest.mark.parametrize("usage", INVALID_USAGES)
    def test_invalid_usage_on_a_good_run_is_a_protocol_error_after_delivery(
        self, run_finished_stub: RunFinishedStub, usage: str
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            run_finished_stub.run(usage=usage)

        assert failure.value.kind == "protocol"
        assert "usage" in str(failure.value)
        assert "spend" not in (failure.value.details or {})
        assert run_finished_stub.saw_run_finished()

    @pytest.mark.parametrize(
        "usage",
        [
            pytest.param(NO_USAGE, id="absent"),
            pytest.param(
                json.dumps({**VALID_USAGE, "total_tokens": -1}), id="negative-total"
            ),
            pytest.param(
                json.dumps({**VALID_USAGE, "cost_usd": 10**400}), id="oversized-cost"
            ),
            pytest.param(
                json.dumps({**VALID_USAGE, "cost_usd": "0.1"}), id="string-cost"
            ),
        ],
    )
    def test_invalid_usage_on_a_failed_run_keeps_the_failure_kind(
        self, run_finished_stub: RunFinishedStub, usage: str
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            run_finished_stub.run(mode="failed", usage=usage)

        assert failure.value.kind == "budget_exceeded"
        assert failure.value.details == {
            "kind": "budget_exceeded",
            "budget_kind": "tokens",
        }
        assert "usage" in str(failure.value)
        assert run_finished_stub.saw_run_finished()

    @pytest.mark.parametrize(
        "usage",
        [
            pytest.param(
                {
                    **VALID_USAGE,
                    "cache_read_tokens": 2,
                    "cache_write_tokens": 3,
                    "cost_usd": 0.0125,
                },
                id="cache-and-cost",
            ),
            pytest.param(
                {
                    **VALID_USAGE,
                    "cache_read_tokens": None,
                    "cache_write_tokens": None,
                    "cost_usd": None,
                },
                id="null-optionals",
            ),
            pytest.param(
                {**VALID_USAGE, "cache_read_tokens": 0, "cost_usd": 0},
                id="zero-optionals",
            ),
        ],
    )
    def test_valid_usage_reaches_the_run_result_unchanged(
        self, run_finished_stub: RunFinishedStub, usage: dict[str, JsonValue]
    ) -> None:
        result = run_finished_stub.run(usage=json.dumps(usage))

        assert result.output == "done"
        assert dict(result.usage) == usage


def test_reported_usage_distinguishes_zero_from_unknown() -> None:
    usage = {
        "input_tokens": 20,
        "output_tokens": 3,
        "cache_read_tokens": 0,
        "cache_write_tokens": None,
    }
    assert is_reported_usage(usage)
    assert usage["cache_read_tokens"] == 0
    assert usage["cache_write_tokens"] is None
    assert not is_reported_usage({"input_tokens": 0})
    assert not is_reported_usage({**usage, "cache_read_tokens": True})
    assert not is_reported_usage({**usage, "cache_read_tokens": -1})


def test_cancelling_run_cancels_callback() -> None:
    async def scenario() -> None:
        started = asyncio.Event()
        cancellations: list[int] = []

        async def callback(ctx: RunContext) -> None:
            started.set()
            try:
                await ctx.cmd["python"]()
            except asyncio.CancelledError:
                task = asyncio.current_task()
                assert task is not None
                cancellations.append(task.cancelling())
                raise

        task = asyncio.create_task(
            run(lambda _: command_plan("-c", "import time; time.sleep(30)"), callback)
        )
        await asyncio.wait_for(started.wait(), 5)
        # Let the host call reach the worker so the callback awaits its reply.
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 15)
        assert len(cancellations) == 1
        assert cancellations[0] > 0

    asyncio.run(scenario())


HUNG_WORKER = """\
import json, os, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
with open(os.environ["ORNO_TEST_PID_FILE"], "w") as pid_file:
    pid_file.write(str(os.getpid()))
time.sleep(float(os.environ.get("ORNO_TEST_READY_DELAY", "0")))
if os.environ.get("ORNO_TEST_SILENT") != "1":
    ready = {"type": "ready", "run_id": "run_hung", "version": "0.0.0", "protocol": 1}
    sys.stdout.write(json.dumps(ready) + "\\n")
    sys.stdout.flush()
while True:
    time.sleep(1)
"""


@pytest.fixture
def hung_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a worker that ignores stdin EOF and SIGTERM."""
    script = tmp_path / "hung-worker"
    script.write_text(f"#!{sys.executable}\n{HUNG_WORKER}")
    script.chmod(0o700)
    pid_file = tmp_path / "worker.pid"
    monkeypatch.setenv("ORNO_BINARY", str(script))
    monkeypatch.setenv("ORNO_TEST_PID_FILE", str(pid_file))
    return pid_file


async def assert_process_gone(pid_file: Path) -> None:
    pid = int(pid_file.read_text())
    # The event loop's child watcher reaps the killed worker shortly after.
    for _ in range(50):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        await asyncio.sleep(0.1)
    pytest.fail(f"Orno worker PID {pid} is still running")


def names_total_deadline(message: str, *, low: float, high: float) -> bool:
    """Whether the message states some number of seconds within [low, high]."""
    numbers = re.findall(r"\d+(?:\.\d+)?", message)
    return any(low <= float(number) <= high for number in numbers)


def never_called(_ctx: RunContext) -> None:
    pytest.fail("the hung worker never starts the callback")


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
class TestHungWorker:
    def test_run_timeout_raises_worker_timeout_and_kills_worker(
        self, hung_worker: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A slow handshake makes the total since spawn differ from the run timer.
        monkeypatch.setenv("ORNO_TEST_READY_DELAY", "1")

        async def scenario() -> None:
            began = time.monotonic()
            with pytest.raises(OrnoError) as failure:
                await _run_with_timeouts(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
                    timeout_secs=0.5,
                    timeouts=WorkerTimeouts(shutdown=0.3, terminate=0.3),
                )
            assert time.monotonic() - began < 5
            assert failure.value.kind == "worker_timeout"
            details = dict(failure.value.details or {})
            elapsed = details.pop("elapsed_secs", None)
            assert details == {
                "kind": "worker_timeout",
                "phase": "run",
                "timeout_secs": 0.5,
                "budget_secs": 5,
                "margin_secs": 60,
            }
            assert isinstance(elapsed, int | float)
            assert 1.4 <= elapsed < 4.5
            assert names_total_deadline(str(failure.value), low=1.4, high=4.5)
            await assert_process_gone(hung_worker)

        asyncio.run(scenario())

    def test_handshake_has_its_own_timeout(
        self, hung_worker: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ORNO_TEST_SILENT", "1")

        async def scenario() -> None:
            with pytest.raises(OrnoError, match="SDK session") as failure:
                await _run_with_timeouts(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
                    timeouts=WorkerTimeouts(shutdown=0.3, terminate=0.3, handshake=0.5),
                )
            assert failure.value.kind == "worker_timeout"
            details = dict(failure.value.details or {})
            elapsed = details.pop("elapsed_secs", None)
            assert details == {
                "kind": "worker_timeout",
                "phase": "handshake",
                "timeout_secs": 0.5,
            }
            assert isinstance(elapsed, int | float)
            assert 0.4 <= elapsed < 3
            assert names_total_deadline(str(failure.value), low=0.5, high=0.5)
            await assert_process_gone(hung_worker)

        asyncio.run(scenario())

    def test_cancelling_twice_during_close_kills_worker(
        self, hung_worker: Path
    ) -> None:
        async def scenario() -> None:
            task = asyncio.create_task(
                _run_with_timeouts(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
                    timeouts=WorkerTimeouts(shutdown=30, terminate=0.3),
                )
            )
            while not hung_worker.exists():
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.2)
            task.cancel()
            # The first cancellation leaves run() waiting for a graceful exit.
            await asyncio.sleep(0.3)
            assert not task.done()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)
            await assert_process_gone(hung_worker)

        asyncio.run(scenario())

    def test_rejects_an_invalid_timeout(self) -> None:
        with pytest.raises(ValueError, match="timeout_secs"):
            asyncio.run(run(lambda _: command_plan(), never_called, timeout_secs=0))


def test_invalid_plan_leaves_callback_unstarted() -> None:
    def callback(_ctx: RunContext) -> None:
        pytest.fail("Orno started the callback before validating the plan")

    with pytest.raises(OrnoError, match="timeout_secs"):
        asyncio.run(
            run(
                lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 0}},
                callback,
            )
        )


def test_callback_failure_has_a_terminal_event() -> None:
    events: list[EventEnvelope] = []

    def callback(_ctx: RunContext) -> None:
        raise ValueError("callback failed")

    with pytest.raises(OrnoError, match="callback failed"):
        asyncio.run(
            run(
                lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                callback,
                on_event=events.append,
            )
        )
    finished = events[-1]["event"]
    assert finished["type"] == "run_finished"
    assert finished["ok"] is False


def test_wall_clock_error_preserves_the_structured_failure() -> None:
    async def callback(_ctx: RunContext) -> None:
        await asyncio.Event().wait()

    with pytest.raises(OrnoError, match="wall_clock") as failure:
        asyncio.run(
            run(
                lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 1}},
                callback,
            )
        )
    assert failure.value.kind == "budget_exceeded"
    assert failure.value.details == {
        "kind": "budget_exceeded",
        "budget_kind": "wall_clock",
        "spend": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
    }


def test_mcp_startup_error_preserves_failure_before_callback(tmp_path: Path) -> None:
    def plan(_ctx: PlanContext) -> PlanSpec:
        return {
            "budget": {"max_agent_calls": 1, "timeout_secs": 5},
            "agents": {
                "user": {
                    "model": "m",
                    "provider": "openai",
                    "allowed_tools": ["mcp.missing.*"],
                    "policy": {
                        "max_iterations": 1,
                        "max_total_tokens": 1000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_network": True,
                        "allow_mutations": True,
                    },
                }
            },
            "mcp_servers": {
                "missing": {
                    "transport": "stdio",
                    "command": [str(tmp_path / "missing-mcp")],
                }
            },
        }

    def callback(_ctx: RunContext) -> None:
        pytest.fail("Orno started the callback after MCP startup failed")

    with pytest.raises(OrnoError, match="missing") as failure:
        asyncio.run(run(plan, callback))
    assert failure.value.kind == "mcp_server_failed"
    assert failure.value.details is not None
    assert failure.value.details["server"] == "missing"


def _notes_transcript() -> list[JsonValue]:
    """A fresh four-role transcript, so no test sees another's mutation."""
    return [
        {"role": "user", "content": "Read notes.txt"},
        {
            "role": "tool_calls",
            "calls": [
                {
                    "call_id": "c1",
                    "fn_name": "Read",
                    "fn_arguments": {"path": "notes.txt"},
                }
            ],
            "reasoning": [{"type": "thinking", "text": "open the file"}],
        },
        {"role": "tool_result", "call_id": "c1", "content": "ship on Friday"},
        {"role": "assistant", "content": "The notes say ship on Friday."},
    ]


class _FakeEngine:
    """Answers each agent call with the queued result and keeps every request."""

    def __init__(self) -> None:
        self.requests: list[CallRequest] = []
        self.results: list[JsonValue] = []

    def reply(self, **extra: JsonValue) -> None:
        result: dict[str, JsonValue] = {
            "text": "done",
            "json": None,
            "state": {},
            "usage": {"input_tokens": 3, "output_tokens": 1},
            "finish_reason": "stop",
        }
        result.update(extra)
        self.results.append(result)

    async def __call__(
        self, request: CallRequest, *, on_delta: DeltaCallback | None = None
    ) -> JsonValue:
        self.requests.append(request)
        return self.results.pop(0)

    def payload(self, index: int = 0) -> dict[str, JsonValue]:
        # The worker sends payloads as JSON, so compare what would cross the wire.
        decoded: JsonValue = json.loads(json.dumps(self.requests[index]["payload"]))
        assert isinstance(decoded, dict)
        return decoded


def _ask_review(
    ctx: RunContext, prompt: str, **options: Unpack[AgentOptions]
) -> AgentResult:
    return asyncio.run(ctx.agent["review"](prompt, **options))


class TestAgentHistory:
    @pytest.fixture
    def engine(self) -> _FakeEngine:
        return _FakeEngine()

    @pytest.fixture
    def ctx(self, engine: _FakeEngine) -> RunContext:
        plan: PlanSpec = {
            "budget": {"max_agent_calls": 2, "timeout_secs": 5},
            "agents": {
                "review": {
                    "model": "m",
                    "provider": "openai",
                    "policy": {
                        "max_iterations": 2,
                        "max_total_tokens": 1000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_network": False,
                        "allow_mutations": False,
                        "max_parse_retries": 0,
                    },
                }
            },
        }
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_test"))
        return create_run_context(base, plan, engine)

    def test_history_is_sent_in_the_payload(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply()
        history: list[ChatMessage] = [
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi"},
        ]
        _ask_review(ctx, "and then?", history=history)
        payload = engine.payload()
        assert payload["history"] == history
        assert payload["prompt"] == "and then?"

    def test_an_empty_history_is_still_sent(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply()
        _ask_review(ctx, "hello", history=[])
        assert engine.payload()["history"] == []

    def test_a_call_without_history_sends_no_history_key(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply()
        _ask_review(ctx, "hello")
        assert "history" not in engine.payload()

    def test_result_exposes_the_transcript_in_order(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply(transcript=_notes_transcript())
        result = _ask_review(ctx, "Read notes.txt")
        assert result.transcript == tuple(_notes_transcript())

    def test_a_result_without_transcript_has_an_empty_one(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply()
        assert _ask_review(ctx, "hello").transcript == ()

    def test_a_transcript_continues_as_the_next_history(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply(transcript=_notes_transcript())
        engine.reply(text="Friday it is.")
        first = _ask_review(ctx, "Read notes.txt")
        second = _ask_review(ctx, "", history=first.transcript)
        payload = engine.payload(1)
        assert payload["history"] == _notes_transcript()
        assert payload["prompt"] == ""
        assert second.text == "Friday it is."

    @pytest.mark.parametrize(
        "transcript",
        [
            pytest.param("not a list", id="string"),
            pytest.param(
                {"role": "user", "content": "an object, not a list"}, id="object"
            ),
            pytest.param(
                [{"role": "system", "content": "unknown role"}], id="unknown-role"
            ),
            pytest.param(
                [
                    {
                        "role": "tool_calls",
                        "calls": [{"fn_name": "Read", "fn_arguments": {}}],
                    }
                ],
                id="call-without-call-id",
            ),
            pytest.param(
                [{"role": "user", "content": ["not", "a", "string"]}],
                id="non-string-content",
            ),
        ],
    )
    def test_a_malformed_transcript_is_rejected(
        self, ctx: RunContext, engine: _FakeEngine, transcript: JsonValue
    ) -> None:
        engine.reply(transcript=transcript)
        with pytest.raises(OrnoError, match="transcript"):
            _ask_review(ctx, "hello")


class TestUnknownCallNames:
    @pytest.fixture
    def ctx(self) -> RunContext:
        agent = review_plan("http://127.0.0.1:9/v1")["agents"]["review"]
        plan: PlanSpec = {
            "budget": {"max_agent_calls": 1, "timeout_secs": 5},
            "agents": {"a": agent, "b": agent},
            "commands": {
                "build": {"argv": ["make"]},
                "test": {"argv": ["make", "test"]},
            },
        }
        base = PlanContext(env={}, run=RunInfo(id="run_names"))
        return create_run_context(base, plan, _FakeEngine())

    def test_an_unknown_agent_lists_the_declared_ones(self, ctx: RunContext) -> None:
        with pytest.raises(KeyError) as failure:
            ctx.agent["x"]
        assert failure.value.args == ("unknown agent 'x'; declared: a, b",)

    def test_an_unknown_command_lists_the_declared_ones(self, ctx: RunContext) -> None:
        with pytest.raises(KeyError) as failure:
            ctx.cmd["deploy"]
        assert failure.value.args == (
            "unknown command 'deploy'; declared: build, test",
        )

    def test_the_tables_stay_read_only_mappings(self, ctx: RunContext) -> None:
        assert list(ctx.agent) == ["a", "b"]
        assert "build" in ctx.cmd
        assert "x" not in ctx.agent
        assert ctx.agent.get("x") is None
        assert callable(ctx.cmd["test"])
        with pytest.raises(TypeError):
            ctx.agent["x"] = ctx.agent["a"]  # type: ignore[index]


def fake_llm_plan(
    base_url: str,
    *,
    model: str = "claude-test",
    max_total_tokens: int | None = None,
) -> PlanSpec:
    return {
        "budget": {
            "max_agent_calls": 1,
            "timeout_secs": 30,
            "max_total_tokens": max_total_tokens,
        },
        "agents": {
            "helper": {
                "provider": "anthropic",
                "model": model,
                "base_url": base_url,
                "policy": {
                    "max_iterations": 2,
                    "max_total_tokens": 10_000,
                    "max_tool_calls": 1,
                    "max_subagent_depth": 0,
                    "allow_network": False,
                    "allow_mutations": False,
                    "max_parse_retries": 0,
                },
            }
        },
    }


class FakeLlmRun:
    """Runs one `helper` call against a FakeLlm and keeps what the callback saw."""

    def __init__(self, cwd: Path) -> None:
        self.cwd = cwd
        self.results: list[AgentResult] = []
        self.call_errors: list[OrnoError] = []
        self.events: list[EventEnvelope] = []

    def ask(
        self,
        plan: Callable[[str], PlanSpec],
        usage: FakeUsage,
        tool_calls: list[FakeToolCall] | None = None,
    ) -> RunResult[None]:
        async def callback(ctx: RunContext) -> None:
            try:
                self.results.append(await ctx.agent["helper"]("Count."))
            except OrnoError as error:
                self.call_errors.append(error)

        async def scenario() -> RunResult[None]:
            async with FakeLlm() as fake:
                if tool_calls is None:
                    fake.reply(text="counted", usage=usage)
                else:
                    fake.reply(tool_calls=tool_calls, usage=usage)
                spec = plan(fake.base_url)
                return await run(
                    lambda _: spec, callback, cwd=self.cwd, on_event=self.events.append
                )

        return asyncio.run(scenario())

    def run_usage(self) -> JsonValue:
        finished = self.events[-1]["event"]
        assert finished["type"] == "run_finished"
        return finished["usage"]


@pytest.fixture
def fake_llm_run(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeLlmRun:
    # The fake needs no API key; keep one from the developer's shell away from the worker.
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    return FakeLlmRun(tmp_path)


def spend_of(error: OrnoError) -> dict[str, JsonValue]:
    spend = (error.details or {}).get("spend")
    assert isinstance(spend, dict), f"no spend in {error.details!r}"
    return spend


class TestRunSpend:
    def test_token_budget_breach_error_carries_the_run_spend(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            fake_llm_run.ask(
                lambda url: fake_llm_plan(url, max_total_tokens=20),
                {"input_tokens": 30, "output_tokens": 12},
            )

        assert failure.value.kind == "budget_exceeded"
        details = failure.value.details or {}
        assert details["kind"] == "budget_exceeded"
        assert details["budget_kind"] == "tokens"
        spend = spend_of(failure.value)
        total = spend["total_tokens"]
        assert isinstance(total, int)
        assert total > 0
        # The call that crossed the limit was paid for in full.
        assert (spend["input_tokens"], spend["output_tokens"], total) == (30, 12, 42)
        assert spend == fake_llm_run.run_usage()

    def test_node_failure_error_carries_no_spend(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        # Node-failure replies carry no usage, so there is no spend to report.
        fake_llm_run.ask(
            fake_llm_plan,
            {"input_tokens": 5, "output_tokens": 2},
            tool_calls=[{"name": "Unlisted", "input": {}}],
        )

        [error] = fake_llm_run.call_errors
        assert error.kind == "tool_denied"
        assert "spend" not in (error.details or {})

    def test_successful_run_result_exposes_run_usage(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        result = fake_llm_run.ask(
            fake_llm_plan, {"input_tokens": 11, "output_tokens": 7}
        )

        assert result.usage["input_tokens"] == 11
        assert result.usage["output_tokens"] == 7
        assert result.usage["total_tokens"] == 18
        assert result.usage == fake_llm_run.run_usage()

    def test_successful_run_usage_keeps_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        result = fake_llm_run.ask(
            fake_llm_plan,
            {
                "input_tokens": 11,
                "output_tokens": 7,
                "cache_creation_input_tokens": 3,
                "cache_read_input_tokens": 2,
            },
        )

        # genai folds both cache counts into the prompt side: 11 + 3 + 2.
        assert result.usage["input_tokens"] == 16
        assert result.usage.get("cache_read_tokens") == 2
        assert result.usage.get("cache_write_tokens") == 3
        assert result.usage == fake_llm_run.run_usage()


class TestAgentResultUsageAndEffort:
    def test_agent_usage_reports_total_and_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(
            fake_llm_plan,
            {
                "input_tokens": 11,
                "output_tokens": 7,
                "cache_creation_input_tokens": 3,
                "cache_read_input_tokens": 2,
            },
        )

        [result] = fake_llm_run.results
        usage = result.usage
        assert (usage.input_tokens, usage.output_tokens) == (16, 7)
        assert usage.total_tokens == 23
        assert (usage.cache_read_tokens, usage.cache_write_tokens) == (2, 3)

    def test_agent_usage_without_cache_reports_no_cache_counts(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(fake_llm_plan, {"input_tokens": 11, "output_tokens": 7})

        [result] = fake_llm_run.results
        assert result.usage.total_tokens == 18
        assert result.usage.cache_read_tokens is None
        assert result.usage.cache_write_tokens is None

    def test_agent_effort_is_none_without_an_effort(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        fake_llm_run.ask(fake_llm_plan, {"input_tokens": 1, "output_tokens": 1})

        [result] = fake_llm_run.results
        assert result.effort is None

    def test_agent_effort_reports_requested_and_resolved_levels(
        self, fake_llm_run: FakeLlmRun
    ) -> None:
        def plan(base_url: str) -> PlanSpec:
            # A model the transport knows, so the requested level resolves.
            spec = fake_llm_plan(base_url, model="claude-opus-4-5")
            spec["agents"]["helper"]["effort"] = "HIGH"
            return spec

        fake_llm_run.ask(plan, {"input_tokens": 1, "output_tokens": 1})

        [result] = fake_llm_run.results
        assert result.effort == {"requested": "HIGH", "resolved": "high"}


class TestAgentResultUsageParsing:
    @pytest.fixture
    def engine(self) -> _FakeEngine:
        return _FakeEngine()

    @pytest.fixture
    def ctx(self, engine: _FakeEngine) -> RunContext:
        plan = review_plan("http://127.0.0.1:9/v1")
        base = PlanContext(env={}, run=RunInfo(id="run_sdk_usage"))
        return create_run_context(base, plan, engine)

    @pytest.mark.parametrize(
        "effort",
        [
            pytest.param({}, id="effort_absent"),
            pytest.param({"effort": None}, id="effort_null"),
        ],
    )
    def test_usage_from_a_2_3_tape_has_no_total_or_cache_counts(
        self, ctx: RunContext, engine: _FakeEngine, effort: dict[str, JsonValue]
    ) -> None:
        engine.reply(usage={"input_tokens": 3, "output_tokens": 1}, **effort)
        result = _ask_review(ctx, "hello")
        assert result.effort is None
        assert (result.usage.input_tokens, result.usage.output_tokens) == (3, 1)
        assert result.usage.total_tokens is None
        assert result.usage.cache_read_tokens is None
        assert result.usage.cache_write_tokens is None

    def test_usage_keeps_a_zero_cache_count_apart_from_none(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply(
            usage={
                "input_tokens": 10,
                "output_tokens": 5,
                "total_tokens": 13,
                "cache_read_tokens": 4,
                "cache_write_tokens": 0,
            }
        )
        usage = _ask_review(ctx, "hello").usage
        assert usage.total_tokens == 13
        assert usage.cache_read_tokens == 4
        assert usage.cache_write_tokens == 0

    def test_effort_resolution_is_parsed(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply(effort={"requested": "LOW", "resolved": None})
        assert _ask_review(ctx, "hello").effort == {
            "requested": "LOW",
            "resolved": None,
        }

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            pytest.param("total_tokens", "13", id="total_tokens_string"),
            pytest.param("cache_read_tokens", True, id="cache_read_bool"),
            pytest.param("cache_write_tokens", 1.5, id="cache_write_float"),
        ],
    )
    def test_a_malformed_usage_count_is_rejected(
        self, ctx: RunContext, engine: _FakeEngine, key: str, value: JsonValue
    ) -> None:
        engine.reply(usage={"input_tokens": 3, "output_tokens": 1, key: value})
        with pytest.raises(OrnoError, match=key):
            _ask_review(ctx, "hello")

    def test_a_malformed_effort_is_rejected(
        self, ctx: RunContext, engine: _FakeEngine
    ) -> None:
        engine.reply(effort="HIGH")
        with pytest.raises(OrnoError, match="effort"):
            _ask_review(ctx, "hello")


@pytest.mark.skipif(
    os.name != "posix", reason="POSIX inherited pipes and process groups"
)
@pytest.mark.parametrize(
    "escaped", [False, True], ids=["worker-group", "escaped-group"]
)
def test_shutdown_drains_inherited_pipes_with_a_bound(
    stub_worker: Callable[[str], Path], monkeypatch: pytest.MonkeyPatch, escaped: bool
) -> None:
    descendant = """
import signal, sys, time
from pathlib import Path
def terminate(*_args):
    Path("terminated").touch()
    sys.exit(0)
signal.signal(signal.SIGTERM, terminate)
Path("child-ready").touch()
while not Path("release-child").exists():
    time.sleep(0.02)
Path("child-exited").touch()
"""
    worker = stub_worker(
        f"""
import subprocess, sys, time
from pathlib import Path
subprocess.Popen([sys.executable, "-c", {descendant!r}], cwd=Path(__file__).parent,
                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                 start_new_session={escaped!r})
while not Path(__file__).with_name("child-ready").exists():
    time.sleep(0.02)
print('{{"type":"ready","run_id":"run_stub","version":"3.0.0","protocol":1}}', flush=True)
sys.stdin.readline()
print('{{"type":"started"}}', flush=True)
sys.stdin.readline()
print("worker final diagnostic", file=sys.stderr, flush=True)
sys.exit(23)
"""
    )

    async def scenario() -> None:
        try:
            async with asyncio.timeout(3):
                with pytest.raises(OrnoError, match="worker final diagnostic"):
                    await _run_with_timeouts(
                        lambda _: command_plan(),
                        lambda _: "done",
                        timeouts=WorkerTimeouts(shutdown=0.2, terminate=0.2, kill=0.2),
                    )
            assert (worker / "child-ready").is_file()
            assert (worker / "terminated").exists() is not escaped
        finally:
            (worker / "release-child").touch()
            if escaped and (worker / "child-ready").exists():
                async with asyncio.timeout(3):
                    while not (worker / "child-exited").exists():
                        await asyncio.sleep(0.02)

    asyncio.run(scenario())


@pytest.mark.skipif(os.name != "posix", reason="POSIX stub worker")
@pytest.mark.parametrize("user_failure", [False, True], ids=["finish", "fail"])
def test_worker_diagnostic_wins_when_input_breaks(
    stub_worker: Callable[[str], Path], user_failure: bool
) -> None:
    stub_worker(
        """
import os, sys, time
print('{"type":"ready","run_id":"run_stub","version":"3.0.0","protocol":1}', flush=True)
sys.stdin.readline()
os.close(0)
print('{"type":"started"}', flush=True)
time.sleep(0.3)
print("worker input failure diagnostic", file=sys.stderr, flush=True)
sys.exit(9)
"""
    )
    user_error = ValueError("callback failed")

    async def callback(_ctx: RunContext) -> str:
        await asyncio.sleep(0.1)
        if user_failure:
            raise user_error
        return "done"

    with pytest.raises(OrnoError, match="worker input failure diagnostic") as failed:
        asyncio.run(run(lambda _: command_plan(), callback, timeout_secs=3))
    assert failed.value.__cause__ is (user_error if user_failure else None)


def _encode_line(payload: Mapping[str, object]) -> bytes:
    return (json.dumps(payload) + "\n").encode("utf-8")


class TestRefusalAndPreStartProtocol:
    def test_decode_valid_and_future_refused_frames(self) -> None:
        known = decode_frame(
            _encode_line(
                {
                    "type": "refused",
                    "kind": "tape_identity",
                    "message": "workflow mismatch",
                }
            )
        )
        assert known == {
            "type": "refused",
            "kind": "tape_identity",
            "message": "workflow mismatch",
        }

        future = decode_frame(
            _encode_line(
                {
                    "type": "refused",
                    "kind": "future_gate",
                    "message": "blocked by future gate",
                }
            )
        )
        assert future == {
            "type": "refused",
            "kind": "future_gate",
            "message": "blocked by future gate",
        }

    @pytest.mark.parametrize(
        "payload",
        [
            pytest.param(
                {"type": "refused", "kind": "", "message": "oops"}, id="empty-kind"
            ),
            pytest.param(
                {"type": "refused", "kind": "tape_io", "message": ""},
                id="empty-message",
            ),
            pytest.param(
                {"type": "refused", "kind": 42, "message": "oops"},
                id="non-string-kind",
            ),
            pytest.param(
                {"type": "refused", "kind": "tape_io", "message": 42},
                id="non-string-message",
            ),
            pytest.param({"type": "refused", "kind": "tape_io"}, id="missing-message"),
            pytest.param({"type": "refused", "message": "oops"}, id="missing-kind"),
        ],
    )
    def test_decode_malformed_refused_frame_raises_protocol_error(
        self, payload: dict[str, object]
    ) -> None:
        with pytest.raises(OrnoError) as failure:
            decode_frame(_encode_line(payload))
        assert failure.value.kind == "protocol"
        assert failure.value.details == {"kind": "protocol"}

    def test_decode_ready_env_valid_and_malformed(self) -> None:
        valid = decode_frame(
            _encode_line(
                {
                    "type": "ready",
                    "protocol": 1,
                    "run_id": "run_env",
                    "version": "3.0.0",
                    "capabilities": ["tape"],
                    "env": {"A": "1"},
                }
            )
        )
        assert valid["type"] == "ready"
        assert cast(Mapping[str, object], valid).get("env") == {"A": "1"}

        for bad_env in (["A"], "A=1", 123, {"A": 1}, {"A": None}, None):
            with pytest.raises(OrnoError) as failure:
                decode_frame(
                    _encode_line(
                        {
                            "type": "ready",
                            "protocol": 1,
                            "run_id": "run_env",
                            "version": "3.0.0",
                            "env": bad_env,
                        }
                    )
                )
            assert failure.value.kind == "protocol"
            assert failure.value.details == {"kind": "protocol"}

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    @pytest.mark.parametrize(
        ("kind", "message"),
        [
            pytest.param("invalid_options", "conflicting flags", id="known-kind"),
            pytest.param("future_gate", "blocked by future gate", id="unknown-kind"),
        ],
    )
    def test_pre_ready_refused_raises_before_plan_or_callback(
        self, stub_worker: Callable[[str], Path], kind: str, message: str
    ) -> None:
        stub_worker(
            f"""
import json, sys
print(json.dumps({{"type": "refused", "kind": {kind!r}, "message": {message!r}}}), flush=True)
sys.exit(1)
"""
        )
        plan_calls = 0
        callback_calls = 0

        def plan(_ctx: PlanContext) -> PlanSpec:
            nonlocal plan_calls
            plan_calls += 1
            return {"budget": {"max_agent_calls": 1, "timeout_secs": 5}}

        def callback(_ctx: RunContext) -> str:
            nonlocal callback_calls
            callback_calls += 1
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(plan, callback))
        assert str(failure.value) == message
        assert failure.value.kind == kind
        assert failure.value.details == {"kind": kind}
        assert plan_calls == 0
        assert callback_calls == 0

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    def test_post_ready_pre_started_refused_runs_plan_but_not_callback(
        self, stub_worker: Callable[[str], Path]
    ) -> None:
        stub_worker(
            """
import json, sys
print(json.dumps({"type": "ready", "protocol": 1, "run_id": "run_ref", "version": "3.0.0", "env": {"A": "1"}}), flush=True)
sys.stdin.readline()
print(json.dumps({"type": "refused", "kind": "preflight_failed", "message": "missing git repo"}), flush=True)
sys.exit(1)
"""
        )
        plan_calls = 0
        callback_calls = 0

        def plan(_ctx: PlanContext) -> PlanSpec:
            nonlocal plan_calls
            plan_calls += 1
            return {"budget": {"max_agent_calls": 1, "timeout_secs": 5}}

        def callback(_ctx: RunContext) -> str:
            nonlocal callback_calls
            callback_calls += 1
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(plan, callback))
        assert str(failure.value) == "missing git repo"
        assert failure.value.kind == "preflight_failed"
        assert failure.value.details == {"kind": "preflight_failed"}
        assert plan_calls == 1
        assert callback_calls == 0

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    def test_refused_after_started_raises_protocol_error(
        self, stub_worker: Callable[[str], Path]
    ) -> None:
        stub_worker(
            """
import json, sys
print(json.dumps({"type": "ready", "protocol": 1, "run_id": "run_late", "version": "3.0.0"}), flush=True)
sys.stdin.readline()
print(json.dumps({"type": "started"}), flush=True)
print(json.dumps({"type": "refused", "kind": "tape_io", "message": "too late"}), flush=True)
sys.exit(1)
"""
        )

        async def callback(_ctx: RunContext) -> None:
            await asyncio.Event().wait()

        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(budget_plan, callback))
        assert failure.value.kind == "protocol"

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    @pytest.mark.parametrize(
        "with_event", [True, False], ids=["with-event", "no-event"]
    )
    def test_finished_false_before_started_fails_cleanly_without_callback(
        self, stub_worker: Callable[[str], Path], with_event: bool
    ) -> None:
        event_line = (
            'print(json.dumps({"type": "event", "event": {"schema_version": 10, "seq": 1, '
            '"timestamp": "2026-12-22T00:00:00Z", "event": {"type": "run_finished", '
            '"run_id": "run_fin", "ok": False, "failed_nodes": [], '
            '"error": {"kind": "mcp_server_failed", "server": "fixture", "reason": "handshake failed"}, '
            '"usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}}}}), flush=True)'
            if with_event
            else ""
        )
        error_msg = (
            "could not start mcp server" if with_event else "run was interrupted"
        )
        stub_worker(
            f"""
import json, sys
print(json.dumps({{"type": "ready", "protocol": 1, "run_id": "run_fin", "version": "3.0.0"}}), flush=True)
sys.stdin.readline()
{event_line}
print(json.dumps({{"type": "finished", "ok": False, "error": {error_msg!r}}}), flush=True)
sys.exit(1)
"""
        )
        callback_calls = 0

        def callback(_ctx: RunContext) -> str:
            nonlocal callback_calls
            callback_calls += 1
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(budget_plan, callback))
        assert callback_calls == 0
        assert error_msg in str(failure.value)
        if with_event:
            assert failure.value.kind == "mcp_server_failed"
            assert failure.value.details == {
                "kind": "mcp_server_failed",
                "server": "fixture",
                "reason": "handshake failed",
                "spend": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
            }
        else:
            assert failure.value.kind != "protocol"

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    def test_finished_true_before_started_raises_protocol_error(
        self, stub_worker: Callable[[str], Path]
    ) -> None:
        stub_worker(
            """
import json, sys
print(json.dumps({"type": "ready", "protocol": 1, "run_id": "run_fin", "version": "3.0.0"}), flush=True)
sys.stdin.readline()
print(json.dumps({"type": "finished", "ok": True}), flush=True)
sys.exit(0)
"""
        )
        callback_calls = 0

        def callback(_ctx: RunContext) -> str:
            nonlocal callback_calls
            callback_calls += 1
            return "never"

        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(budget_plan, callback))
        assert callback_calls == 0
        assert failure.value.kind == "protocol"

    @pytest.mark.skipif(os.name == "nt", reason="shebang stub worker")
    def test_ready_env_valid_runs_and_malformed_raises_protocol_error(
        self, stub_worker: Callable[[str], Path]
    ) -> None:
        stub_worker(
            """
import json, sys
print(json.dumps({"type": "ready", "protocol": 1, "run_id": "run_env", "version": "3.0.0", "env": {"A": "1"}}), flush=True)
sys.stdin.readline()
print(json.dumps({"type": "started"}), flush=True)
sys.stdin.readline()
print(json.dumps({"type": "event", "event": {"schema_version": 10, "seq": 1, "timestamp": "2026-12-22T00:00:00Z", "event": {"type": "run_finished", "run_id": "run_env", "ok": True, "failed_nodes": [], "output": "ok", "usage": {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}}}}), flush=True)
print(json.dumps({"type": "finished", "ok": True}), flush=True)
"""
        )
        assert asyncio.run(run(budget_plan, lambda _: "ok")).output == "ok"

        stub_worker(
            """
import json, sys
print(json.dumps({"type": "ready", "protocol": 1, "run_id": "run_env", "version": "3.0.0", "env": {"A": 1}}), flush=True)
sys.exit(0)
"""
        )
        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(budget_plan, never_called))
        assert failure.value.kind == "protocol"
