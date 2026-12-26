import asyncio
import json
import logging
import os
import threading
from collections.abc import Iterator, Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MappingProxyType
from typing import assert_type, cast

import pytest

from helpers import (
    budget_plan,
    command_plan,
    isolated_worker_env as build_isolated_worker_env,
    never_called,
    review_plan,
)
from orno import (
    EventEnvelope,
    JsonValue,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    is_reported_usage,
    run,
    secret,
)
from orno._protocol import encode_frame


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
    return build_isolated_worker_env()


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
