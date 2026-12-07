import asyncio
import json
import os
import sys
import threading
import time
from collections.abc import Iterator, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import assert_type

import pytest

from orno import (
    EventEnvelope,
    OrnoError,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    is_reported_usage,
    run,
    secret,
)


def command_plan(*args: str) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 5},
        "commands": {"python": {"argv": [sys.executable, *args]}},
    }


@pytest.fixture(autouse=True)
def native_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    if os.environ.get("ORNO_BINARY"):
        return
    name = "orno.exe" if os.name == "nt" else "orno"
    binary = Path(__file__).resolve().parents[2] / "target" / "debug" / name
    if binary.is_file():
        monkeypatch.setenv("ORNO_BINARY", str(binary))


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


def test_worker_environment_is_explicit_and_separate_from_pipeline_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = "ORNO_TEST_WORKER_TOKEN"
    inherited = "inherited-token"
    overridden = "explicit-worker-token"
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
        return int(result.stdout), overridden

    required_env: dict[str, str] = {}
    if os.name == "nt":
        required_env["SystemRoot"] = os.environ["SystemRoot"]

    assert asyncio.run(
        run(plan, callback, env={"INPUT": "pipeline value"}, secrets=[name])
    ).output[0] == len(inherited)
    assert asyncio.run(
        run(
            plan,
            callback,
            env={"INPUT": "pipeline value"},
            secrets=[name],
            worker_env={**required_env, name: overridden},
            on_event=events.append,
        )
    ).output == (len(overridden), overridden)
    assert events[-1]["event"]["output"] == [len(overridden), "***"]
    assert overridden not in str(events)
    assert os.environ[name] == inherited

    # An empty mapping is still an explicit environment. A host credential
    # cannot leak in just because the allowlist contains other variables.
    for worker_env in (required_env, {**required_env, "INPUT": "worker value"}):
        with pytest.raises(OrnoError, match=f"secret `{name}` has no value") as failure:
            asyncio.run(
                run(
                    plan,
                    callback,
                    env={"INPUT": "pipeline value"},
                    secrets=[name],
                    worker_env=worker_env,
                )
            )
        assert failure.value.kind is None
        assert failure.value.details is None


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


def test_outputs_keep_callback_shape_and_redact_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    credential = "sdk-secret-test-value-123456"
    secret_names: Sequence[str] = ("SDK_SECRET",)
    monkeypatch.setenv("SDK_SECRET", credential)
    events: list[EventEnvelope] = []

    result = asyncio.run(
        run(
            lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
            lambda _: {credential: credential},
            secrets=secret_names,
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
                    "on_parse_error": "fail",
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
                    "on_parse_error": "fail",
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
if os.environ.get("ORNO_TEST_SILENT") != "1":
    sys.stdout.write(json.dumps({"type": "ready", "run_id": "run_hung"}) + "\\n")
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
    monkeypatch.setattr("orno._run._SHUTDOWN_TIMEOUT", 0.3)
    monkeypatch.setattr("orno._run._TERMINATE_TIMEOUT", 0.3)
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


def never_called(_ctx: RunContext) -> None:
    pytest.fail("the hung worker never starts the callback")


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
class TestHungWorker:
    def test_run_timeout_raises_worker_timeout_and_kills_worker(
        self, hung_worker: Path
    ) -> None:
        async def scenario() -> None:
            began = time.monotonic()
            with pytest.raises(OrnoError, match=r"0\.5") as failure:
                await run(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
                    timeout_secs=0.5,
                )
            assert time.monotonic() - began < 4
            assert failure.value.kind == "worker_timeout"
            assert failure.value.details == {
                "kind": "worker_timeout",
                "timeout_secs": 0.5,
            }
            await assert_process_gone(hung_worker)

        asyncio.run(scenario())

    def test_handshake_has_its_own_timeout(
        self, hung_worker: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ORNO_TEST_SILENT", "1")
        monkeypatch.setattr("orno._run._HANDSHAKE_TIMEOUT", 0.5)

        async def scenario() -> None:
            with pytest.raises(OrnoError, match="SDK session") as failure:
                await run(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
                )
            assert failure.value.kind == "worker_timeout"
            await assert_process_gone(hung_worker)

        asyncio.run(scenario())

    def test_cancelling_twice_during_close_kills_worker(
        self, hung_worker: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("orno._run._SHUTDOWN_TIMEOUT", 30)

        async def scenario() -> None:
            task = asyncio.create_task(
                run(
                    lambda _: {"budget": {"max_agent_calls": 1, "timeout_secs": 5}},
                    never_called,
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
                        "on_parse_error": "fail",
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
