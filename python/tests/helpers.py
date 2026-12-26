"""Shared plans, helpers, and stubs used across Python SDK test suites."""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from orno import (
    EventEnvelope,
    JsonValue,
    PlanContext,
    PlanSpec,
    RunContext,
    RunResult,
    run,
)

if TYPE_CHECKING:
    from orno._protocol import CallRequest, DeltaCallback


def command_plan(*args: str) -> PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 5},
        "commands": {"python": {"argv": [sys.executable, *args]}},
    }


def budget_plan(_ctx: PlanContext) -> PlanSpec:
    return {"budget": {"max_agent_calls": 1, "timeout_secs": 5}}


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


def isolated_worker_env() -> dict[str, str]:
    """An explicit worker environment holding only what the OS needs to start it."""
    required_env: dict[str, str] = {}
    if os.name == "nt":
        required_env["SystemRoot"] = os.environ["SystemRoot"]
    return required_env


def read_frame(path: Path) -> dict[str, JsonValue]:
    frame: JsonValue = json.loads(path.read_text())
    assert isinstance(frame, dict)
    return frame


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


class FakeEngine:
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
