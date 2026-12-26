"""Protocol lifecycle, start-frame, refusal, and hung-worker tests."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
import time
import warnings
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from fake_worker import (
    ScriptedWorker,
    install_fake_worker,
    run_finished_event,
)
from helpers import (
    RunFinishedStub,
    assert_process_gone,
    budget_plan,
    command_plan,
    names_total_deadline,
    never_called,
    read_frame,
)
from orno import JsonValue, OrnoError, PlanContext, PlanSpec, RunContext, run
from orno._protocol import decode_frame
from orno._run import _run_with_timeouts
from orno._worker import WorkerTimeouts


@pytest.fixture
def start_frame(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a stub worker that saves the start frame to the returned path."""
    install_fake_worker(monkeypatch, tmp_path, "start_frame")
    frame = tmp_path / "start.json"
    monkeypatch.setenv("ORNO_TEST_START_FILE", str(frame))
    return frame


@pytest.fixture
def stalled_start_worker(
    start_frame: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Path:
    pid_file = tmp_path / "worker.pid"
    monkeypatch.setenv("ORNO_TEST_STALLED_START_PID", str(pid_file))
    return pid_file


@pytest.fixture
def run_finished_stub(
    start_frame: Path, monkeypatch: pytest.MonkeyPatch
) -> RunFinishedStub:
    return RunFinishedStub(monkeypatch)


@pytest.fixture
def hung_worker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point ORNO_BINARY at a worker that ignores stdin EOF and SIGTERM."""
    install_fake_worker(monkeypatch, tmp_path, "hung")
    pid_file = tmp_path / "worker.pid"
    monkeypatch.setenv("ORNO_TEST_PID_FILE", str(pid_file))
    return pid_file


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
        from orno import EventEnvelope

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
        from orno import EventEnvelope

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


@pytest.mark.skipif(
    os.name != "posix", reason="POSIX inherited pipes and process groups"
)
@pytest.mark.parametrize(
    "escaped", [False, True], ids=["worker-group", "escaped-group"]
)
def test_shutdown_drains_inherited_pipes_with_a_bound(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, escaped: bool
) -> None:
    worker = install_fake_worker(
        monkeypatch, tmp_path, "inherited_pipes", {"escaped": escaped}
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
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, user_failure: bool
) -> None:
    (
        ScriptedWorker()
        .ready(run_id="run_stub", version="3.0.0")
        .read()
        .close_stdin()
        .started()
        .sleep(0.3)
        .stderr("worker input failure diagnostic")
        .exit(9)
        .install(monkeypatch, tmp_path)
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
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        kind: str,
        message: str,
    ) -> None:
        ScriptedWorker().refused(kind, message).exit(1).install(monkeypatch, tmp_path)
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
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (
            ScriptedWorker()
            .ready(run_id="run_ref", version="3.0.0", env={"A": "1"})
            .read()
            .refused("preflight_failed", "missing git repo")
            .exit(1)
            .install(monkeypatch, tmp_path)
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
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (
            ScriptedWorker()
            .ready(run_id="run_late", version="3.0.0")
            .read()
            .started()
            .refused("tape_io", "too late")
            .exit(1)
            .install(monkeypatch, tmp_path)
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
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, with_event: bool
    ) -> None:
        error_msg = (
            "could not start mcp server" if with_event else "run was interrupted"
        )
        script = ScriptedWorker().ready(run_id="run_fin", version="3.0.0").read()
        if with_event:
            script.send(
                run_finished_event(
                    run_id="run_fin",
                    ok=False,
                    error={
                        "kind": "mcp_server_failed",
                        "server": "fixture",
                        "reason": "handshake failed",
                    },
                    timestamp="2026-12-22T00:00:00Z",
                )
            )
        script.finished(ok=False, error=error_msg).exit(1).install(
            monkeypatch, tmp_path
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
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (
            ScriptedWorker()
            .ready(run_id="run_fin", version="3.0.0")
            .read()
            .finished(ok=True)
            .exit(0)
            .install(monkeypatch, tmp_path)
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
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (
            ScriptedWorker()
            .ready(run_id="run_env", version="3.0.0", env={"A": "1"})
            .read()
            .started()
            .read()
            .send(
                run_finished_event(
                    run_id="run_env",
                    output="ok",
                    timestamp="2026-12-22T00:00:00Z",
                )
            )
            .finished(ok=True)
            .install(monkeypatch, tmp_path)
        )
        assert asyncio.run(run(budget_plan, lambda _: "ok")).output == "ok"

        (
            ScriptedWorker()
            .ready(run_id="run_env", version="3.0.0", env={"A": 1})
            .exit(0)
            .install(monkeypatch, tmp_path)
        )
        with pytest.raises(OrnoError) as failure:
            asyncio.run(run(budget_plan, never_called))
        assert failure.value.kind == "protocol"
