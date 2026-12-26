"""Cross-SDK parity tests verifying Python and npm SDKs agree on option validation,
deadline math, and per-call cancellation behavior."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import cast

import pytest

from harness.matrix import REPO_ROOT, resolve_binary
from harness.processes import (
    cleanup_verified_worker_pid,
    read_pid_file,
    write_pid_shim,
)
from orno import EventEnvelope, JsonValue, OrnoError, PlanSpec, RunContext, run
from orno._deadline import _RunDeadline
from orno.testing import FakeLlm

NPM_DIST = REPO_ROOT / "npm" / "orno" / "dist"


def _node_exe() -> str:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node executable not found on PATH")
    if not (NPM_DIST / "index.js").is_file():
        pytest.skip("npm/orno/dist/index.js not built")
    return node


def _run_node_eval(
    script: str,
    env: dict[str, str] | None = None,
    *,
    timeout_secs: float = 45.0,
) -> dict[str, JsonValue]:
    node = _node_exe()
    proc = subprocess.run(
        [node, "--input-type=module", "-e", script],
        cwd=REPO_ROOT / "npm" / "orno",
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_secs,
    )
    assert proc.returncode == 0, f"node failed ({proc.returncode}): {proc.stderr}"
    decoded = cast(JsonValue, json.loads(proc.stdout))
    assert isinstance(decoded, dict)
    return decoded


@pytest.mark.parametrize(
    ("case_id", "py_kwargs", "js_options", "expected_kind", "py_type", "js_type"),
    [
        pytest.param(
            "replay-with-record",
            {"replay": "in.ndjson", "record": "out.ndjson"},
            {"replay": "in.ndjson", "record": "out.ndjson"},
            "invalid_options",
            "OrnoError",
            "OrnoError",
            id="replay-with-record",
        ),
        pytest.param(
            "replay-with-resume",
            {"replay": "in.ndjson", "resume": "base.ndjson"},
            {"replay": "in.ndjson", "resume": "base.ndjson"},
            "invalid_options",
            "OrnoError",
            "OrnoError",
            id="replay-with-resume",
        ),
        pytest.param(
            "record-equals-resume",
            {"record": "tape.ndjson", "resume": "./tape.ndjson"},
            {"record": "tape.ndjson", "resume": "./tape.ndjson"},
            "invalid_options",
            "OrnoError",
            "OrnoError",
            id="record-equals-resume",
        ),
        pytest.param(
            "empty-record-path",
            {"record": "   "},
            {"record": "   "},
            "invalid_options",
            "OrnoError",
            "OrnoError",
            id="empty-record-path",
        ),
        pytest.param(
            "nul-replay-path",
            {"replay": "bad\x00.ndjson"},
            {"replay": "bad\x00.ndjson"},
            "invalid_options",
            "OrnoError",
            "OrnoError",
            id="nul-replay-path",
        ),
        pytest.param(
            "empty-secret-name",
            {"secrets": {"": "val"}},
            {"secrets": {"": "val"}},
            None,
            "ValueError",
            "TypeError",
            id="empty-secret-name",
        ),
        pytest.param(
            "equals-secret-name",
            {"secrets": {"A=B": "val"}},
            {"secrets": {"A=B": "val"}},
            None,
            "ValueError",
            "TypeError",
            id="equals-secret-name",
        ),
        pytest.param(
            "zero-timeout",
            {"timeout_secs": 0},
            {"timeoutSecs": 0},
            None,
            "ValueError",
            "RangeError",
            id="zero-timeout",
        ),
        pytest.param(
            "unknown-on-event-error",
            {"on_event_error": "ignore"},
            {"onEventError": "ignore"},
            None,
            "ValueError",
            "TypeError",
            id="unknown-on-event-error",
        ),
    ],
)
def test_option_validation_error_taxonomy_parity(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case_id: str,
    py_kwargs: dict[str, object],
    js_options: dict[str, object],
    expected_kind: str | None,
    py_type: str,
    js_type: str,
) -> None:
    """Both SDKs reject invalid options pre-spawn with matching OrnoError vs native error taxonomy."""
    missing = str(tmp_path / "missing-orno")
    monkeypatch.setenv("ORNO_BINARY", missing)

    def plan(_ctx: object) -> PlanSpec:
        raise AssertionError(f"{case_id}: plan should not run")

    def cb(_ctx: object) -> str:
        raise AssertionError(f"{case_id}: callback should not run")

    py_outcome: dict[str, JsonValue]
    try:
        asyncio.run(run(plan, cb, **py_kwargs))  # type: ignore[arg-type]
    except OrnoError as exc:
        py_outcome = {
            "is_orno_error": True,
            "kind": exc.kind,
            "type": type(exc).__name__,
        }
    except (TypeError, ValueError) as exc:
        py_outcome = {"is_orno_error": False, "kind": None, "type": type(exc).__name__}
    else:
        pytest.fail(f"Python accepted invalid option case {case_id}")

    js_script = f"""
import * as orno from "./dist/index.js";
const opts = {json.dumps(js_options)};
try {{
  await orno.run(() => ({{ budget: {{ max_agent_calls: 1, timeout_secs: 5 }} }}), () => "ok", opts);
  console.log(JSON.stringify({{ accepted: true }}));
}} catch (err) {{
  const isOrno = err instanceof orno.OrnoError;
  const proto = err !== null && typeof err === "object" ? Object.getPrototypeOf(err) : null;
  const exactType = proto === orno.OrnoError.prototype ? "OrnoError"
    : proto === TypeError.prototype ? "TypeError"
    : proto === RangeError.prototype ? "RangeError"
    : `other:${{err?.constructor?.name ?? typeof err}}`;
  console.log(JSON.stringify({{
    accepted: false,
    is_orno_error: isOrno,
    kind: isOrno ? err.kind : null,
    type: exactType,
  }}));
}}
"""
    js_env = {**os.environ, "ORNO_BINARY": missing}
    js_outcome = _run_node_eval(js_script, env=js_env)
    assert js_outcome["accepted"] is False
    assert py_outcome["is_orno_error"] is js_outcome["is_orno_error"]
    assert py_outcome["kind"] == expected_kind
    assert js_outcome["kind"] == expected_kind
    assert py_outcome["type"] == py_type
    assert js_outcome["type"] == js_type


def test_deadline_calculation_parity() -> None:
    """Both SDKs compute identical default (budget + 60s) and explicit run deadlines."""
    cases = [
        ({"budget": {"max_agent_calls": 1, "timeout_secs": 30}}, None, 90.0, 30),
        ({"budget": {"max_agent_calls": 1, "timeout_secs": 30}}, 12.5, 12.5, 30),
        ({"budget": {"max_agent_calls": 1, "timeout_secs": 0}}, None, 60.0, None),
    ]
    for plan, requested, expected_secs, expected_budget in cases:
        py_deadline = _RunDeadline.arm(cast(PlanSpec, plan), requested, 0.0)
        assert py_deadline.timeout == expected_secs
        assert py_deadline.budget == expected_budget

    js_script = """
import { runDeadline } from "./dist/deadline.js";
const cases = [
  [{ budget: { max_agent_calls: 1, timeout_secs: 30 } }, undefined],
  [{ budget: { max_agent_calls: 1, timeout_secs: 30 } }, 12.5],
  [{ budget: { max_agent_calls: 1, timeout_secs: 0 } }, undefined],
];
const out = cases.map(([plan, req]) => {
  const d = runDeadline(plan, req, 0);
  return { timeout: d.ms / 1000, budget: d.budgetSecs ?? null };
});
console.log(JSON.stringify({ results: out }));
"""
    js_results = _run_node_eval(js_script)["results"]
    assert js_results == [
        {"timeout": 90.0, "budget": 30},
        {"timeout": 12.5, "budget": 30},
        {"timeout": 60.0, "budget": None},
    ]


@pytest.mark.skipif(os.name == "nt", reason="POSIX native worker cancel parity")
def test_per_call_cancel_real_worker_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelling an in-flight agent call produces the same cancelled node_finished failure in Python and npm."""
    binary = resolve_binary()
    monkeypatch.setenv("ORNO_BINARY", str(binary))
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)

    async def run_python_cancel() -> dict[str, JsonValue]:
        entered = asyncio.Event()
        release = asyncio.Event()
        events: list[EventEnvelope] = []

        async def block_tool(_args: dict[str, JsonValue]) -> JsonValue:
            entered.set()
            await release.wait()
            return "unreachable"

        async def callback(ctx: RunContext) -> str:
            call = asyncio.create_task(ctx.agent["helper"]("Cancel me"))
            await asyncio.wait_for(entered.wait(), 5)
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call
            return "survived"

        try:
            async with FakeLlm() as fake:
                fake.reply(tool_calls=[{"name": "callback_hold", "input": {}}])
                plan: PlanSpec = cast(
                    PlanSpec,
                    {
                        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
                        "agents": {
                            "helper": {
                                "provider": "anthropic",
                                "model": "claude-test",
                                "base_url": fake.base_url,
                                "allowed_tools": ["callback.hold"],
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
                        "callback_tools": {
                            "hold": {
                                "description": "Wait until cancelled.",
                                "input_schema": {"type": "object"},
                                "effect": "read_only",
                            }
                        },
                    },
                )
                result = await run(
                    lambda _: plan,
                    callback,
                    cwd=tmp_path,
                    tools={"hold": block_tool},
                    on_event=events.append,
                    timeout_secs=15,
                )
        finally:
            release.set()

        [finished] = [
            ev
            for env in events
            if (ev := env["event"])["type"] == "node_finished"
            and ev["node_id"] == "helper#1"
        ]
        raw_failure = finished.get("failure")
        failure_json: JsonValue = (
            dict(raw_failure) if isinstance(raw_failure, dict) else None
        )
        return {
            "output": result.output,
            "ok": finished["ok"],
            "failure": failure_json,
        }

    py_result = asyncio.run(run_python_cancel())

    js_script = f"""
import * as orno from "./dist/index.js";
import {{ FakeLlm }} from "./dist/testing.js";
const fake = await FakeLlm.start();
fake.reply({{ toolCalls: [{{ name: "callback_hold", input: {{}} }}] }});
let enteredResolve;
const entered = new Promise((r) => {{ enteredResolve = r; }});
let releaseResolve;
const release = new Promise((r) => {{ releaseResolve = r; }});
const events = [];
const plan = () => ({{
  budget: {{ max_agent_calls: 1, timeout_secs: 30 }},
  agents: {{
    helper: {{
      provider: "anthropic",
      model: "claude-test",
      base_url: fake.baseUrl,
      allowed_tools: ["callback.hold"],
      policy: {{
        max_iterations: 2, max_total_tokens: 10000, max_tool_calls: 1,
        max_subagent_depth: 0, allow_network: false, allow_mutations: false, max_parse_retries: 0,
      }},
    }},
  }},
  callback_tools: {{
    hold: {{
      description: "Wait until cancelled.",
      input_schema: {{ type: "object" }},
      effect: "read_only",
    }},
  }},
}});
try {{
  const res = await orno.run(
    plan,
    async (ctx) => {{
      const controller = new AbortController();
      const pending = ctx.agent.helper("Cancel me", {{ signal: controller.signal }});
      await entered;
      controller.abort();
      try {{
        await pending;
        throw new Error("expected cancelled error");
      }} catch (err) {{
        if (!(err instanceof orno.OrnoError) || err.kind !== "cancelled") throw err;
      }}
      return "survived";
    }},
    {{
      cwd: {json.dumps(str(tmp_path))},
      tools: {{ hold: async () => {{ enteredResolve(); await release; return "unreachable"; }} }},
      onEvent: ({{ event }}) => events.push(event),
      timeoutSecs: 15,
    }},
  );
  const finished = events.find((e) => e.type === "node_finished" && e.node_id === "helper#1");
  console.log(JSON.stringify({{
    output: res.output,
    ok: finished.ok,
    failure: finished.failure,
  }}));
}} finally {{
  releaseResolve();
  await fake.close();
}}
"""
    shim = write_pid_shim(tmp_path)
    worker_pid_file = tmp_path / "parity-node-worker.pid"
    js_env = {
        **os.environ,
        "ORNO_BINARY": str(shim),
        "ORNO_MATRIX_REAL_BINARY": str(binary),
        "ORNO_MATRIX_PID_FILE": str(worker_pid_file),
    }
    js_env.pop("ANTHROPIC_API_KEY", None)
    try:
        js_result = _run_node_eval(js_script, env=js_env)
    finally:
        cleanup_verified_worker_pid(
            read_pid_file(worker_pid_file),
            expected_tokens=(str(binary), str(shim)),
        )

    assert py_result == {
        "output": "survived",
        "ok": False,
        "failure": {"kind": "cancelled", "reason": "cancelled by the embedder"},
    }
    assert js_result == py_result
