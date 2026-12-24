"""Offline-runnable Orno 3.0.0 Python SDK tour covering the full feature surface.

Uses `orno.testing.FakeLlm` so the entire script runs end-to-end with no API key
and no network access:
- `orno.__version__` and `await orno.worker_info()`
- `workflow` identity with format-2 `record`, strict offline `replay`, and live `resume`
- `callback_tools` (`callback.lookup_ticket`) invoked by an agent
- `hooks` (`LoopHooks`: `before_llm_call`, `before_dispatch`, `after_result`, `HookAbort`)
- `on_delta` streaming text deltas
- multi-turn `history` + `transcript` continuation
- per-call cancellation (`asyncio.Task.cancel()`) without aborting the run
- `on_event`, `on_event_error="raise"`, `max_parallel`, `excerpt_bytes`, `max_node_output_bytes`
- typed pre-start refusal handling (`OrnoError.kind == "refused"`, `RefusalKind`)
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict

import orno
from orno.testing import FakeLlm

WORKFLOW = "orno-sdk-3.0-tour"


class TourReport(TypedDict):
    sdk_version: str
    worker_version: str
    worker_source: str
    deltas_received: list[str]
    hook_trace: list[str]
    hook_aborted: bool
    cancelled_call_caught: bool
    callback_tool_calls: int
    recorded_turns: int
    replay_matched: bool
    replay_llm_requests: int
    resume_reused_prefix: bool
    combined_replay_matched: bool
    refusal_kind: str
    total_tokens: int


def build_plan(base_url: str, *, workflow: str = WORKFLOW) -> orno.PlanSpec:
    return {
        "workflow": workflow,
        "budget": {
            "max_agent_calls": 6,
            "max_cmd_calls": 4,
            "max_total_tokens": 50000,
            "timeout_secs": 60,
        },
        "retry": {"max_attempts": 2, "base_delay_ms": 50, "max_delay_ms": 200},
        "middleware": {
            "pii": {
                "recognizers": [{"id": "email", "kind": "email", "action": "redact"}]
            },
            "cache_telemetry": {},
            "context_budget": {
                "window_tokens": 16000,
                "completion_reserve": 2000,
            },
            "compression": {},
            "prompt_cache": {"ttl": "5m"},
        },
        "commands": {
            "stamp": {
                "argv": [
                    sys.executable,
                    "-c",
                    "import sys; print('stamp:' + sys.argv[1])",
                ],
                "timeout_secs": 10,
            }
        },
        "callback_tools": {
            "lookup_ticket": {
                "description": "Look up a ticket summary by ID.",
                "effect": "read_only",
                "timeout_secs": 10,
                "input_schema": {
                    "type": "object",
                    "properties": {"id": {"type": "string"}},
                    "required": ["id"],
                    "additionalProperties": False,
                },
            },
            "blocked_action": {
                "description": "Action intentionally blocked by before_dispatch hook.",
                "effect": "read_only",
                "timeout_secs": 10,
                "input_schema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                },
            },
        },
        "agents": {
            "assistant": {
                "provider": "anthropic",
                "model": "claude-sonnet-4-6",
                "base_url": base_url,
                "system": "Answer briefly using callback.lookup_ticket when asked.",
                "allowed_tools": [
                    "callback.lookup_ticket",
                    "callback.blocked_action",
                ],
                # Per-agent middleware override: disable pii here so live text deltas stream.
                "middleware": {"pii": False},
                "policy": {
                    "roots": [{"path": ".", "mode": "rw"}],
                    "search": {"hidden": False, "respect_ignore": True},
                    "max_iterations": 4,
                    "max_total_tokens": 20000,
                    "max_output_tokens": 1024,
                    "max_tool_calls": 4,
                    "max_subagent_depth": 0,
                    "allow_mutations": False,
                    "allow_network": False,
                    "max_parse_retries": 1,
                    "on_tool_denied": "feedback",
                    "on_unknown_tool": "feedback",
                    "on_iteration_limit": "wrap_up",
                },
            }
        },
    }


async def run_tour() -> TourReport:
    info = orno.worker_info()
    deltas: list[str] = []
    hook_trace: list[str] = []
    tool_invocations = 0
    event_types: list[str] = []

    async def lookup_ticket(
        args: dict[str, orno.JsonValue],
        _ctx: orno.CallbackToolContext,
    ) -> orno.JsonValue:
        nonlocal tool_invocations
        tool_invocations += 1
        ticket_id = str(args.get("id", "unknown"))
        return {"id": ticket_id, "status": "ready", "owner": "release-team"}

    async def blocked_action(
        _args: dict[str, orno.JsonValue],
        _ctx: orno.CallbackToolContext,
    ) -> orno.JsonValue:
        return {"unexpected": True}

    def before_llm_call(ctx: orno.HookContext, kind: orno.LlmCallKind) -> None:
        hook_trace.append(f"before_llm:{ctx.agent_name}:{kind}:{ctx.iteration}")

    def before_dispatch(ctx: orno.HookContext, turn: orno.AssistantTurn) -> None:
        names = [call["fn_name"] for call in turn.calls]
        hook_trace.append(f"before_dispatch:{ctx.iteration}:{','.join(names)}")
        if "callback_blocked_action" in names or "callback.blocked_action" in names:
            raise orno.HookAbort("blocked_action is disabled by policy")

    def after_result(
        ctx: orno.HookContext,
        call: orno.ChatToolCall,
        _result: orno.ToolResultMessage,
    ) -> None:
        hook_trace.append(f"after_result:{ctx.iteration}:{call['fn_name']}")

    hooks: orno.LoopHooks = {
        "before_llm_call": before_llm_call,
        "before_dispatch": before_dispatch,
        "after_result": after_result,
    }

    with TemporaryDirectory(prefix="orno-py-full-") as tmp:
        root = Path(tmp)
        tape_path = root / "tour.ndjson"
        combined_tape = root / "tour-combined.ndjson"

        async with FakeLlm() as fake:
            # Turn 1: tool call -> callback.lookup_ticket -> final text.
            fake.reply(
                tool_calls=[
                    {
                        "name": "callback_lookup_ticket",
                        "input": {"id": "SGO-195"},
                    }
                ],
                usage={"input_tokens": 20, "output_tokens": 10},
            )
            fake.reply(
                text="Ticket SGO-195 is ready.",
                usage={"input_tokens": 35, "output_tokens": 12},
            )
            # Turn 2: multi-turn continuation carrying history from turn 1.
            fake.reply(
                text="Confirmed ready for 3.0.0.",
                usage={"input_tokens": 45, "output_tokens": 10},
            )
            # Turn 3: triggers HookAbort in before_dispatch.
            fake.reply(
                tool_calls=[{"name": "callback_blocked_action", "input": {}}],
                usage={"input_tokens": 15, "output_tokens": 8},
            )

            async def record_callback(
                ctx: orno.RunContext,
            ) -> dict[str, orno.JsonValue]:
                step = await ctx.cmd["stamp"](["one"], phase="prepare", label="stamp")
                turn1 = await ctx.agent["assistant"](
                    "Check ticket SGO-195.",
                    on_delta=lambda d: deltas.append(d["text"]),
                    phase="check",
                    label="turn-1",
                )
                turn2 = await ctx.agent["assistant"](
                    "Summarize readiness.",
                    history=turn1.transcript,
                    phase="check",
                    label="turn-2",
                )

                hook_aborted = False
                try:
                    await ctx.agent["assistant"](
                        "Run blocked action.",
                        phase="check",
                        label="hook-abort",
                    )
                except orno.OrnoError as err:
                    hook_aborted = err.kind == "executor_error"

                # Demonstrate per-call cancellation without aborting the run.
                cancel_task = asyncio.create_task(
                    ctx.agent["assistant"](
                        "This call is cancelled immediately.",
                        phase="check",
                        label="per-call-cancel",
                    )
                )
                cancel_task.cancel()
                cancelled_caught = False
                try:
                    await cancel_task
                except asyncio.CancelledError:
                    cancelled_caught = True

                return {
                    "stamp": step.stdout.strip(),
                    "turn1": turn1.text,
                    "turn2": turn2.text,
                    "turns": len(turn2.transcript),
                    "hook_aborted": hook_aborted,
                    "cancelled_caught": cancelled_caught,
                }

            recorded = await orno.run(
                lambda _ctx: build_plan(fake.base_url),
                record_callback,
                cwd=root,
                secrets={"ANTHROPIC_API_KEY": "sk-ant-demo-only"},
                tools={
                    "lookup_ticket": lookup_ticket,
                    "blocked_action": blocked_action,
                },
                hooks=hooks,
                record=tape_path,
                max_parallel=4,
                excerpt_bytes=4096,
                max_node_output_bytes=65536,
                on_event=lambda env: event_types.append(str(env["event"]["type"])),
                on_event_error="raise",
            )
            requests_after_record = len(fake.requests)
            tools_after_record = tool_invocations

            # 1) Strict offline replay: zero LLM requests, zero tool calls, no API key.
            async def replay_callback(
                ctx: orno.RunContext,
            ) -> dict[str, orno.JsonValue]:
                step = await ctx.cmd["stamp"](["one"], phase="prepare", label="stamp")
                turn1 = await ctx.agent["assistant"](
                    "Check ticket SGO-195.", phase="check", label="turn-1"
                )
                turn2 = await ctx.agent["assistant"](
                    "Summarize readiness.",
                    history=turn1.transcript,
                    phase="check",
                    label="turn-2",
                )
                hook_aborted = False
                try:
                    await ctx.agent["assistant"](
                        "Run blocked action.", phase="check", label="hook-abort"
                    )
                except orno.OrnoError as err:
                    hook_aborted = err.kind == "executor_error"
                return {
                    "stamp": step.stdout.strip(),
                    "turn1": turn1.text,
                    "turn2": turn2.text,
                    "turns": len(turn2.transcript),
                    "hook_aborted": hook_aborted,
                    "cancelled_caught": True,
                }

            replayed = await orno.run(
                lambda _ctx: build_plan(fake.base_url),
                replay_callback,
                cwd=root,
                replay=tape_path,
            )
            replay_llm_requests = len(fake.requests) - requests_after_record
            replay_matched = (
                replayed.output == recorded.output
                and tool_invocations == tools_after_record
                and replay_llm_requests == 0
            )

            # 2) Resume: reuse recorded prefix (stamp + turn-1), then diverge on turn-2
            #    and save a combined tape that replays strictly offline.
            fake.reply(
                text="Resumed live after turn-2 prompt change.",
                usage={"input_tokens": 40, "output_tokens": 11},
            )

            async def resume_callback(
                ctx: orno.RunContext,
            ) -> dict[str, orno.JsonValue]:
                step = await ctx.cmd["stamp"](["one"], phase="prepare", label="stamp")
                turn1 = await ctx.agent["assistant"](
                    "Check ticket SGO-195.", phase="check", label="turn-1"
                )
                turn2 = await ctx.agent["assistant"](
                    "Summarize readiness for release candidate.",
                    history=turn1.transcript,
                    phase="check",
                    label="turn-2",
                )
                return {
                    "stamp": step.stdout.strip(),
                    "turn1": turn1.text,
                    "turn2": turn2.text,
                }

            resumed = await orno.run(
                lambda _ctx: build_plan(fake.base_url),
                resume_callback,
                cwd=root,
                secrets={"ANTHROPIC_API_KEY": "sk-ant-demo-only"},
                tools={
                    "lookup_ticket": lookup_ticket,
                    "blocked_action": blocked_action,
                },
                resume=tape_path,
                record=combined_tape,
            )
            resume_reused_prefix = (
                resumed.run_id == recorded.run_id
                and len(fake.requests) - requests_after_record == 1
                and tool_invocations == tools_after_record
            )

            combined_replayed = await orno.run(
                lambda _ctx: build_plan(fake.base_url),
                resume_callback,
                cwd=root,
                replay=combined_tape,
            )
            combined_replay_matched = combined_replayed.output == resumed.output

            # 3) Pre-start refusal on mismatched workflow identity.
            refusal_kind = ""
            try:
                await orno.run(
                    lambda _ctx: build_plan(
                        fake.base_url, workflow="different-workflow"
                    ),
                    replay_callback,
                    cwd=root,
                    replay=tape_path,
                )
            except orno.OrnoError as err:
                refusal_kind = err.kind or ""

    assert isinstance(recorded.output["turns"], int)
    assert isinstance(recorded.output["hook_aborted"], bool)
    assert isinstance(recorded.output["cancelled_caught"], bool)
    return {
        "sdk_version": orno.__version__,
        "worker_version": info.version,
        "worker_source": info.source,
        "deltas_received": deltas,
        "hook_trace": hook_trace,
        "hook_aborted": recorded.output["hook_aborted"],
        "cancelled_call_caught": recorded.output["cancelled_caught"],
        "callback_tool_calls": tools_after_record,
        "recorded_turns": recorded.output["turns"],
        "replay_matched": replay_matched,
        "replay_llm_requests": replay_llm_requests,
        "resume_reused_prefix": resume_reused_prefix,
        "combined_replay_matched": combined_replay_matched,
        "refusal_kind": refusal_kind,
        "total_tokens": recorded.usage["total_tokens"],
    }


def main() -> int:
    report = asyncio.run(run_tour())
    print(json.dumps(report, indent=2))
    ok = (
        report["hook_aborted"]
        and report["cancelled_call_caught"]
        and report["callback_tool_calls"] == 1
        and report["replay_matched"]
        and report["replay_llm_requests"] == 0
        and report["resume_reused_prefix"]
        and report["combined_replay_matched"]
        and report["refusal_kind"] == "tape_identity"
        and len(report["deltas_received"]) > 0
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
