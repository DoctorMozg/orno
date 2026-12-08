"""Compile-time checks for the public SDK without invoking the worker."""

from collections.abc import Mapping
from typing import Literal, assert_type

from orno import (
    AgentConfig,
    AgentEffort,
    AssistantMessage,
    BudgetKind,
    ChatMessage,
    ChatToolCall,
    CommandResult,
    EventEnvelope,
    JsonValue,
    KnownEvent,
    LlmRequestFailedEvent,
    McpHttpConfig,
    McpStdioConfig,
    MiddlewareConfig,
    PlanContext,
    PlanSpec,
    ReportedUsage,
    RunContext,
    RunFinishedEvent,
    RunResult,
    ToolCallsMessage,
    ToolDenialCode,
    ToolResultMessage,
    UserMessage,
    is_event,
    is_reported_usage,
    run,
)


def plan(ctx: PlanContext) -> PlanSpec:
    assert_type(ctx.run.id, str)
    middleware: MiddlewareConfig = {
        "command_filter": {},
        "compression": False,
        "context_budget": {"window_tokens": 16000, "completion_reserve": 2048},
        "pii": {
            "fields": [{"id": "data", "pointer": "/input/data", "action": "block"}],
            "recognizers": [
                {"id": "email", "kind": "email", "action": "redact"},
                {
                    "id": "ticket",
                    "kind": "regex",
                    "action": "block",
                    "pattern": "T-[0-9]+",
                },
            ],
        },
        "cache_telemetry": {},
    }
    middleware["compression"] = True  # type: ignore[typeddict-item]
    middleware["pii"] = {  # type: ignore[typeddict-item]
        "recognizers": [{"id": "regex", "kind": "regex", "action": "redact"}]
    }
    stdio: McpStdioConfig = {
        "transport": "stdio",
        "command": ["srv"],
        "startup_timeout_secs": 5,
    }
    http: McpHttpConfig = {
        "transport": "http",
        "url": "https://mcp.example",
        "startup_timeout_secs": None,
    }
    stdio["startup_timeout_secs"] = "5"  # type: ignore[typeddict-item]
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "middleware": middleware,
        "mcp_servers": {"stdio": stdio, "http": http},
    }


def on_event(envelope: EventEnvelope) -> None:
    usage = envelope["event"].get("reported_usage")
    if is_reported_usage(usage):
        assert_type(usage, ReportedUsage)
        assert_type(usage["cache_read_tokens"], int | None)


def narrow_events(envelope: EventEnvelope) -> None:
    event = envelope["event"]
    if is_event(event, "run_finished"):
        assert_type(event, RunFinishedEvent)
        assert_type(event["ok"], bool)
        assert_type(event["failed_nodes"], list[str])
        error = event.get("error")
        if error is not None and error["kind"] == "budget_exceeded":
            assert_type(error["budget_kind"], BudgetKind)
    if is_event(event, "llm_request_failed"):
        assert_type(event, LlmRequestFailedEvent)
        failure = event["failure"]
        if failure["kind"] == "api_error":
            assert_type(failure["status"], int)
    if is_event(event, "node_finished"):
        node_failure = event["failure"]
        if node_failure is not None and node_failure["kind"] == "tool_denied":
            assert_type(node_failure["reason_code"], ToolDenialCode)
    if is_event(event, "llm_response_received"):
        assert_type(event.get("reported_usage"), ReportedUsage | None)
        assert_type(event.get("cost_usd"), float | None)
    is_event(event, "no_such_event")  # type: ignore[call-overload]
    known: KnownEvent = {"type": "run_started", "run_id": "run_1"}
    unknown: EventEnvelope = {
        "schema_version": 99,
        "seq": 0,
        "timestamp": "2026-12-07T00:00:00Z",
        "event": {"type": "from_a_newer_engine", "detail": 1},
    }
    assert_type(known, KnownEvent)
    assert_type(unknown["event"], Mapping[str, JsonValue])


async def pipeline(ctx: RunContext) -> dict[str, str]:
    result = await ctx.cmd["greet"](["hello"])
    assert_type(result, CommandResult)
    assert_type(result.stdout, str)
    await ctx.cmd["greet"]([1])  # type: ignore[list-item]
    return {"greeting": result.stdout}


async def check_output() -> None:
    assert_type(await run(plan, pipeline), RunResult[dict[str, str]])


def check_effort(agent: AgentConfig, effort: AgentEffort) -> None:
    assert_type(effort, Literal["NONE", "LOW", "MEDIUM", "HIGH", "XHIGH", "MAX"])
    assert_type(agent.get("effort"), AgentEffort | None)


async def converse(ctx: RunContext) -> str:
    first = await ctx.agent["review"]("Read notes.txt")
    assert_type(first.transcript, tuple[ChatMessage, ...])
    second = await ctx.agent["review"]("", history=first.transcript)
    call: ChatToolCall = {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"p": 1}}
    tool_calls: ToolCallsMessage = {
        "role": "tool_calls",
        "calls": [call],
        "reasoning": [{"type": "thinking"}],
    }
    result: ToolResultMessage = {"role": "tool_result", "call_id": "c1", "content": ""}
    reply: AssistantMessage = {"role": "assistant", "content": second.text}
    history: list[ChatMessage] = [
        {"role": "user", "content": "Read notes.txt"},
        tool_calls,
        result,
        reply,
        *first.transcript,
    ]
    third = await ctx.agent["review"]("and then?", history=history)
    await ctx.agent["review"](
        "x",
        history=[{"role": "system", "content": "x"}],  # type: ignore[misc, list-item]
    )
    _wrong: UserMessage = {"role": "system", "content": "x"}  # type: ignore[typeddict-item]
    _partial: ChatToolCall = {"call_id": "c2", "fn_name": "Read"}  # type: ignore[typeddict-item]
    return third.text
