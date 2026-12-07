"""Compile-time checks for the public SDK without invoking the worker."""

from typing import Literal, assert_type

from orno import (
    AgentConfig,
    AgentEffort,
    CommandResult,
    EventEnvelope,
    McpHttpConfig,
    McpStdioConfig,
    MiddlewareConfig,
    PlanContext,
    PlanSpec,
    ReportedUsage,
    RunContext,
    RunResult,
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
