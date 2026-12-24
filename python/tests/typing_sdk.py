"""Compile-time checks for the public SDK without invoking the worker."""

from collections.abc import Mapping
from pathlib import Path
from typing import Literal, TypedDict, assert_type

import orno
from orno import (
    AgentConfig,
    AgentResult,
    AssistantMessage,
    BudgetKind,
    CallbackToolContext,
    ChatMessage,
    ChatToolCall,
    CommandResult,
    Effort,
    EffortResolution,
    EventEnvelope,
    ImageMediaType,
    ImagePart,
    JsonValue,
    JwtAlgorithm,
    KnownEvent,
    LlmRequestFailedEvent,
    McpDefaults,
    McpHttpConfig,
    McpOAuthClientSecretAuth,
    McpOAuthPrivateKeyJwtAuth,
    McpStdioConfig,
    MiddlewareConfig,
    PlanContext,
    PlanSpec,
    ReasoningPart,
    RefusalErrorDetails,
    RefusalKind,
    ReportedUsage,
    RunContext,
    RunFinishedEvent,
    RunResult,
    RunUsage,
    TokenUsage,
    ToolCallsMessage,
    ToolDenialCode,
    ToolResultMessage,
    UserMessage,
    WorkerInfo,
    WorkerTimeoutDetails,
    is_event,
    is_reported_usage,
    run,
    worker_info,
)


class OutputRecord(TypedDict):
    names: list[str]


async def output_types() -> None:
    def record(_ctx: RunContext) -> OutputRecord:
        return {"names": ["ada"]}

    def list_output(_ctx: RunContext) -> list[dict[str, str]]:
        return [{"name": "ada"}]

    assert_type(await run(plan, record), RunResult[OutputRecord])
    assert_type(await run(plan, list_output), RunResult[list[dict[str, str]]])
    assert_type(await run(plan, lambda _: ("ada", 2)), RunResult[tuple[str, int]])
    await run(plan, lambda _: b"binary")  # type: ignore[arg-type,return-value]
    await run(plan, lambda _: bytearray())  # type: ignore[arg-type,return-value]
    await run(plan, lambda _: memoryview(b"binary"))  # type: ignore[arg-type,return-value]

    def contextual_tool(
        args: dict[str, JsonValue], context: CallbackToolContext
    ) -> JsonValue:
        return {"node": context.agent_node_id, "args": args}

    await run(plan, record, tools={"contextual": contextual_tool})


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
    known: KnownEvent = {
        "type": "run_started",
        "orno_version": "3.0.0",
        "run_id": "run_1",
    }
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


def check_effort(agent: AgentConfig, effort: Effort) -> None:
    assert_type(effort, Literal["NONE", "LOW", "MEDIUM", "HIGH", "XHIGH", "MAX"])
    assert_type(agent.get("effort"), Effort | None)
    agent["effort"] = "SOMETIMES"  # type: ignore[typeddict-item]


def check_usage(result: AgentResult, finished: RunResult[None]) -> None:
    usage = result.usage
    assert_type(usage, TokenUsage)
    assert_type(usage.input_tokens, int)
    # None for results replayed from a 2.3 tape or without provider cache counts.
    assert_type(usage.total_tokens, int | None)
    assert_type(usage.cache_read_tokens, int | None)
    assert_type(usage.cache_write_tokens, int | None)
    assert_type(result.effort, EffortResolution | None)
    if result.effort is not None:
        assert_type(result.effort["requested"], Effort)
        assert_type(result.effort["resolved"], str | None)
    assert_type(finished.usage, RunUsage)
    assert_type(finished.usage["total_tokens"], int)
    assert_type(finished.usage.get("cache_read_tokens"), int | None)
    assert_type(finished.usage.get("cost_usd"), float | None)


def check_mcp_defaults() -> McpDefaults:
    _wrong: McpDefaults = {"call_timeout_secs": "30"}  # type: ignore[typeddict-item]
    return {"call_timeout_secs": None}


def check_images() -> list[ChatMessage]:
    media_type: ImageMediaType = "image/png"
    png: ImagePart = {"media_type": media_type, "data": "iVBORw0KGgo="}
    user: UserMessage = {"role": "user", "content": "Describe it.", "images": [png]}
    result: ToolResultMessage = {
        "role": "tool_result",
        "call_id": "c1",
        "content": "a chart",
        "images": [png],
    }
    _no_data: ImagePart = {"media_type": "image/png"}  # type: ignore[typeddict-item]
    _not_a_list: UserMessage = {"role": "user", "content": "x", "images": png}  # type: ignore[typeddict-item]
    return [user, result]


async def converse(ctx: RunContext) -> str:
    first = await ctx.agent["review"]("Read notes.txt")
    assert_type(first.transcript, tuple[ChatMessage, ...])
    second = await ctx.agent["review"]("", history=first.transcript)
    call: ChatToolCall = {"call_id": "c1", "fn_name": "Read", "fn_arguments": {"p": 1}}
    parts: list[ReasoningPart] = [{"type": "block", "data": {"type": "thinking"}}]
    tool_calls: ToolCallsMessage = {
        "role": "tool_calls",
        "calls": [call],
        "reasoning": parts,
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


async def run_options(secrets: Mapping[str, str]) -> None:
    await run(
        plan,
        pipeline,
        secrets=secrets,
        max_parallel=2,
        excerpt_bytes=8192,
        max_node_output_bytes=1_000_000,
        on_event_error="raise",
    )
    await run(plan, pipeline, secrets={"API_TOKEN": "value"}, on_event_error="log")
    await run(plan, pipeline, secrets=["API_TOKEN"])  # type: ignore[arg-type]
    await run(plan, pipeline, secrets={"API_TOKEN": 1})  # type: ignore[dict-item]
    await run(plan, pipeline, on_event_error="ignore")  # type: ignore[arg-type]


async def check_tape_options() -> None:
    assert_type(
        await run(plan, pipeline, record="tape.ndjson"),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, record=Path("tape.ndjson")),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, replay="tape.ndjson"),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, replay=Path("tape.ndjson")),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, resume="tape.ndjson"),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, resume=Path("tape.ndjson")),
        RunResult[dict[str, str]],
    )
    assert_type(
        await run(plan, pipeline, resume="seed.ndjson", record=Path("combined.ndjson")),
        RunResult[dict[str, str]],
    )
    await run(plan, pipeline, record=123)  # type: ignore[arg-type]
    await run(plan, pipeline, record=b"tape.ndjson")  # type: ignore[arg-type]
    await run(plan, pipeline, record=True)  # type: ignore[arg-type]
    await run(plan, pipeline, replay=123)  # type: ignore[arg-type]
    await run(plan, pipeline, replay=b"tape.ndjson")  # type: ignore[arg-type]
    await run(plan, pipeline, replay=True)  # type: ignore[arg-type]
    await run(plan, pipeline, resume=123)  # type: ignore[arg-type]
    await run(plan, pipeline, resume=b"tape.ndjson")  # type: ignore[arg-type]
    await run(plan, pipeline, resume=True)  # type: ignore[arg-type]


def check_refusal_types(kind: RefusalKind, details: RefusalErrorDetails) -> None:
    assert_type(
        kind,
        Literal[
            "invalid_options",
            "tape_io",
            "tape_format",
            "tape_identity",
            "tape_privacy",
            "plan_invalid",
            "preflight_failed",
        ],
    )
    assert_type(details["kind"], RefusalKind)
    invalid: RefusalErrorDetails = {"kind": "invalid_options"}
    identity: RefusalErrorDetails = {"kind": "tape_identity"}
    _bad: RefusalErrorDetails = {"kind": "not_a_refusal"}  # type: ignore[typeddict-item]
    assert_type(invalid, RefusalErrorDetails)
    assert_type(identity, RefusalErrorDetails)


def check_worker_info() -> None:
    info = worker_info()
    assert_type(info, WorkerInfo)
    assert_type(info.compatible, bool)
    assert_type(info.version, str)
    assert_type(info.sdk_version, str)
    assert_type(info.source, Literal["env", "bundled", "path"])
    assert_type(orno.__version__, str)


def check_timeout_details(details: WorkerTimeoutDetails) -> None:
    assert_type(details["kind"], Literal["worker_timeout"])
    assert_type(details["phase"], Literal["handshake", "run"])
    assert_type(details["elapsed_secs"], float)
    assert_type(details["timeout_secs"], float)
    assert_type(details.get("budget_secs"), float | None)
    assert_type(details.get("margin_secs"), float | None)


# A handshake timeout carries no budget or margin; a run timeout carries both.
HANDSHAKE_TIMEOUT: WorkerTimeoutDetails = {
    "kind": "worker_timeout",
    "phase": "handshake",
    "timeout_secs": 30.0,
    "elapsed_secs": 30.01,
}
RUN_TIMEOUT: WorkerTimeoutDetails = {
    "kind": "worker_timeout",
    "phase": "run",
    "timeout_secs": 0.5,
    "elapsed_secs": 1.6,
    "budget_secs": 30.0,
    "margin_secs": 60.0,
}

HIGH_EFFORT: EffortResolution = {"requested": "HIGH", "resolved": "high"}


def check_oauth() -> PlanSpec:
    shared: McpOAuthClientSecretAuth = {
        "kind": "oauth_client_secret",
        "client_id": "sdk",
        "client_secret": orno.secret("MCP_CLIENT_SECRET"),
        "resource": None,
    }
    algorithm: JwtAlgorithm = "ES256"
    signed: McpOAuthPrivateKeyJwtAuth = {
        "kind": "oauth_private_key_jwt",
        "client_id": "sdk",
        "private_key": orno.secret("MCP_KEY"),
        "algorithm": algorithm,
        "audience": None,
    }
    signed["algorithm"] = "HS256"  # type: ignore[typeddict-item]
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 30, "max_cmd_calls": None},
        "git": None,
        "retry": None,
        "mcp_defaults": None,
        "mcp_servers": {
            "shared": {
                "transport": "http",
                "url": "https://example.org/mcp",
                "auth": shared,
            },
            "signed": {
                "transport": "http",
                "url": "https://example.org/mcp",
                "auth": signed,
            },
        },
    }
