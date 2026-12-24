// Offline-runnable Orno 3.0.0 Node.js / TypeScript SDK tour covering the full
// feature surface using `@doctormozg/orno/testing` FakeLlm (no API key needed):
// - `version` and `workerInfo()`
// - `workflow` identity with format-2 `record`, strict offline `replay`, and live `resume`
// - `callback_tools` (`callback.lookup_ticket`) invoked by an agent
// - `hooks` (`beforeLlmCall`, `beforeDispatch`, `afterResult`, `HookAbort`)
// - `onDelta` streaming text deltas
// - multi-turn `history` + `transcript` continuation
// - per-call `signal` (`AbortController`) without aborting the run
// - `onEvent`, `onEventError: "raise"`, `maxParallel`, `excerptBytes`, `maxNodeOutputBytes`
// - typed pre-start refusal handling (`OrnoError.kind === "refused"`)

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  HookAbort,
  OrnoError,
  run,
  version,
  workerInfo,
  type AssistantTurn,
  type ChatToolCall,
  type HookContext,
  type JsonValue,
  type LlmCallKind,
  type LoopHooks,
  type PlanSpec,
  type RunContext,
  type ToolResultMessage,
} from "@doctormozg/orno";
import { FakeLlm } from "@doctormozg/orno/testing";

const WORKFLOW = "orno-sdk-3.0-tour";

function buildPlan(baseUrl: string, workflow = WORKFLOW) {
  return {
    workflow,
    budget: {
      max_agent_calls: 6,
      max_cmd_calls: 4,
      max_total_tokens: 50_000,
      timeout_secs: 60,
    },
    retry: { max_attempts: 2, base_delay_ms: 50, max_delay_ms: 200 },
    middleware: {
      pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] },
      cache_telemetry: {},
      context_budget: { window_tokens: 16_000, completion_reserve: 2_000 },
      compression: {},
      prompt_cache: { ttl: "5m" },
    },
    commands: {
      stamp: {
        argv: [process.execPath, "-e", "console.log('stamp:' + process.argv[1])"],
        timeout_secs: 10,
      },
    },
    callback_tools: {
      lookup_ticket: {
        description: "Look up a ticket summary by ID.",
        effect: "read_only",
        timeout_secs: 10,
        input_schema: {
          type: "object",
          properties: { id: { type: "string" } },
          required: ["id"],
          additionalProperties: false,
        },
      },
      blocked_action: {
        description: "Action intentionally blocked by beforeDispatch hook.",
        effect: "read_only",
        timeout_secs: 10,
        input_schema: {
          type: "object",
          properties: {},
          additionalProperties: false,
        },
      },
    },
    agents: {
      assistant: {
        provider: "anthropic",
        model: "claude-sonnet-4-6",
        base_url: baseUrl,
        system: "Answer briefly using callback.lookup_ticket when asked.",
        allowed_tools: ["callback.lookup_ticket", "callback.blocked_action"],
        // Per-agent middleware override: disable pii here so live text deltas stream.
        middleware: { pii: false },
        policy: {
          roots: [{ path: ".", mode: "rw" }],
          search: { hidden: false, respect_ignore: true },
          max_iterations: 4,
          max_total_tokens: 20_000,
          max_output_tokens: 1_024,
          max_tool_calls: 4,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          max_parse_retries: 1,
          on_tool_denied: "feedback",
          on_unknown_tool: "feedback",
          on_iteration_limit: "wrap_up" as const,
        },
      },
    },
  } satisfies PlanSpec;
}

type TourContext = RunContext<ReturnType<typeof buildPlan>>;

async function main(): Promise<void> {
  const info = await workerInfo();
  const deltas: string[] = [];
  const hookTrace: string[] = [];
  const eventTypes: string[] = [];
  let toolInvocations = 0;

  const hooks: LoopHooks = {
    beforeLlmCall(ctx: HookContext, kind: LlmCallKind): void {
      hookTrace.push(`before_llm:${ctx.agentName}:${kind}:${ctx.iteration}`);
    },
    beforeDispatch(ctx: HookContext, turn: AssistantTurn): void {
      const names = turn.calls.map((c) => c.fn_name);
      hookTrace.push(`before_dispatch:${ctx.iteration}:${names.join(",")}`);
      if (names.includes("callback_blocked_action") || names.includes("callback.blocked_action")) {
        throw new HookAbort("blocked_action is disabled by policy");
      }
    },
    afterResult(ctx: HookContext, call: ChatToolCall, _result: ToolResultMessage): void {
      hookTrace.push(`after_result:${ctx.iteration}:${call.fn_name}`);
    },
  };

  const tools = {
    lookup_ticket: (args: Record<string, JsonValue>): JsonValue => {
      toolInvocations += 1;
      return { id: String(args.id ?? "unknown"), status: "ready", owner: "release-team" };
    },
    blocked_action: (): JsonValue => ({ unexpected: true }),
  };

  const root = await mkdtemp(join(tmpdir(), "orno-node-full-"));
  const tapePath = join(root, "tour.ndjson");
  const combinedTape = join(root, "tour-combined.ndjson");
  const fake = await FakeLlm.start();

  try {
    fake.reply({
      toolCalls: [{ name: "callback_lookup_ticket", input: { id: "SGO-195" } }],
      usage: { input_tokens: 20, output_tokens: 10 },
    });
    fake.reply({
      text: "Ticket SGO-195 is ready.",
      usage: { input_tokens: 35, output_tokens: 12 },
    });
    fake.reply({
      text: "Confirmed ready for 3.0.0.",
      usage: { input_tokens: 45, output_tokens: 10 },
    });
    fake.reply({
      toolCalls: [{ name: "callback_blocked_action", input: {} }],
      usage: { input_tokens: 15, output_tokens: 8 },
    });

    const recorded = await run(
      () => buildPlan(fake.baseUrl),
      async (ctx) => {
        const step = await ctx.cmd.stamp(["one"], { phase: "prepare", label: "stamp" });
        const turn1 = await ctx.agent.assistant("Check ticket SGO-195.", {
          onDelta: (d) => deltas.push(d.text),
          phase: "check",
          label: "turn-1",
        });
        const turn2 = await ctx.agent.assistant("Summarize readiness.", {
          history: turn1.transcript,
          phase: "check",
          label: "turn-2",
        });

        let hookAborted = false;
        try {
          await ctx.agent.assistant("Run blocked action.", { phase: "check", label: "hook-abort" });
        } catch (err) {
          hookAborted = err instanceof OrnoError && err.kind === "executor_error";
        }

        const callAbort = new AbortController();
        callAbort.abort();
        let cancelledCaught = false;
        try {
          await ctx.agent.assistant("This call is aborted immediately.", {
            signal: callAbort.signal,
            phase: "check",
            label: "per-call-cancel",
          });
        } catch (err) {
          cancelledCaught =
            (err instanceof Error && err.name === "AbortError")
            || (err instanceof OrnoError && err.kind === "cancelled");
        }

        return {
          stamp: step.stdout.trim(),
          turn1: turn1.text,
          turn2: turn2.text,
          turns: (turn2.transcript ?? []).length,
          hookAborted,
          cancelledCaught,
        };
      },
      {
        cwd: root,
        secrets: { ANTHROPIC_API_KEY: "sk-ant-demo-only" },
        tools,
        hooks,
        record: tapePath,
        maxParallel: 4,
        excerptBytes: 4_096,
        maxNodeOutputBytes: 65_536,
        onEvent: (env) => { eventTypes.push(env.event.type); },
        onEventError: "raise",
      },
    );

    const requestsAfterRecord = fake.requests.length;
    const toolsAfterRecord = toolInvocations;

    const replayCallback = async (ctx: TourContext) => {
      const step = await ctx.cmd.stamp(["one"], { phase: "prepare", label: "stamp" });
      const turn1 = await ctx.agent.assistant("Check ticket SGO-195.", {
        phase: "check",
        label: "turn-1",
      });
      const turn2 = await ctx.agent.assistant("Summarize readiness.", {
        history: turn1.transcript,
        phase: "check",
        label: "turn-2",
      });
      let hookAborted = false;
      try {
        await ctx.agent.assistant("Run blocked action.", { phase: "check", label: "hook-abort" });
      } catch (err) {
        hookAborted = err instanceof OrnoError && err.kind === "executor_error";
      }
      return {
        stamp: step.stdout.trim(),
        turn1: turn1.text,
        turn2: turn2.text,
        turns: (turn2.transcript ?? []).length,
        hookAborted,
        cancelledCaught: true,
      };
    };

    const replayed = await run(
      () => buildPlan(fake.baseUrl),
      replayCallback,
      { cwd: root, replay: tapePath },
    );
    const replayLlmRequests = fake.requests.length - requestsAfterRecord;
    const replayMatched =
      JSON.stringify(replayed.output) === JSON.stringify(recorded.output)
      && toolInvocations === toolsAfterRecord
      && replayLlmRequests === 0;

    fake.reply({
      text: "Resumed live after turn-2 prompt change.",
      usage: { input_tokens: 40, output_tokens: 11 },
    });

    const resumeCallback = async (ctx: TourContext) => {
      const step = await ctx.cmd.stamp(["one"], { phase: "prepare", label: "stamp" });
      const turn1 = await ctx.agent.assistant("Check ticket SGO-195.", {
        phase: "check",
        label: "turn-1",
      });
      const turn2 = await ctx.agent.assistant("Summarize readiness for release candidate.", {
        history: turn1.transcript,
        phase: "check",
        label: "turn-2",
      });
      return { stamp: step.stdout.trim(), turn1: turn1.text, turn2: turn2.text };
    };

    const resumed = await run(
      () => buildPlan(fake.baseUrl),
      resumeCallback,
      {
        cwd: root,
        secrets: { ANTHROPIC_API_KEY: "sk-ant-demo-only" },
        tools,
        resume: tapePath,
        record: combinedTape,
      },
    );
    const resumeReusedPrefix =
      resumed.runId === recorded.runId
      && fake.requests.length - requestsAfterRecord === 1
      && toolInvocations === toolsAfterRecord;

    const combinedReplayed = await run(
      () => buildPlan(fake.baseUrl),
      resumeCallback,
      { cwd: root, replay: combinedTape },
    );
    const combinedReplayMatched =
      JSON.stringify(combinedReplayed.output) === JSON.stringify(resumed.output);

    let refusalKind = "";
    try {
      await run(
        () => buildPlan(fake.baseUrl, "different-workflow"),
        replayCallback,
        { cwd: root, replay: tapePath },
      );
    } catch (err) {
      if (err instanceof OrnoError) {
        refusalKind = err.kind;
      }
    }

    const report = {
      sdkVersion: version,
      workerVersion: info.version,
      workerSource: info.source,
      deltasReceived: deltas,
      hookTrace,
      hookAborted: recorded.output.hookAborted,
      cancelledCallCaught: recorded.output.cancelledCaught,
      callbackToolCalls: toolsAfterRecord,
      recordedTurns: recorded.output.turns,
      replayMatched,
      replayLlmRequests,
      resumeReusedPrefix,
      combinedReplayMatched,
      refusalKind,
      totalTokens: recorded.usage.total_tokens,
      eventCount: eventTypes.length,
    };
    console.log(JSON.stringify(report, null, 2));

    const ok =
      report.hookAborted
      && report.cancelledCallCaught
      && report.callbackToolCalls === 1
      && report.replayMatched
      && report.replayLlmRequests === 0
      && report.resumeReusedPrefix
      && report.combinedReplayMatched
      && report.refusalKind === "tape_identity"
      && report.deltasReceived.length > 0;
    if (!ok) process.exitCode = 1;
  } finally {
    await fake.close();
    await rm(root, { recursive: true, force: true });
  }
}

await main();
