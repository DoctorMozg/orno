import {
  EVENT_TYPES, HookAbort, isEvent, isReportedUsage, OrnoError, run, version, workerInfo, type AgentConfig, type AgentResult,
  type AssistantTurn, type BudgetKind, type ChatMessage, type ChatToolCall, type CmdCallOptions, type CallbackToolFn, type Effort, type EffortResolution,
  type EventEnvelope, type EventType, type HookContext, type KnownEvent, type LlmCallKind, type LoopHooks,
  type McpDefaults, type MiddlewareConfig, type NodeFailureDetails, type OrnoErrorDetails, type RawBlock, type ReasoningPart, type RefusalErrorDetails, type RefusalKind, type ReportedUsage,
  type RunOptions, type RunResult, type RunUsage, type TokenUsage, type ToolDenialCode, type Plan, type PlanContext,
  type PlanSpec, type RunContext, type WorkerTimeoutDetails, type AgentCallOptions, type RunSignal,
  type SdkAgentCallOptions, type StreamDelta,
} from "@doctormozg/orno";
import type { Effort as EventEffort, EffortResolution as EventEffortResolution } from "../dist/events.js";
import type { RunContext as PipelineRunContext } from "../dist/pipeline-types.js";

const result = await run(
  (ctx): { budget: PlanSpec["budget"]; commands: { greet: { argv: string[] } } } => {
    const planCtx: PlanContext = ctx;
    return {
      budget: { max_agent_calls: 1, timeout_secs: 30 },
      commands: { greet: { argv: [planCtx.run.id] } },
    };
  },
  async (ctx) => {
    const runCtx: RunContext = ctx;
    const greeting = await ctx.cmd.greet([runCtx.run.id]);
    // @ts-expect-error Only commands declared in the plan are callable.
    await ctx.cmd.missing();
    // @ts-expect-error Command arguments must be strings.
    await ctx.cmd.greet([1]);
    return { greeting: greeting.stdout, ok: greeting.ok };
  },
);

const checked: { greeting: string; ok: boolean } = result.output;
// @ts-expect-error The greeting is inferred as a string.
const invalid: number = result.output.greeting;
void checked;
void invalid;

interface Greeting {
  greeting: string;
  metadata: { labels: string[]; retryCount?: number };
}

const broadPlan: Plan = () => ({ budget: { max_agent_calls: 1, timeout_secs: 30 } });
const greeting = await run(broadPlan, (ctx): Greeting => {
  // @ts-expect-error A dynamically named command might not be declared.
  void ctx.cmd.optional();
  // @ts-expect-error Environment variables not provided may be undefined.
  const required: string = ctx.env.REQUIRED;
  void required;
  return { greeting: "hello", metadata: { labels: ["test"] } };
});
const typedGreeting: Greeting = greeting.output;
void typedGreeting;

// @ts-expect-error A plan must specify a budget and return synchronously.
void run(async () => ({}), () => undefined);
// @ts-expect-error Callback output must be JSON or void.
void run(() => ({ budget: { max_agent_calls: 1, timeout_secs: 30 } }), () => new Date());
// @ts-expect-error Non-JSON members also fail inside arrays and objects.
void run(broadPlan, () => ({ nested: [{ callback: () => 1 }] }));

await run(
  () => ({ budget: { max_agent_calls: 1, timeout_secs: 30 }, git: { repo: ".", max_worktrees: 1 } }),
  async (ctx) => {
    const tree = await ctx.worktree.create({ name: "named" });
    return tree.path;
  },
  { workerEnv: { PATH: "/usr/bin" } },
);

function inspectFailure(error: unknown): string | undefined {
  if (!(error instanceof OrnoError)) return undefined;
  const tool: string | undefined = error.tool_name;
  // @ts-expect-error Failure detail values need narrowing before use.
  const budgetKind: string = error.details.budget_kind;
  void budgetKind;
  if (error.details.kind === "tool_denied") {
    const reasonCode: ToolDenialCode = error.details.reason_code;
    return reasonCode;
  }
  if (error.details.kind === "protocol") return error.details.capability;
  if (error.details.kind === "worker") return error.details.signal ?? undefined;
  if (error.details.kind === "exception") return error.details.stack_tail;
  const node: string | undefined = error.node_id;
  return tool ?? node ?? error.kind;
}
void inspectFailure;

const middleware = {
  command_filter: {},
  compression: {},
  pii: {
    fields: [{ id: "contact", pointer: "/input/contact", action: "block" }],
    recognizers: [{ id: "marker", kind: "regex", pattern: "internal-id", action: "redact" }],
  },
  context_budget: { window_tokens: 16000, completion_reserve: 2000, tools: ["Read"] },
  cache_telemetry: {},
} satisfies MiddlewareConfig;

const middlewarePlan = () => ({
  budget: { max_agent_calls: 1, timeout_secs: 30 },
  middleware,
  agents: {
    review: {
      model: "gpt-5-mini",
      provider: "openai",
      middleware: { command_filter: false },
      policy: {
        max_iterations: 2, max_total_tokens: 4096, max_tool_calls: 2,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false,
      },
    },
  },
}) satisfies PlanSpec;

void run(middlewarePlan, async (ctx) => {
  const first = await ctx.agent.review("Read notes.txt");
  const second = await ctx.agent.review("", { history: first.transcript ?? [] });
  const history: ChatMessage[] = [
    { role: "user", content: "Read notes.txt" },
    {
      role: "tool_calls",
      calls: [{ call_id: "c1", fn_name: "Read", fn_arguments: { path: "notes.txt" } }],
      reasoning: [{ type: "block", data: { type: "thinking" } }],
    },
    { role: "tool_result", call_id: "c1", content: "ship on Friday" },
    { role: "assistant", content: second.text },
  ];
  const third = await ctx.agent.review("and then?", {
    history: [...history, ...(second.transcript ?? [])],
  });
  // @ts-expect-error A chat message role is user, assistant, tool_calls or tool_result.
  await ctx.agent.review("x", { history: [{ role: "system", content: "x" }] });
  const block: RawBlock = { provider: "anthropic", model: "claude-sonnet-4-5", data: { type: "server_tool_use" } };
  await ctx.agent.review("x", {
    history: [
      { role: "tool_calls", calls: [{ call_id: "c1", fn_name: "Read", fn_arguments: {} }], raw: [block] },
      { role: "tool_result", call_id: "c1", content: "ok" },
      { role: "assistant", content: "done", raw: [block] },
    ],
  });
  // @ts-expect-error Only assistant and tool_calls messages carry raw provider blocks.
  await ctx.agent.review("x", { history: [{ role: "user", content: "x", raw: [block] }] });
  // @ts-expect-error A raw block names the provider it came from.
  const unnamed: RawBlock = { model: "claude-sonnet-4-5", data: {} };
  void unnamed;
  return third.text;
});

void run(middlewarePlan, async (ctx) => {
  const thinking: ReasoningPart[] = [{ type: "text", text: "the notes say Friday" }, { type: "signature", signature: "sig" }];
  const reasoned: ChatMessage[] = [
    {
      role: "tool_calls",
      calls: [{ call_id: "c1", fn_name: "Read", fn_arguments: { path: "notes.txt" } }],
      content: "Let me read the notes first.",
      reasoning: thinking,
    },
    { role: "tool_result", call_id: "c1", content: "ship on Friday" },
    { role: "assistant", content: "Friday.", reasoning: thinking },
  ];
  const answer = await ctx.agent.review("and then?", { history: reasoned });
  for (const message of answer.transcript ?? []) {
    if (message.role === "assistant") {
      const kept: ReasoningPart[] | undefined = message.reasoning;
      void kept;
    } else if (message.role === "tool_calls") {
      const prose: string | undefined = message.content;
      void prose;
    }
  }
  // @ts-expect-error A tool turn's prose is text.
  const numeric: ChatMessage = { role: "tool_calls", calls: [], content: 42 };
  void numeric;
  // @ts-expect-error Only assistant and tool_calls turns carry provider reasoning.
  const userReasoning: ChatMessage = { role: "user", content: "x", reasoning: thinking };
  void userReasoning;
  return answer.text;
});

void run(middlewarePlan, async (ctx) => {
  const review = await ctx.agent.review("Summarize findings", { input: { title: "Example" } });
  return review.text;
}, { onEvent({ event }): void {
  if (event.type === "llm_response_received" && isReportedUsage(event.reported_usage)) {
    const readCount: number | null = event.reported_usage.cache_read_tokens;
    void readCount;
  }
} });

// @ts-expect-error A regex recognizer needs a pattern.
const invalidRecognizer: MiddlewareConfig = { pii: { recognizers: [{ id: "broken", kind: "regex", action: "redact" }] } };
// @ts-expect-error Middleware defaults use settings objects and false.
const invalidSetting: MiddlewareConfig = { command_filter: true };
void invalidRecognizer;
void invalidSetting;

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false;

function narrowEvents({ event }: EventEnvelope): void {
  if (isEvent(event, "run_finished")) {
    const ok: boolean = event.ok;
    const failed: readonly string[] = event.failed_nodes;
    const error = event.error;
    if (error?.kind === "budget_exceeded") {
      const kind: BudgetKind = error.budget_kind;
      void kind;
    }
    // @ts-expect-error run_finished declares no node_id, so it stays unknown.
    const nodeId: string = event.node_id;
    void ok, failed, nodeId;
  }
  if (isEvent(event, "node_finished")) {
    const failure = event.failure;
    if (failure?.kind === "tool_denied") {
      const code: ToolDenialCode = failure.reason_code;
      // @ts-expect-error reason_code is a closed set of codes.
      const wrong: ToolDenialCode = "made_up";
      void code, wrong;
    }
  }
  if (isEvent(event, "llm_request_failed") && event.failure.kind === "api_error") {
    const status: number = event.failure.status;
    void status;
  }
  if (isEvent(event, "llm_response_received")) {
    const usage: Equal<typeof event.reported_usage, ReportedUsage | null | undefined> = true;
    void usage;
  }
  // @ts-expect-error Only generated event types can be narrowed to.
  isEvent(event, "no_such_event");
  // Events from a newer engine still type-check: the envelope stays open.
  const future: EventEnvelope["event"] = { type: "from_a_newer_engine", detail: 1 };
  const known: KnownEvent = { type: "run_started", orno_version: "3.0.0", run_id: "run_1" };
  const types: readonly EventType[] = EVENT_TYPES;
  void future, known, types;
}
void narrowEvents;
const effortLevels: Equal<EffortResolution["requested"], "NONE" | "LOW" | "MEDIUM" | "HIGH" | "XHIGH" | "MAX"> = true;
const configEffort: Equal<NonNullable<AgentConfig["effort"]>, Effort> = true;
void effortLevels, configEffort;
// The package's pipeline types and the generated event types describe one wire shape.
const sameEffort: Equal<Effort, EventEffort> = true;
const sameEffortResolution: Equal<EffortResolution, EventEffortResolution> = true;
void sameEffort, sameEffortResolution;

function inspectUsage(agent: AgentResult, finished: RunResult<null>): number {
  const usage: TokenUsage = agent.usage;
  // Absent when replaying a 2.3 tape, and the cache counts when the provider reports none.
  const total: number | undefined = usage.total_tokens;
  const cacheRead: number | null | undefined = usage.cache_read_tokens;
  const cacheWrite: number | null | undefined = usage.cache_write_tokens;
  // @ts-expect-error total_tokens may be absent.
  const requiredTotal: number = usage.total_tokens;
  // @ts-expect-error cache_read_tokens may be absent.
  const requiredCacheRead: number = usage.cache_read_tokens;
  const effort: EffortResolution | null | undefined = agent.effort;
  if (agent.effort) {
    const requested: Effort = agent.effort.requested;
    const resolved: string | null = agent.effort.resolved;
    void requested, resolved;
  }
  // @ts-expect-error effort is absent when the agent sets none.
  const alwaysEffort: EffortResolution = agent.effort;
  const runUsage: RunUsage = finished.usage;
  const runTotal: number = finished.usage.total_tokens;
  void total, cacheRead, cacheWrite, requiredTotal, requiredCacheRead, effort, alwaysEffort, runUsage;
  return runTotal;
}
void inspectUsage;

function spendOf(error: OrnoError): number | undefined {
  const spend: RunUsage | undefined = error.details.spend;
  return spend?.total_tokens;
}
void spendOf;

const mcpDefaults: McpDefaults = { call_timeout_secs: null };
// @ts-expect-error A call timeout is a number of seconds.
const wrongMcpDefaults: McpDefaults = { call_timeout_secs: "30" };
void mcpDefaults, wrongMcpDefaults;

const withImages: ChatMessage[] = [
  { role: "user", content: "Describe it.", images: [{ media_type: "image/png", data: "iVBORw0KGgo=" }] },
  { role: "tool_result", call_id: "c1", content: "a chart", images: [{ media_type: "image/jpeg", data: "/9j/4AAQ" }] },
];
// @ts-expect-error An image needs its base64 data.
const imageWithoutData: ChatMessage = { role: "user", content: "x", images: [{ media_type: "image/png" }] };
// @ts-expect-error images is a list of images.
const imagesNotAList: ChatMessage = { role: "user", content: "x", images: { media_type: "image/png", data: "iVBORw0KGgo=" } };
void withImages, imageWithoutData, imagesNotAList;

const secretMap: Record<string, string> = { API_TOKEN: "value" };
void run(broadPlan, () => undefined, {
  secrets: secretMap,
  maxParallel: 2,
  excerptBytes: 8192,
  maxNodeOutputBytes: 1_000_000,
  onEventError: "raise",
});
void run(broadPlan, () => undefined, { secrets: { API_TOKEN: "value" }, onEventError: "log" });
// @ts-expect-error Secrets map names to values; a names list is the 2.x shape.
void run(broadPlan, () => undefined, { secrets: ["API_TOKEN"] });
// @ts-expect-error Secret values are strings.
void run(broadPlan, () => undefined, { secrets: { API_TOKEN: 1 } });
// @ts-expect-error onEventError is "log" or "raise".
void run(broadPlan, () => undefined, { onEventError: "ignore" });

const info = await workerInfo();
const compatible: boolean = info.compatible;
const workerVersion: string = info.version;
const source: "env" | "bundled" | "path" = info.source;
const sdkVersion: string = version;
void compatible, workerVersion, source, sdkVersion;

function timeoutPhase(details: WorkerTimeoutDetails): "handshake" | "run" {
  const elapsed: number = details.elapsed_secs;
  const timer: number = details.timeout_secs;
  if (details.phase === "run") {
    const budget: number | undefined = details.budget_secs;
    const margin: number | undefined = details.margin_secs;
    void budget, margin;
  }
  // @ts-expect-error A handshake timeout carries no budget_secs.
  const unnarrowed: number = details.budget_secs;
  void elapsed, timer, unnarrowed;
  return details.phase;
}
void timeoutPhase;

const handshakeTimeout: WorkerTimeoutDetails = {
  kind: "worker_timeout", phase: "handshake", timeout_secs: 30, elapsed_secs: 30.01,
};
const runTimeout: WorkerTimeoutDetails = {
  kind: "worker_timeout", phase: "run", timeout_secs: 0.5, elapsed_secs: 1.6, budget_secs: 30, margin_secs: 60,
};
void handshakeTimeout, runTimeout;

// tsconfig.test.json declares no DOM or Node types, so a structural signal stands in for AbortController's.
const callSignal: RunSignal = { aborted: false, addEventListener() {}, removeEventListener() {} };
const cancelPlan = () => ({
  budget: { max_agent_calls: 1, timeout_secs: 30 },
  agents: {
    review: {
      model: "gpt-5-mini",
      provider: "openai",
      policy: {
        max_iterations: 2, max_total_tokens: 4096, max_tool_calls: 2,
        max_subagent_depth: 0, allow_mutations: false, allow_network: false,
      },
    },
  },
  commands: { greet: { argv: ["echo"] } },
}) satisfies PlanSpec;
void run(cancelPlan, async (ctx) => {
  const options: SdkAgentCallOptions = { input: { title: "Example" }, signal: callSignal };
  const first = await ctx.agent.review("Summarize", options);
  const second = await ctx.agent.review("Again", { signal: callSignal, history: first.transcript ?? [] });
  // @ts-expect-error Only agent calls take a per-call signal.
  await ctx.cmd.greet([], { signal: callSignal });
  return second.text;
});
// @ts-expect-error The pipeline's AgentCallOptions has no signal; per-call cancel is SDK-only.
const pipelineOptions: AgentCallOptions = { signal: callSignal };
void pipelineOptions;

const onDelta = (delta: StreamDelta): void => {
  const kind: "text" = delta.kind;
  const text: string = delta.text;
  const nodeId: string = delta.nodeId;
  // @ts-expect-error A delta is read-only.
  delta.text = "changed";
  void kind, text, nodeId;
};
void run(cancelPlan, async (ctx) => {
  const streamed = await ctx.agent.review("Stream", { onDelta });
  const options: SdkAgentCallOptions = { input: { title: "Example" }, onDelta, signal: callSignal };
  await ctx.agent.review("Both", options);
  await ctx.agent.review("Inline", { onDelta: (delta) => void delta.nodeId });
  // @ts-expect-error A delta handler receives a StreamDelta, not a string.
  await ctx.agent.review("Wrong", { onDelta: (delta: string) => void delta });
  // @ts-expect-error Only agent calls stream deltas.
  await ctx.cmd.greet([], { onDelta });
  return streamed.text;
});
// @ts-expect-error The pipeline's AgentCallOptions has no onDelta; deltas are SDK-only.
const pipelineDeltaOptions: AgentCallOptions = { onDelta };
void pipelineDeltaOptions;

const hookOption: Equal<Pick<RunOptions, "hooks">, { hooks?: LoopHooks }> = true;
const llmCallKinds: Equal<LlmCallKind, "turn" | "summary" | "other"> = true;
const hookContext: Equal<HookContext, {
  readonly nodeId: string;
  readonly agentName: string;
  readonly depth: number;
  readonly iteration: number;
}> = true;
const assistantTurn: Equal<AssistantTurn, {
  readonly content: string;
  readonly calls: readonly ChatToolCall[];
  readonly reasoning: readonly unknown[];
  readonly raw: readonly RawBlock[];
}> = true;
void hookOption, llmCallKinds, hookContext, assistantTurn;

const emptyHooks: LoopHooks = {};
void run(cancelPlan, () => undefined, { hooks: emptyHooks });
void run(cancelPlan, () => undefined, { hooks: { beforeLlmCall() {} } });

const beforeLlmCallReturn: Equal<ReturnType<NonNullable<LoopHooks["beforeLlmCall"]>>, void | Promise<void>> = true;
const beforeDispatchReturn: Equal<ReturnType<NonNullable<LoopHooks["beforeDispatch"]>>, void | Promise<void>> = true;
const afterResultReturn: Equal<ReturnType<NonNullable<LoopHooks["afterResult"]>>, void | Promise<void>> = true;
void beforeLlmCallReturn, beforeDispatchReturn, afterResultReturn;

const beforeLlmCallParameters: Equal<Parameters<NonNullable<LoopHooks["beforeLlmCall"]>>, [HookContext, LlmCallKind]> = true;
const beforeDispatchParameters: Equal<Parameters<NonNullable<LoopHooks["beforeDispatch"]>>, [HookContext, AssistantTurn]> = true;
const afterResultParameters: Equal<Parameters<NonNullable<LoopHooks["afterResult"]>>, [
  HookContext, ChatToolCall, Extract<ChatMessage, { role: "tool_result" }>,
]> = true;
void beforeLlmCallParameters, beforeDispatchParameters, afterResultParameters;

const loopHooks: LoopHooks = {
  beforeLlmCall(ctx, kind): void {
    const context: HookContext = ctx;
    const callKind: LlmCallKind = kind;
    const scopes: [string, string, number, number] = [ctx.nodeId, ctx.agentName, ctx.depth, ctx.iteration];
    // @ts-expect-error Hook context is read-only.
    ctx.iteration = 4;
    if (callKind === "other") throw new HookAbort("declined");
    void context, scopes;
  },
  async beforeDispatch(_ctx, turn): Promise<void> {
    const assistant: AssistantTurn = turn;
    const fullTurn: [string, readonly ChatToolCall[], readonly unknown[], readonly RawBlock[]] = [
      turn.content, turn.calls, turn.reasoning, turn.raw,
    ];
    // @ts-expect-error The list of proposed calls is read-only.
    turn.calls.pop();
    void assistant, fullTurn;
  },
  afterResult(_ctx, call, result): void {
    const tool: ChatToolCall = call;
    const message: Extract<ChatMessage, { role: "tool_result" }> = result;
    void tool, message;
  },
};
const hookAbort: Error = new HookAbort("declined");
const hookAbortReason: string = new HookAbort("declined").reason;
void hookAbort, hookAbortReason;
void run(cancelPlan, () => undefined, { hooks: loopHooks });

const wrongHookSignatures: LoopHooks = {
  // @ts-expect-error The only model call kinds are turn, summary, and other.
  beforeLlmCall: (_ctx: HookContext, _kind: "retry"): void => {},
  // @ts-expect-error The dispatch hook receives the assistant turn, including its tool calls.
  beforeDispatch: (_ctx: HookContext, _turn: string): void => {},
  // @ts-expect-error The result hook receives a tool result message.
  afterResult: (_ctx: HookContext, _call: ChatToolCall, _result: Extract<ChatMessage, { role: "assistant" }>): void => {},
};
void wrongHookSignatures;

const noPlanHooks: "hooks" extends keyof PlanSpec ? never : true = true;
const noPipelineContextHooks: "hooks" extends keyof PipelineRunContext ? never : true = true;
const noSdkContextHooks: "hooks" extends keyof RunContext ? never : true = true;
void noPlanHooks, noPipelineContextHooks, noSdkContextHooks;

const nullableOAuthPlan = {
  budget: { max_agent_calls: 1, timeout_secs: 30, max_total_tokens: null },
  git: null,
  mcp_defaults: null,
  retry: null,
  mcp_servers: {
    clientSecret: {
      transport: "http",
      url: "https://example.org/mcp",
      auth: { kind: "oauth_client_secret", client_id: "sdk", client_secret: { $secret: "CLIENT_SECRET" }, resource: null },
    },
    jwt: {
      transport: "http",
      url: "https://example.org/mcp",
      auth: { kind: "oauth_private_key_jwt", client_id: "sdk", private_key: { $secret: "KEY" }, algorithm: "ES256", audience: null },
    },
  },
} satisfies PlanSpec;
void nullableOAuthPlan;

function inspectNodeDetails(details: NodeFailureDetails): string | undefined {
  const id: string | undefined = details.node_id;
  if (details.kind === "no_executor_registered") return details.node_kind;
  if (details.kind === "cancelled") return details.reason;
  // @ts-expect-error Other failure kinds do not carry node_kind.
  return details.node_kind ?? id;
}
void inspectNodeDetails;

async function callWithUndefinedOptions(ctx: PipelineRunContext): Promise<void> {
  await ctx.agent.review("review", { input: undefined, phase: undefined, history: undefined, timeout_secs: undefined, workspace: undefined });
  await ctx.cmd.greet([], { stdin: undefined, env: undefined, label: undefined, timeout_secs: undefined, workspace: undefined });
  const tree = await ctx.worktree?.create({ name: "checkout", base: undefined, label: undefined });
  if (tree) await ctx.merge?.({ into: "combined", branches: [tree], verify: undefined, message: undefined, phase: undefined });
}
void callWithUndefinedOptions;

const omittedRunOptions: RunOptions = {
  cwd: undefined, env: undefined, workerEnv: undefined, secrets: undefined, signal: undefined,
  onEvent: undefined, onEventError: undefined, timeoutSecs: undefined, maxParallel: undefined,
  excerptBytes: undefined, maxNodeOutputBytes: undefined, tools: undefined, hooks: undefined,
};

void run(() => ({ ...middlewarePlan(), commands: { greet: { argv: ["echo"] } } }), async (ctx) => {
  const agentOptions: SdkAgentCallOptions = {
    phase: undefined, label: undefined, timeout_secs: undefined, history: undefined,
    input: undefined, workspace: undefined, signal: undefined, onDelta: undefined,
  };
  const cmdOptions: CmdCallOptions = {
    phase: undefined, label: undefined, env: undefined, timeout_secs: undefined, workspace: undefined,
  };
  await ctx.agent.review("hello", agentOptions);
  await ctx.cmd.greet([], cmdOptions);
}, omittedRunOptions);

const contextualTool: CallbackToolFn = (args, context) => {
  // @ts-expect-error The agent node ID is supplied by the SDK.
  context.agentNodeId = "another#1";
  return args.name ?? context.agentNodeId;
};
const oneArgumentTool: CallbackToolFn = (args) => args.name ?? null;
void contextualTool, oneArgumentTool;

const refusalKinds: Equal<
  RefusalKind,
  | "invalid_options"
  | "tape_io"
  | "tape_format"
  | "tape_identity"
  | "tape_privacy"
  | "plan_invalid"
  | "preflight_failed"
> = true;
// @ts-expect-error RefusalKind is limited to the seven snake_case refusal codes.
const invalidRefusalKind: RefusalKind = "unknown_refusal";
const refusalDetails: RefusalErrorDetails = { kind: "preflight_failed" };
const refusalAsErrorDetails: OrnoErrorDetails = refusalDetails;
void refusalKinds, invalidRefusalKind, refusalAsErrorDetails;

const tapeOptionShape: Equal<
  Pick<RunOptions, "record" | "replay" | "resume">,
  {
    record?: string | undefined;
    replay?: string | undefined;
    resume?: string | undefined;
  }
> = true;
const omittedTapeOptions: RunOptions = { record: undefined, replay: undefined, resume: undefined };
void tapeOptionShape, omittedTapeOptions;

void run(broadPlan, () => undefined, { record: "run.ndjson" });
void run(broadPlan, () => undefined, { replay: "run.ndjson" });
void run(broadPlan, () => undefined, { resume: "base.ndjson", record: "combined.ndjson" });
// @ts-expect-error Tape record path must be a string.
void run(broadPlan, () => undefined, { record: 123 });
// @ts-expect-error Tape replay path must be a string.
void run(broadPlan, () => undefined, { replay: true });
// @ts-expect-error Tape resume path must be a string.
void run(broadPlan, () => undefined, { resume: ["tape.ndjson"] });
// @ts-expect-error Tape paths cannot be null.
const nullTapeOption: RunOptions = { record: null };
void nullTapeOption;

function inspectRefusal(error: unknown): RefusalKind | undefined {
  if (!(error instanceof OrnoError)) return undefined;
  if (error.details.kind === "invalid_options") {
    const kind: RefusalKind = error.details.kind;
    return kind;
  }
  if (error.details.kind === "tape_identity") {
    const kind: RefusalKind = error.details.kind;
    return kind;
  }
  return undefined;
}
void inspectRefusal;
