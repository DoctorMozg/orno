import {
  isReportedUsage, OrnoError, run, type MiddlewareConfig,
  type Plan, type PlanContext, type PlanSpec, type RunContext,
} from "@doctormozg/orno";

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
  return tool ?? error.kind;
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
        max_subagent_depth: 0, allow_mutations: false, allow_network: false, on_parse_error: "fail",
      },
    },
  },
}) satisfies PlanSpec;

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
