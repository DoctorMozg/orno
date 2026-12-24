import { readFileSync } from "node:fs";
import { run } from "../../npm/orno/dist/index.js";

const rawConfig =
  process.argv[2] !== undefined ? process.argv[2] : readFileSync(0, "utf8");
const config = JSON.parse(rawConfig);

const workflow = config.workflow ?? "cross_host_matrix_v1";
const innerTimeoutMs = config.innerTimeoutMs ?? 15_000;
const budgetTimeoutSecs = config.budgetTimeoutSecs ?? 90;
const { pythonExecutable, spyScript, effectLog } = config;

let planEnv = {};
let runEnv = {};

const plan = (ctx) => {
  planEnv = { ...ctx.env };
  return {
    workflow,
    budget: {
      max_agent_calls: 1,
      max_cmd_calls: 8,
      timeout_secs: budgetTimeoutSecs,
    },
    commands: {
      step_a: { argv: [pythonExecutable, spyScript, effectLog, "a"] },
      step_b: { argv: [pythonExecutable, spyScript, effectLog, "b"] },
      step_c: { argv: [pythonExecutable, spyScript, effectLog, "c"] },
    },
  };
};

const callback = async (ctx) => {
  runEnv = { ...ctx.env };
  const a = await ctx.cmd.step_a(["one"]);
  const bArg = ctx.env.MODE === "resumed" ? "two-changed" : "two";
  const b = await ctx.cmd.step_b([bArg]);
  const c = await ctx.cmd.step_c(["three"]);
  return {
    mode: ctx.env.MODE,
    tag: ctx.env.TAG,
    results: [a.stdout.trim(), b.stdout.trim(), c.stdout.trim()],
  };
};

const options = {
  cwd: config.cwd,
  signal: AbortSignal.timeout(innerTimeoutMs),
  ...(config.env === undefined ? {} : { env: config.env }),
  ...(config.record === undefined ? {} : { record: config.record }),
  ...(config.replay === undefined ? {} : { replay: config.replay }),
  ...(config.resume === undefined ? {} : { resume: config.resume }),
};

try {
  const result = await run(plan, callback, options);
  process.stdout.write(
    `${JSON.stringify({
      run_id: result.runId,
      output: result.output,
      plan_env: planEnv,
      run_env: runEnv,
    })}\n`,
  );
} catch (error) {
  const payload = {
    name: error instanceof Error ? error.name : typeof error,
    message: error instanceof Error ? error.message : String(error),
    details:
      error !== null && typeof error === "object" && "details" in error
        ? error.details
        : undefined,
  };
  process.stderr.write(`${JSON.stringify(payload)}\n`);
  process.exitCode = 1;
}
