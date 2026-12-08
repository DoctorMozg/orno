import { execFileSync } from "node:child_process";
import { closeSync, openSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { devNull, tmpdir } from "node:os";
import { join } from "node:path";
import { parseArgs } from "node:util";
import {
  OrnoError, run, secret,
  type AgentConfig, type CmdResult, type EventEnvelope, type MergeBranchResult,
  type PlanContext, type PlanSpec, type RunOptions, type TokenUsage,
} from "@doctormozg/orno";

const tasks = ["alpha", "beta"] as const;
const integrationBranch = "integration";
const demoToken = "orno-example-token-00000000";
const tokenName = "ORNO_EXAMPLE_TOKEN";
const greeting = "hello";

const writeNote = `
  const { readFileSync, writeFileSync } = require("node:fs");
  const file = process.argv[1];
  writeFileSync(file, readFileSync(0, "utf8"), { flag: "wx" });
  // Put each synthetic value in its own stream to check both redaction paths.
  const contact = ["review", "example.test"].join("@");
  console.log(process.env.ORNO_EXAMPLE_LABEL + ": " + process.env.ORNO_EXAMPLE_TOKEN);
  console.error(contact);
`;

// The merge queue runs this command after each branch lands.
const verifyNotes = `
  const { existsSync, readFileSync } = require("node:fs");
  const word = process.argv[1];
  let found = false;
  for (const task of process.argv.slice(2)) {
    const file = task + ".txt";
    if (!existsSync(file)) continue;
    found = true;
    if (readFileSync(file, "utf8") !== word + " from " + task + "\\n") {
      throw new Error("unexpected contents of " + file);
    }
  }
  if (!found) throw new Error("no example files were merged");
`;

interface AgentOptions {
  readonly model: string;
  readonly baseUrl?: string;
  readonly mcp?: { readonly url: string; readonly tool: string };
}

interface ExampleOutput {
  readonly branch: string;
  readonly commit: string;
  readonly files: Record<string, string>;
  readonly merged: MergeBranchResult[];
  readonly secretRedacted: boolean;
  readonly piiRedacted: boolean;
  readonly agent?: { readonly summary: string; readonly usage: TokenUsage };
}

function initRepository(cwd: string, env: Record<string, string>): void {
  const git = (...args: string[]): void => {
    execFileSync("git", args, { cwd, env, stdio: ["ignore", "ignore", "pipe"] });
  };
  git("init", "--quiet", "--initial-branch=main", "--template=");
  git("config", "user.name", "Orno Example");
  git("config", "user.email", "example@example.invalid");
  git("commit", "--quiet", "--allow-empty", "-m", "Initialize example");
}

function makeWorkerEnv(): Record<string, string> {
  const env: Record<string, string> = { GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: devNull };
  for (const name of ["PATH", "HOME", "USERPROFILE", "SystemRoot", "TMPDIR", "TEMP", "TMP"]) {
    const value = process.env[name];
    if (value !== undefined) env[name] = value;
  }
  return env;
}

function makeSecrets(agent: AgentOptions | undefined): Record<string, string> {
  const secrets: Record<string, string> = { [tokenName]: demoToken };
  if (agent) {
    const key = process.env.OPENROUTER_API_KEY;
    if (!key) throw new Error("--agent requires OPENROUTER_API_KEY");
    secrets.OPENROUTER_API_KEY = key;
  }
  return secrets;
}

function configureAgent(options: AgentOptions): AgentConfig {
  return {
    provider: "openrouter",
    model: options.model,
    ...(options.baseUrl === undefined ? {} : { base_url: options.baseUrl }),
    system: "Summarize the verified files in one short sentence.",
    allowed_tools: options.mcp === undefined ? [] : [`mcp.reference.${options.mcp.tool}`],
    middleware: {
      cache_telemetry: {},
      context_budget: { window_tokens: 16_000, completion_reserve: 2_000 },
    },
    output_schema: {
      type: "object",
      required: ["summary"],
      properties: { summary: { type: "string" } },
      additionalProperties: false,
    },
    policy: {
      max_iterations: 4,
      max_total_tokens: 4_000,
      max_tool_calls: 3,
      max_subagent_depth: 0,
      // Orno classifies MCP tools as both mutating and networked.
      allow_mutations: options.mcp !== undefined,
      allow_network: options.mcp !== undefined,
      on_parse_error: "retry_once",
    },
  };
}

function checkedStdout(result: CmdResult, operation: string): string {
  if (!result.ok) {
    throw new Error(`${operation} failed (exit ${result.exit_code}): ${result.stderr.trim()}`);
  }
  return result.stdout;
}

async function runExample(
  cwd: string,
  agent: AgentOptions | undefined,
  secrets: Record<string, string>,
  options: RunOptions,
): Promise<void> {
  const agents: Record<string, AgentConfig> = agent ? { summarize: configureAgent(agent) } : {};
  const plan = (ctx: PlanContext) => {
    const word = ctx.env.GREETING;
    if (!word) throw new Error("missing pipeline GREETING");
    return {
      budget: { max_agent_calls: 1, max_cmd_calls: 4, timeout_secs: 60 },
      middleware: {
        pii: { recognizers: [{ id: "contact", kind: "email", action: "redact" }] },
      },
      git: { repo: ".", max_worktrees: tasks.length, merge_into: [integrationBranch] },
      commands: {
        write: {
          argv: [process.execPath, "-e", writeNote],
          env: { [tokenName]: secret(tokenName) },
        },
        verify: { argv: [process.execPath, "-e", verifyNotes, word, ...tasks], timeout_secs: 10 },
        read: { argv: ["git", "show"] },
      },
      agents,
      ...(agent?.mcp === undefined ? {} : {
        mcp_servers: { reference: { transport: "http", url: agent.mcp.url, call_timeout_secs: 10 } },
      }),
    } satisfies PlanSpec;
  };

  const result = await run(plan, async (ctx): Promise<ExampleOutput> => {
    const worktrees = await Promise.all(tasks.map((name) => ctx.worktree.create({
      name, base: "main", phase: "prepare", label: name,
    })));
    await Promise.all(worktrees.map(async (workspace) => {
      const name = workspace.name;
      const result = await ctx.cmd.write([`${name}.txt`], {
        workspace,
        stdin: `${ctx.env.GREETING} from ${name}\n`,
        env: { ORNO_EXAMPLE_LABEL: name },
        timeout_secs: 10,
        phase: "write",
        label: name,
      });
      if (checkedStdout(result, `write ${name}`).trim() !== `${name}: ***`
          || result.stderr.trim() !== "[REDACTED:EMAIL]") {
        throw new Error("command output did not redact the synthetic token and email");
      }
    }));

    // Orno commits each worktree's changes and advances the target only after verification.
    const merge = await ctx.merge({
      into: integrationBranch, branches: worktrees, verify: "verify",
      phase: "merge", label: integrationBranch,
    });
    const failed = merge.results.filter(({ status }) => status !== "merged");
    if (failed.length > 0) {
      throw new Error(`Merge failed: ${failed.map(({ name, status }) => `${name}: ${status}`).join(", ")}`);
    }

    const files = Object.fromEntries(await Promise.all(tasks.map(async (name) => {
      const file = `${name}.txt`;
      const result = await ctx.cmd.read([`${merge.into}:${file}`], {
        phase: "report", label: file, timeout_secs: 10,
      });
      return [file, checkedStdout(result, `read ${file}`).trimEnd()] as const;
    })));
    const output = {
      branch: merge.into, commit: merge.head_sha, files, merged: merge.results,
      secretRedacted: true, piiRedacted: true,
    };
    // Reading an undeclared agent throws, so check the declared names first.
    if (!("summarize" in ctx.agent)) return output;
    const summarize = ctx.agent.summarize;
    if (!summarize) return output;

    const prompt = agent?.mcp
      ? "Look up one note using the configured reference tool, then summarize the verified files."
      : "Summarize the verified files.";
    const response = await summarize(prompt, {
      input: { files }, timeout_secs: 45, phase: "summarize", label: "report",
    });
    const payload = response.json;
    if (typeof payload !== "object" || payload === null
        || !("summary" in payload) || typeof payload.summary !== "string") {
      throw new Error("Agent response is missing its summary");
    }
    return { ...output, agent: { summary: payload.summary, usage: response.usage } };
  }, {
    ...options,
    cwd,
    env: { GREETING: greeting },
    secrets,
  });
  console.log(JSON.stringify(result, null, 2));
}

async function demonstrateFailure(cancel: boolean, options: RunOptions): Promise<void> {
  const controller = new AbortController();
  await run(
    () => ({ budget: { max_agent_calls: 1, timeout_secs: cancel ? 30 : 1 } }),
    async () => {
      if (cancel) controller.abort();
      else await new Promise<void>(() => {}); // Leave the callback pending until the worker times out.
    },
    { ...options, signal: controller.signal },
  );
}

async function main(): Promise<void> {
  const { values } = parseArgs({ options: {
    agent: { type: "boolean" },
    model: { type: "string" },
    "base-url": { type: "string" },
    "mcp-url": { type: "string" },
    "mcp-tool": { type: "string" },
    events: { type: "string" },
    cancel: { type: "boolean" },
    timeout: { type: "boolean" },
    help: { type: "boolean" },
  } });
  if (values.help) {
    console.log("Usage: node examples/dist/pipeline.js [--events PATH] "
      + "[--agent [--model MODEL] [--base-url URL] [--mcp-url URL [--mcp-tool NAME]]] "
      + "[--cancel | --timeout]");
    return;
  }
  if (values.cancel && values.timeout) throw new Error("Choose either --cancel or --timeout");
  if (values.agent && (values.cancel || values.timeout)) {
    throw new Error("Choose either an agent run or a failure demo");
  }
  const baseUrl = values["base-url"];
  const mcpUrl = values["mcp-url"];
  const mcpTool = values["mcp-tool"];
  if (!values.agent && [values.model, baseUrl, mcpUrl, mcpTool].some((value) => value !== undefined)) {
    throw new Error("--model, --base-url and MCP options require --agent");
  }
  if (mcpTool !== undefined && mcpUrl === undefined) throw new Error("--mcp-tool requires --mcp-url");
  if (mcpTool !== undefined && !/^[\w-]+$/.test(mcpTool)) {
    throw new Error("--mcp-tool must be one exact tool name");
  }
  if (baseUrl !== undefined) {
    const url = new URL(baseUrl);
    if (url.protocol !== "http:" || !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)) {
      throw new Error("--base-url must be a loopback HTTP mock endpoint");
    }
  }

  const agent: AgentOptions | undefined = values.agent ? {
    model: values.model ?? "openai/gpt-5-mini",
    ...(baseUrl === undefined ? {} : { baseUrl }),
    ...(mcpUrl === undefined ? {} : { mcp: { url: mcpUrl, tool: mcpTool ?? "search_docs" } }),
  } : undefined;
  const workerEnv = makeWorkerEnv();
  const secrets = makeSecrets(agent);
  const eventsFile = values.events === undefined ? undefined : openSync(values.events, "wx", 0o600);
  try {
    const options: RunOptions = {
      workerEnv,
      ...(eventsFile === undefined ? {} : {
        onEvent: (event: EventEnvelope): void => { writeFileSync(eventsFile, JSON.stringify(event) + "\n"); },
      }),
    };
    if (values.cancel || values.timeout) {
      await demonstrateFailure(values.cancel === true, options);
      return;
    }
    const cwd = await mkdtemp(join(tmpdir(), "orno-npm-example-"));
    try {
      initRepository(cwd, workerEnv);
      await runExample(cwd, agent, secrets, options);
    } finally {
      await rm(cwd, { recursive: true, force: true });
    }
  } finally {
    if (eventsFile !== undefined) closeSync(eventsFile);
  }
}

try {
  await main();
} catch (error) {
  const diagnostic = error instanceof OrnoError
    ? { name: error.name, message: error.message, kind: error.kind, details: error.details }
    : error instanceof Error ? { name: error.name, message: error.message }
    : { message: String(error) };
  console.error(JSON.stringify(diagnostic));
  process.exitCode = error instanceof Error && error.name === "AbortError" ? 130 : 1;
}
