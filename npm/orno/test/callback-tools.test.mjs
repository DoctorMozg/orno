import assert from "node:assert/strict";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import * as orno from "../dist/index.js";
import { FakeLlm } from "../dist/testing.js";

const { OrnoError, run } = orno;

// Callback tools need the real worker, so never fall back to mock-engine.mjs.
const binaryName = process.platform === "win32" ? "orno.exe" : "orno";
const builtBinary = fileURLToPath(new URL(`../../../target/debug/${binaryName}`, import.meta.url));
if (!process.env.ORNO_BINARY && existsSync(builtBinary)) process.env.ORNO_BINARY = builtBinary;
const skip = process.env.ORNO_BINARY ? false : "build target/debug/orno first or set ORNO_BINARY";

const MODEL = "claude-test";
const workerEnv = { ...process.env };
delete workerEnv.ANTHROPIC_API_KEY;

function callbackPlan(baseUrl, { timeoutSecs } = {}) {
  const lookup = {
    description: "Look a user up by name.",
    input_schema: { type: "object", properties: { q: { type: "string" } } },
    effect: "read_only",
  };
  if (timeoutSecs !== undefined) lookup.timeout_secs = timeoutSecs;
  return {
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    agents: {
      helper: {
        provider: "anthropic",
        model: MODEL,
        base_url: baseUrl,
        allowed_tools: ["callback.lookup"],
        policy: {
          max_iterations: 2,
          max_total_tokens: 10_000,
          max_tool_calls: 1,
          max_subagent_depth: 0,
          allow_network: false,
          allow_mutations: false,
          max_parse_retries: 0,
        },
      },
    },
    callback_tools: { lookup },
  };
}

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-callback-tools-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

async function withFake(t) {
  const fake = await FakeLlm.start();
  t.after(() => fake.close());
  return fake;
}

// Assertions must not depend on whether orno sends a plain string or content blocks.
function textOf(content) {
  if (typeof content === "string") return content;
  assert.ok(Array.isArray(content), `unexpected content ${JSON.stringify(content)}`);
  return content.map((block) => textOf(block.text ?? block.content ?? "")).join("");
}

// The text of the single `tool_result` block in the request's last message.
function toolResultText(request) {
  const last = request.messages.at(-1);
  assert.ok(Array.isArray(last.content), `no tool_result in ${JSON.stringify(last)}`);
  const results = last.content.filter((block) => block.type === "tool_result");
  assert.equal(results.length, 1, JSON.stringify(results));
  return textOf(results[0].content);
}

// The tool_result of an ok:false reply. orno sends no `is_error` flag to Anthropic, so the
// error shape is the evidence: its "error: " prefix around the SDK's `${name}: ${message}`.
function toolErrorText(request) {
  const text = toolResultText(request);
  assert.match(text, /^error: [A-Za-z]*Error: /);
  return text;
}

// One `helper` call scripted to use `callback.lookup` once, then answer `done`.
async function askWithTools(fake, plan, tools, cwd) {
  fake.reply({ toolCalls: [{ name: "callback_lookup", input: { q: "ada" } }] });
  fake.reply({ text: "done" });
  let result;
  await run(
    () => plan,
    async (ctx) => {
      result = await ctx.agent.helper("Who is ada?");
    },
    { cwd, workerEnv, tools },
  );
  return result;
}

test("callback tool result reaches the model", { skip }, async (t) => {
  const fake = await withFake(t);
  const seen = [];
  const lookup = async (args) => {
    seen.push(args);
    return { name: "ada", role: "admin-since-2019" };
  };

  const result = await askWithTools(fake, callbackPlan(fake.baseUrl), { lookup }, tempDir(t));

  assert.deepEqual(seen, [{ q: "ada" }]);
  assert.equal(result.text, "done");
  assert.equal(fake.requests.length, 2);
  assert.ok(toolResultText(fake.requests[1]).includes("admin-since-2019"));
});

test("callback tool may be a synchronous function", { skip }, async (t) => {
  const fake = await withFake(t);
  const lookup = (args) => `user ${args.q} is an admin`;

  await askWithTools(fake, callbackPlan(fake.baseUrl), { lookup }, tempDir(t));

  assert.ok(toolResultText(fake.requests[1]).includes("user ada is an admin"));
});

test("callback tool exception goes to the model and the run finishes", { skip }, async (t) => {
  const fake = await withFake(t);
  const lookup = async (args) => {
    throw new Error(`no user named ${args.q}`);
  };
  // The host reports handler failures on stderr; keep the test output quiet and check it.
  const logged = [];
  const original = console.error;
  console.error = (...args) => logged.push(args.map(String).join(" "));
  let result;
  try {
    result = await askWithTools(fake, callbackPlan(fake.baseUrl), { lookup }, tempDir(t));
  } finally {
    console.error = original;
  }

  assert.equal(result.text, "done");
  assert.ok(toolResultText(fake.requests[1]).includes("no user named ada"));
  assert.ok(logged.some((line) => line.includes("no user named ada")), logged.join("\n"));
});

function cyclicUser() {
  const user = { name: "ada" };
  user.self = user;
  return user;
}

// Results JSON cannot carry must still answer the model; the tool sets no timeout_secs,
// so a missing tool_result hangs the agent and the node:test timeout fails the test.
for (const [label, result, cause] of [
  ["a BigInt", () => ({ n: 10n }), /bigint/i],
  ["a cyclic object", cyclicUser, /cycl/i],
]) {
  test(`callback tool returning ${label} gives the model an error`, { skip, timeout: 20_000 }, async (t) => {
    const fake = await withFake(t);
    const lookup = async () => result();
    const logged = [];
    // t.mock restores console.error even when the test times out.
    t.mock.method(console, "error", (...args) => logged.push(args.map(String).join(" ")));

    const answer = await askWithTools(fake, callbackPlan(fake.baseUrl), { lookup }, tempDir(t));

    assert.equal(answer.text, "done");
    assert.equal(fake.requests.length, 2);
    assert.match(toolErrorText(fake.requests[1]), cause);
    assert.ok(logged.some((line) => line.includes("lookup")), logged.join("\n"));
  });
}

test("callback tool past its timeout gives the model a timeout", { skip }, async (t) => {
  const fake = await withFake(t);
  const timers = [];
  t.after(() => timers.forEach(clearTimeout));
  const lookup = () =>
    new Promise((resolve) => {
      timers.push(setTimeout(() => resolve("too late"), 10_000));
    });

  const started = Date.now();
  const result = await askWithTools(fake, callbackPlan(fake.baseUrl, { timeoutSecs: 1 }), { lookup }, tempDir(t));
  const elapsed = Date.now() - started;

  assert.equal(result.text, "done");
  const fedBack = toolResultText(fake.requests[1]);
  assert.match(fedBack, /timed? ?out/i);
  assert.ok(!fedBack.includes("too late"), fedBack);
  assert.ok(elapsed < 8_000, `the run waited ${elapsed} ms for a 1 s callback timeout`);
});

test("aborting an agent call while its callback tool is pending cancels the call", { skip, timeout: 20_000 }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ toolCalls: [{ name: "callback_lookup", input: { q: "ada" } }] });
  fake.reply({ text: "done" });
  let started;
  const lookupStarted = new Promise((resolve) => { started = resolve; });
  let timer;
  t.after(() => clearTimeout(timer));
  // The late answer unblocks an uncancelled agent, so a missing cancel fails instead of hanging.
  const lookup = () => {
    started();
    return new Promise((resolve) => { timer = setTimeout(() => resolve("too late"), 3_000); });
  };
  const events = [];
  let callError;

  const result = await run(
    () => callbackPlan(fake.baseUrl),
    async (ctx) => {
      const controller = new AbortController();
      const reply = ctx.agent.helper("Who is ada?", { signal: controller.signal });
      await lookupStarted;
      controller.abort();
      try {
        await reply;
      } catch (error) {
        callError = error;
      }
      return "returned";
    },
    { cwd: tempDir(t), workerEnv, tools: { lookup }, onEvent: ({ event }) => events.push(event) },
  );

  assert.equal(result.output, "returned");
  assert.ok(callError instanceof OrnoError, `expected an OrnoError, got ${callError}`);
  assert.equal(callError.kind, "cancelled");
  assert.equal(callError.node_id, "helper#1");
  const finished = events.find((event) => event.type === "node_finished" && event.node_id === "helper#1");
  assert.equal(finished?.ok, false);
  assert.equal(finished.failure?.kind, "cancelled");
});

test("beforeDispatch can abort an agent call before the lookup runs", { skip, timeout: 20_000 }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ toolCalls: [{ name: "callback_lookup", input: { q: "ada" } }] });
  fake.reply({ text: "done" });
  const lookups = [];

  const result = await run(
    () => callbackPlan(fake.baseUrl),
    async (ctx) => {
      await assert.rejects(ctx.agent.helper("Who is ada?"), (error) => {
        assert.ok(error instanceof OrnoError);
        assert.equal(error.kind, "executor_error");
        assert.equal(error.node_id, "helper#1");
        assert.match(error.message, /hook `before_dispatch` aborted the agent run: blocked/);
        return true;
      });
      return "caught hook abort";
    },
    {
      cwd: tempDir(t), workerEnv, signal: t.signal,
      tools: { lookup: (args) => { lookups.push(args); return "found Ada"; } },
      hooks: { beforeDispatch() { throw new orno.HookAbort("blocked"); } },
    },
  );

  assert.equal(result.output, "caught hook abort");
  assert.deepEqual(lookups, []);
  assert.equal(fake.requests.length, 1);
});

test("a hook abort with unpaired surrogates stays call-local", { skip, timeout: 20_000 }, async (t) => {
  const fake = await withFake(t);
  const reason = "blocked \ud800 é 😀 \udcff";
  const expected = "blocked \\ud800 é 😀 \\udcff";
  const result = await run(
    () => callbackPlan(fake.baseUrl),
    async (ctx) => {
      await assert.rejects(ctx.agent.helper("Who is ada?"), (error) => {
        assert.ok(error instanceof OrnoError);
        assert.equal(error.kind, "executor_error");
        assert.equal(error.node_id, "helper#1");
        assert.ok(error.message.endsWith(expected), error.message);
        return true;
      });
      return "caught hook abort";
    },
    {
      cwd: tempDir(t), workerEnv, signal: t.signal,
      tools: { lookup: () => assert.fail("no callback tool should run") },
      hooks: { beforeLlmCall() { throw new orno.HookAbort(reason); } },
    },
  );

  assert.equal(result.output, "caught hook abort");
  assert.equal(fake.requests.length, 0);
});

test("beforeLlmCall gates both root iterations around a callback tool", { skip, timeout: 20_000 }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ toolCalls: [{ name: "callback_lookup", input: { q: "ada" } }] });
  fake.reply({ text: "done" });
  const seen = [];

  const result = await run(
    () => callbackPlan(fake.baseUrl),
    async (ctx) => (await ctx.agent.helper("Who is ada?")).text,
    {
      cwd: tempDir(t), workerEnv, signal: t.signal,
      tools: { lookup: () => "found Ada" },
      hooks: {
        beforeLlmCall(context, kind) {
          seen.push({ context, kind, modelRequests: fake.requests.length });
        },
      },
    },
  );

  assert.equal(result.output, "done");
  assert.equal(fake.requests.length, 2);
  assert.deepEqual(seen, [0, 1].map((iteration) => ({
    context: { nodeId: "helper#1", agentName: "helper", depth: 0, iteration },
    kind: "turn", modelRequests: iteration,
  })));
});

test("cancelling a call during a pending beforeLlmCall skips the model request", { skip, timeout: 20_000 }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ text: "done" });
  let enterHook;
  const hookEntered = new Promise((resolve) => { enterHook = resolve; });
  const events = [];
  let callError;

  const result = await run(
    () => callbackPlan(fake.baseUrl),
    async (ctx) => {
      const controller = new AbortController();
      const reply = ctx.agent.helper("Who is ada?", { signal: controller.signal });
      const first = await Promise.race([
        hookEntered.then(() => "hook entered"),
        reply.then(() => "call resolved before hook", () => "call rejected before hook"),
      ]);
      if (first !== "hook entered") return first;
      controller.abort();
      try {
        await reply;
      } catch (error) {
        callError = error;
        return "caught cancellation";
      }
      return "call resolved after cancel";
    },
    {
      cwd: tempDir(t), workerEnv, signal: t.signal,
      tools: { lookup: () => "found Ada" },
      hooks: {
        beforeLlmCall() {
          enterHook();
          return new Promise(() => {});
        },
      },
      onEvent: ({ event }) => events.push(event),
    },
  );

  assert.equal(result.output, "caught cancellation");
  assert.ok(callError instanceof OrnoError);
  assert.equal(callError.kind, "cancelled");
  assert.equal(callError.node_id, "helper#1");
  assert.deepEqual(fake.requests, []);
  const finished = events.find((event) => event.type === "node_finished" && event.node_id === "helper#1");
  assert.equal(finished?.ok, false);
  assert.equal(finished.failure?.kind, "cancelled");
});

// Answers `ready`, records a `start` frame if one arrives, then exits.
function stubWorker(dir) {
  const path = join(dir, "orno");
  const startFile = join(dir, "start.json");
  writeFileSync(path, [
    `#!${process.execPath}`,
    "const fs = require('node:fs');",
    "process.stdout.write(JSON.stringify({ type: 'ready', run_id: 'run_stub', version: '0.0.0', protocol: 1 }) + '\\n');",
    "let input = '';",
    "process.stdin.on('data', (chunk) => {",
    "  input += chunk;",
    `  if (input.includes('\\n')) { fs.writeFileSync(${JSON.stringify(startFile)}, input); process.exit(0); }`,
    "});",
  ].join("\n"), { mode: 0o700 });
  return { path, startFile };
}

const unusedLookup = () => assert.fail("a mismatched tool set must not call any handler");

for (const [label, declared, tools, named] of [
  ["a missing handler", true, undefined, ["lookup"]],
  ["a renamed handler", true, { search: unusedLookup }, ["lookup", "search"]],
  ["an extra handler", true, { lookup: unusedLookup, search: unusedLookup }, ["search"]],
  ["a handler with no declared tools", false, { lookup: unusedLookup }, ["lookup"]],
]) {
  test(`callback tools with ${label} throw before start`, { skip: process.platform === "win32" }, async (t) => {
    const { path, startFile } = stubWorker(tempDir(t));
    const plan = callbackPlan("http://127.0.0.1:9/v1");
    if (!declared) {
      delete plan.callback_tools;
      plan.agents.helper.allowed_tools = [];
    }
    const oldBinary = process.env.ORNO_BINARY;
    process.env.ORNO_BINARY = path;
    try {
      await assert.rejects(
        run(
          () => plan,
          () => assert.fail("a mismatched tool set must not start the run callback"),
          { tools },
        ),
        (error) => {
          // The SDK's own check, not a worker refusal surfacing as OrnoError.
          assert.ok(error instanceof Error && !(error instanceof OrnoError), `${error.name}: ${error.message}`);
          for (const name of named) assert.ok(error.message.includes(name), error.message);
          return true;
        },
      );
    } finally {
      if (oldBinary === undefined) delete process.env.ORNO_BINARY;
      else process.env.ORNO_BINARY = oldBinary;
    }
    assert.equal(existsSync(startFile), false, "the start frame was sent before the tool check");
  });
}

test("callback tools receive frozen agent context while single-argument handlers still work", async () => {
  const previous = process.env.ORNO_BINARY;
  process.env.ORNO_BINARY = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
  const plan = () => ({
    budget: { max_agent_calls: 1, timeout_secs: 30 }, agents: { callback: {} }, callback_tools: { lookup: {} },
  });
  try {
    const inspect = await run(plan, async (ctx) => (await ctx.agent.callback("who?")).text, {
      tools: {
        lookup(args, context) {
          assert.deepEqual(context, { agentNodeId: "callback#1" });
          assert.ok(Object.isFrozen(context));
          return args.name;
        },
      },
    });
    assert.equal(inspect.output, "Ada");
    const oneArg = await run(plan, async (ctx) => (await ctx.agent.callback("who?")).text, {
      tools: { lookup: (args) => args.name },
    });
    assert.equal(oneArg.output, "Ada");

    let reject;
    const pending = new Promise((_, fail) => { reject = fail; });
    let entered;
    const started = new Promise((resolve) => { entered = resolve; });
    const result = await run(plan, async (ctx) => {
      const call = ctx.agent.callback("who?");
      return Promise.race([started.then(() => "entered"), call.then(() => "early reply", () => "early failure")]);
    }, { tools: { lookup: () => { entered(); return pending; } } });
    assert.equal(result.output, "entered");
    reject(new Error("callback rejected after retirement"));
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    if (previous === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = previous;
  }
});
