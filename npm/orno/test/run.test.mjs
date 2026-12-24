import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { after, describe, test } from "node:test";
import { createRunContext } from "../dist/context.js";
import * as orno from "../dist/index.js";
import { EngineProcess } from "../dist/process.js";
import { readFrame } from "../dist/protocol.js";
import { FakeLlm } from "../dist/testing.js";

const { secret } = orno;

const eventSchema = JSON.parse(readFileSync(new URL("../../../schemas/events.schema.json", import.meta.url), "utf8"));
const eventVariants = new Map(eventSchema.$defs.Event.oneOf.map((variant) => [variant.properties.type.const, variant]));
const emittedTypes = new Set();

// Every event the mock emits must have a generated type and match the schema's keys.
function checkEvent({ event }) {
  assert.ok(orno.EVENT_TYPES.includes(event.type), `no generated type for ${event.type}`);
  assert.ok(orno.isEvent(event, event.type));
  const variant = eventVariants.get(event.type);
  for (const key of variant.required) assert.ok(Object.hasOwn(event, key), `${event.type} lacks ${key}`);
  for (const key of Object.keys(event)) assert.ok(key in variant.properties, `${event.type} has no ${key}`);
  emittedTypes.add(event.type);
}

function run(plan, callback, options = {}) {
  return orno.run(plan, callback, {
    ...options,
    onEvent: (event) => {
      checkEvent(event);
      options.onEvent?.(event);
    },
  });
}

const binary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
const oldBinary = process.env.ORNO_BINARY;
process.env.ORNO_BINARY = binary;
after(() => {
  assert.deepEqual([...emittedTypes].sort(), ["run_finished", "run_started"]);
  if (oldBinary === undefined) delete process.env.ORNO_BINARY;
  else process.env.ORNO_BINARY = oldBinary;
});

const budget = { max_agent_calls: 1, timeout_secs: 30 };
const command = { argv: ["echo"] };

// Whether the message states some number of seconds within [low, high].
function namesTotalDeadline(message, low, high) {
  return (message.match(/\d+(?:\.\d+)?/g) ?? []).map(Number).some((n) => n >= low && n <= high);
}

test("runs closures with typed context semantics and correlates out-of-order calls", async () => {
  const captured = "hello";
  const events = [];
  const result = await run(
    (ctx) => {
      assert.equal(ctx.run.id, "run_sdk_test");
      assert.equal(ctx.env.WORD, captured);
      return { budget, commands: { greet: command } };
    },
    async (ctx) => {
      assert.equal(ctx.run.id, "run_sdk_test");
      assert.equal(ctx.env.WORD, captured);
      const [first, second] = await Promise.all([
        ctx.cmd.greet([captured], { phase: "greet", label: "first" }),
        ctx.cmd.greet(["world"], { phase: "greet", label: "second" }),
      ]);
      return [first.stdout, second.stdout];
    },
    { env: { WORD: captured }, onEvent: (event) => events.push(event) },
  );
  assert.deepEqual(result.output, ["hello:greet:first", "world:greet:second"]);
  assert.equal(result.runId, "run_sdk_test");
  assert.equal(events[0].event.type, "run_started");
});

test("returns the callback value while events carry redacted output", async () => {
  const events = [];
  const { output } = await run(() => ({ budget }), () => "local", {
    onEvent: ({ event }) => events.push(event),
  });
  assert.equal(output, "local");
  assert.equal(events.find((event) => event.type === "run_finished").output, "redacted");
});

test("the run result carries the usage run_finished reports", async () => {
  const events = [];
  const result = await run(() => ({ budget }), () => "local", {
    onEvent: ({ event }) => events.push(event),
  });
  const finished = events.find((event) => event.type === "run_finished");
  assert.deepEqual(result.usage, finished.usage);
});

// Drives the mock engine with a chosen run_finished event; bypasses checkEvent, which
// would reject the malformed events these tests send on purpose.
describe("run_finished protocol", () => {
  const validUsage = { input_tokens: 16, output_tokens: 7, total_tokens: 23 };
  const invalidUsages = [
    ["absent", "absent"],
    ["null", "null"],
    ["a negative total", JSON.stringify({ ...validUsage, total_tokens: -1 })],
    ["a fractional input", JSON.stringify({ ...validUsage, input_tokens: 1.5 })],
    ["a negative cache count", JSON.stringify({ ...validUsage, cache_read_tokens: -2 })],
    ["a string cache count", JSON.stringify({ ...validUsage, cache_read_tokens: "2" })],
    ["a boolean cache count", JSON.stringify({ ...validUsage, cache_write_tokens: true })],
    ["a string cost", JSON.stringify({ ...validUsage, cost_usd: "0.1" })],
    ["a negative cost", JSON.stringify({ ...validUsage, cost_usd: -0.5 })],
  ];

  function runWith(settings, onEvent) {
    const events = [];
    const outcome = orno.run(() => ({ budget }), () => "done", {
      workerEnv: { ...process.env, ...settings },
      onEvent: (envelope) => {
        events.push(envelope.event.type);
        onEvent?.(envelope);
      },
    });
    return { outcome, events };
  }

  test("run result usage is isolated from event callback mutation", async () => {
    const zeroUsage = { input_tokens: 0, output_tokens: 0, total_tokens: 0 };
    let finished;
    const { outcome } = runWith({ ORNO_TEST_RUN_USAGE: JSON.stringify(zeroUsage) }, (envelope) => {
      if (envelope.event.type !== "run_finished") return;
      finished = envelope;
      Object.assign(envelope.event.usage, { input_tokens: 42, output_tokens: 42, total_tokens: 42 });
    });
    const result = await outcome;

    assert.ok(finished);
    assert.deepEqual(finished.event.usage, { input_tokens: 42, output_tokens: 42, total_tokens: 42 });
    assert.deepEqual(result.usage, zeroUsage);
    finished.event.usage.total_tokens = 84;
    assert.deepEqual(result.usage, zeroUsage);
  });

  for (const [mode, kind] of [["ok", "protocol"], ["failed", "budget_exceeded"]]) {
    test(`onEvent cannot repair invalid usage on a run in ${mode} mode`, async () => {
      const originalTotals = [];
      const { outcome } = runWith({
        ORNO_TEST_RUN_FINISHED: mode,
        ORNO_TEST_RUN_USAGE: JSON.stringify({ ...validUsage, total_tokens: -1 }),
      }, ({ event }) => {
        if (event.type !== "run_finished") return;
        originalTotals.push(event.usage.total_tokens);
        event.usage.total_tokens = 23;
      });

      await assert.rejects(outcome, (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, kind);
        assert.match(error.message, /usage/);
        if (mode === "failed") {
          assert.deepEqual(error.details, { kind: "budget_exceeded", budget_kind: "tokens" });
        }
        return true;
      });
      assert.deepEqual(originalTotals, [-1]);
    });
  }

  test("a run without run_finished is a protocol error, not a warning", async () => {
    const warnings = [];
    const collect = (warning) => warnings.push(warning);
    process.on("warning", collect);
    try {
      const { outcome } = runWith({ ORNO_TEST_RUN_FINISHED: "omit" });
      await assert.rejects(outcome, (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.equal(error.details.kind, "protocol");
        assert.match(error.message, /run_finished/);
        return true;
      });
      await new Promise((resolve) => setImmediate(resolve));
    } finally {
      process.off("warning", collect);
    }
    assert.deepEqual(warnings.filter((warning) => warning.code === "ORNO_NO_RUN_USAGE"), []);
  });

  for (const [label, usage] of invalidUsages) {
    test(`${label} usage on a good run is a protocol error after onEvent sees it`, async () => {
      const { outcome, events } = runWith({ ORNO_TEST_RUN_USAGE: usage });
      await assert.rejects(outcome, (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.equal(error.details.kind, "protocol");
        assert.equal(error.details.spend, undefined);
        assert.match(error.message, /usage/);
        return true;
      });
      assert.ok(events.includes("run_finished"), `onEvent saw ${events.join(", ")}`);
    });
  }

  for (const [label, usage] of [invalidUsages[0], invalidUsages[2], invalidUsages[7]]) {
    test(`${label} usage on a failed run keeps the failure kind`, async () => {
      const { outcome, events } = runWith({ ORNO_TEST_RUN_FINISHED: "failed", ORNO_TEST_RUN_USAGE: usage });
      await assert.rejects(outcome, (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "budget_exceeded");
        assert.deepEqual(error.details, { kind: "budget_exceeded", budget_kind: "tokens" });
        assert.match(error.message, /usage/);
        return true;
      });
      assert.ok(events.includes("run_finished"), `onEvent saw ${events.join(", ")}`);
    });
  }

  for (const [label, usage] of [
    ["cache counts and cost", { ...validUsage, cache_read_tokens: 2, cache_write_tokens: 3, cost_usd: 0.0125 }],
    ["null optional fields", { ...validUsage, cache_read_tokens: null, cache_write_tokens: null, cost_usd: null }],
    ["zero optional fields", { ...validUsage, cache_read_tokens: 0, cost_usd: 0 }],
  ]) {
    test(`usage with ${label} reaches the run result unchanged`, async () => {
      const result = await runWith({ ORNO_TEST_RUN_USAGE: JSON.stringify(usage) }).outcome;
      assert.equal(result.output, "done");
      assert.deepEqual(result.usage, usage);
    });
  }
});

test("preserves null and void outputs", async () => {
  assert.equal((await run(() => ({ budget }), () => null)).output, null);
  assert.equal((await run(() => ({ budget }), () => {})).output, undefined);
});

test("reports callback exceptions and setup diagnostics", async () => {
  await assert.rejects(run(() => ({ budget }), () => { throw new Error("callback failed"); }), /callback failed/);
  await assert.rejects(
    run(() => ({ budget: { ...budget, timeout_secs: 0 } }), () => assert.fail("callback started")),
    /invalid timeout/,
  );
});

test("workerEnv replaces inherited variables without changing pipeline env", async () => {
  const inherited = process.env.ORNO_TEST_INHERITED;
  process.env.ORNO_TEST_INHERITED = "parent only";
  const plan = () => ({ budget, commands: { worker_environment: command } });
  const inspect = async (ctx) => {
    const result = await ctx.cmd.worker_environment();
    return { pipeline: ctx.env.PIPELINE ?? null, worker: JSON.parse(result.stdout) };
  };
  try {
    const inheritedRun = await run(plan, inspect);
    assert.equal(inheritedRun.output.worker.inherited, "parent only");
    const isolatedRun = await run(plan, inspect, {
      env: { PIPELINE: "pipeline only" },
      workerEnv: { PATH: process.env.PATH ?? "", ORNO_TEST_ALLOWED: "worker only" },
    });
    assert.deepEqual(isolatedRun.output, {
      pipeline: "pipeline only",
      worker: { inherited: null, allowed: "worker only", pipeline: null, override: null, coverage: null },
    });
    assert.equal(process.env.ORNO_TEST_INHERITED, "parent only");
  } finally {
    if (inherited === undefined) delete process.env.ORNO_TEST_INHERITED;
    else process.env.ORNO_TEST_INHERITED = inherited;
  }
});

test("an empty workerEnv clears the environment", { skip: process.platform === "win32" }, async () => {
  const temp = mkdtempSync(join(tmpdir(), "orno-worker-env-"));
  const isolatedBinary = join(temp, "mock-engine.mjs");
  // An absolute interpreter lets the fixture run without PATH.
  writeFileSync(isolatedBinary, readFileSync(binary, "utf8").replace(/^#![^\n]*/, `#!${process.execPath}`), {
    mode: 0o700,
  });
  const previousBinary = process.env.ORNO_BINARY;
  const previousCoverage = process.env.NODE_V8_COVERAGE;
  process.env.ORNO_BINARY = isolatedBinary;
  process.env.NODE_V8_COVERAGE = join(temp, "coverage");
  try {
    const result = await run(
      () => ({ budget, commands: { worker_environment: command } }),
      async (ctx) => JSON.parse((await ctx.cmd.worker_environment()).stdout),
      { workerEnv: {} },
    );
    assert.deepEqual(result.output, {
      inherited: null, allowed: null, pipeline: null, override: null, coverage: null,
    });
  } finally {
    if (previousBinary === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = previousBinary;
    if (previousCoverage === undefined) delete process.env.NODE_V8_COVERAGE;
    else process.env.NODE_V8_COVERAGE = previousCoverage;
    rmSync(temp, { recursive: true, force: true });
  }
});

test("a failed run preserves the terminal message and structured error", async () => {
  await assert.rejects(run(() => ({ budget: { ...budget, timeout_secs: 1 } }), () => {}), (error) => {
    assert.ok(error instanceof orno.OrnoError);
    assert.equal(error.message, "the run budget was exceeded (wall_clock)");
    assert.equal(error.kind, "budget_exceeded");
    assert.deepEqual(error.details, {
      kind: "budget_exceeded", budget_kind: "wall_clock",
      spend: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
    });
    return true;
  });
});

test("an early failure keeps both the startup diagnostics and typed error", async () => {
  await assert.rejects(run(
    () => ({ budget: { ...budget, timeout_secs: 2 } }),
    () => assert.fail("callback started"),
  ), (error) => {
    assert.ok(error instanceof orno.OrnoError);
    assert.match(error.message, /could not open test MCP server/);
    assert.equal(error.kind, "mcp_server_failed");
    assert.deepEqual(error.details, {
      kind: "mcp_server_failed", server: "fixture", reason: "handshake failed",
      spend: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
    });
    return true;
  });
});

test("rejects asynchronous plan callbacks and non-JSON outputs", async () => {
  await assert.rejects(run(async () => ({ budget }), () => {}), /plan.*synchronous/);
  await assert.rejects(run(async () => { throw new Error("failed plan"); }, () => {}), /plan.*synchronous/);
  await assert.rejects(run(() => ({ budget }), () => ({ value: NaN })), /finite/);
});

test("rejected host calls have their structured failure", async () => {
  const result = await run(
    () => ({ budget, commands: { denied: command } }),
    async (ctx) => {
      await assert.rejects(ctx.cmd.denied(), (error) => {
        assert.ok(error instanceof orno.OrnoError);
        assert.equal(error.name, "OrnoError");
        assert.equal(error.kind, "tool_denied");
        assert.equal(error.tool_name, "Read");
        assert.equal(error.details.tool_name, "Read");
        assert.equal(error.reason_code, "outside_roots");
        assert.equal(error.node_id, "denied#1");
        assert.equal(error.details.node_id, "denied#1");
        return true;
      });
      return true;
    },
  );
  assert.equal(result.output, true);
});

test("cancellation rejects the run while a host request is pending", async () => {
  const controller = new AbortController();
  await assert.rejects(
    run(
      () => ({ budget, commands: { never: command } }),
      async (ctx) => {
        const reply = ctx.cmd.never();
        controller.abort();
        await reply;
      },
      { signal: controller.signal },
    ),
    { name: "AbortError" },
  );
});

// The mock engine answers calls without echoing their payloads, so these drive the
// context directly and check what would be written to the engine.
describe("agent call payloads", () => {
  const notesTranscript = () => [
    { role: "user", content: "Read notes.txt" },
    {
      role: "tool_calls",
      calls: [{ call_id: "c1", fn_name: "Read", fn_arguments: { path: "notes.txt" } }],
    },
    { role: "tool_result", call_id: "c1", content: "ship on Friday" },
    { role: "assistant", content: "Ship on Friday." },
  ];

  function contextWithDispatch(result = {}) {
    const sent = [];
    const ctx = createRunContext(
      { env: {}, run: { id: "run_sdk_test" } },
      { budget, agents: { chat: {} } },
      async (call) => {
        sent.push(JSON.parse(JSON.stringify(call.payload)));
        return {
          text: "done",
          state: {},
          usage: { input_tokens: 3, output_tokens: 1 },
          finish_reason: "stop",
          ...result,
        };
      },
    );
    return { ctx, sent };
  }

  test("an agent call with history sends it to the engine", async () => {
    const { ctx, sent } = contextWithDispatch();
    await ctx.agent.chat("and then?", { history: notesTranscript() });
    assert.deepEqual(sent[0].history, notesTranscript());
    assert.equal(sent[0].prompt, "and then?");
  });

  test("an agent call without history sends no history key", async () => {
    const { ctx, sent } = contextWithDispatch();
    await ctx.agent.chat("hello", { phase: "greet" });
    assert.equal(Object.hasOwn(sent[0], "history"), false);
    assert.equal(sent[0].prompt, "hello");
  });

  test("an empty history is still sent", async () => {
    const { ctx, sent } = contextWithDispatch();
    await ctx.agent.chat("hello", { history: [] });
    assert.deepEqual(sent[0].history, []);
  });

  test("the result exposes the engine's transcript unchanged", async () => {
    const { ctx } = contextWithDispatch({ transcript: notesTranscript() });
    const result = await ctx.agent.chat("Read notes.txt");
    assert.deepEqual(result.transcript, notesTranscript());
  });

  test("raw provider blocks survive the transcript and go back as history", async () => {
    const raw = (type) => [{ provider: "anthropic", model: "claude-sonnet-4-5", data: { type, id: "srvtoolu_01" } }];
    const rawTranscript = () => [
      { role: "user", content: "When do we ship?" },
      { ...notesTranscript()[1], raw: raw("server_tool_use") },
      notesTranscript()[2],
      { role: "assistant", content: "Friday.", raw: raw("web_search_tool_result") },
    ];
    const { ctx, sent } = contextWithDispatch({ transcript: rawTranscript() });
    const first = await ctx.agent.chat("When do we ship?");
    assert.deepEqual(first.transcript, rawTranscript());
    await ctx.agent.chat("", { history: first.transcript });
    assert.deepEqual(sent[1].history, rawTranscript());
  });
});

describe("a hung worker", { concurrency: true, skip: process.platform === "win32" }, () => {
  // `timeout_secs: 3` puts the mock into hang mode; `env` can override it.
  const hangingRun = async (callback, options, { env = {}, timeoutSecs = 3 } = {}) => {
    const temp = mkdtempSync(join(tmpdir(), "orno-hung-"));
    const pidFile = join(temp, "worker.pid");
    try {
      const outcome = await run(
        () => ({ budget: { ...budget, timeout_secs: timeoutSecs }, commands: { never: command } }),
        callback,
        { ...options, workerEnv: { ...process.env, ...env, ORNO_TEST_PID_FILE: pidFile } },
      ).then(() => assert.fail("the hung run resolved"), (error) => error);
      return { error: outcome, pid: Number(readFileSync(pidFile, "utf8")) };
    } finally {
      rmSync(temp, { recursive: true, force: true });
    }
  };
  const assertGone = (pid) => {
    assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
  };

  test("times out with worker_timeout, aborts pending calls, and kills the worker", async () => {
    let callError;
    const started = Date.now();
    // A slow handshake makes the total since spawn differ from the run timer.
    const { error, pid } = await hangingRun(async (ctx) => {
      try {
        await ctx.cmd.never();
      } catch (caught) {
        callError = caught;
        throw caught;
      }
    }, { timeoutSecs: 0.5 }, { env: { ORNO_TEST_HANG: "1", ORNO_TEST_READY_DELAY_MS: "1000" }, timeoutSecs: 30 });
    assert.ok(error instanceof orno.OrnoError);
    assert.equal(error.kind, "worker_timeout");
    const { elapsed_secs: elapsed, ...details } = error.details;
    assert.deepEqual(details, {
      kind: "worker_timeout", phase: "run", timeout_secs: 0.5, budget_secs: 30, margin_secs: 60,
    });
    assert.ok(elapsed >= 1.4 && elapsed < 10, `elapsed_secs ${elapsed}`);
    assert.ok(namesTotalDeadline(error.message, 1.4, 10), error.message);
    assert.equal(callError.name, "AbortError");
    assert.equal(callError.cause, error);
    // 0.5 s timeout, 10 s stdin grace, 3 s SIGTERM grace, then SIGKILL.
    assert.ok(Date.now() - started < 20_000);
    assertGone(pid);
  });

  test("abort kills a worker that ignores SIGTERM", async () => {
    const controller = new AbortController();
    let callError;
    const { error, pid } = await hangingRun(async (ctx) => {
      const reply = ctx.cmd.never();
      controller.abort();
      try {
        await reply;
      } catch (caught) {
        callError = caught;
      }
    }, { signal: controller.signal });
    assert.equal(error.name, "AbortError");
    assert.equal(callError.name, "AbortError");
    assertGone(pid);
  });

  // The handshake timer is a fixed 30 s with no test hook, so this waits it out.
  test("a worker that never opens the session times out in the handshake phase", async () => {
    const { error, pid } = await hangingRun(
      () => assert.fail("the silent worker never starts the callback"),
      {},
      { env: { ORNO_TEST_SILENT: "1" } },
    );
    assert.ok(error instanceof orno.OrnoError);
    assert.equal(error.kind, "worker_timeout");
    const { elapsed_secs: elapsed, ...details } = error.details;
    assert.deepEqual(details, { kind: "worker_timeout", phase: "handshake", timeout_secs: 30 });
    assert.ok(elapsed >= 29.5 && elapsed < 45, `elapsed_secs ${elapsed}`);
    assert.ok(namesTotalDeadline(error.message, 30, 30), error.message);
    assertGone(pid);
  });
});

test("rejects an invalid timeoutSecs", async () => {
  await assert.rejects(run(() => ({ budget }), () => {}, { timeoutSecs: 0 }), RangeError);
});

test("calls pending when the run ends reject with AbortError", async () => {
  let callError;
  await run(
    () => ({ budget, commands: { never: command } }),
    (ctx) => {
      ctx.cmd.never().catch((error) => { callError = error; });
      return "done";
    },
  );
  assert.equal(callError?.name, "AbortError");
});

test("secret creates a reference without reading its value", () => {
  assert.deepEqual(secret("TOKEN", { prefix: "Bearer " }), { $secret: "TOKEN", prefix: "Bearer " });
});

test("the bin shim forwards command-line arguments", () => {
  const shim = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
  const child = spawnSync(process.execPath, [shim, "--version"], { encoding: "utf8" });
  assert.equal(child.status, 0, child.stderr);
  assert.equal(child.stdout, "orno 2.1.0\n");
});

test("a terminal interrupt reaches the engine once", { skip: process.platform === "win32" }, async () => {
  const shim = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
  const child = spawn(process.execPath, [shim, "--signal-probe"], {
    detached: true,
    stdio: ["ignore", "pipe", "inherit"],
  });
  const closed = once(child, "close");
  const lines = createInterface({ input: child.stdout });
  try {
    const [message] = await once(lines, "line");
    assert.match(message, /^group: \d+$/);
    assert.notEqual(Number(message.slice(7)), child.pid);
    const interrupts = once(lines, "line");
    process.kill(-child.pid, "SIGINT");
    const [signalMessage] = await interrupts;
    assert.equal(signalMessage, "interrupts: 1");
    const [code] = await closed;
    assert.equal(code, 130);
  } finally {
    if (child.exitCode === null) child.kill("SIGTERM");
    lines.close();
    await closed;
  }
});

async function sentStartFrame(options) {
  const { output } = await run(
    () => ({ budget, commands: { start_frame: command } }),
    async (ctx) => JSON.parse((await ctx.cmd.start_frame()).stdout),
    options,
  );
  return output;
}

async function withBinary(path, body) {
  const previous = process.env.ORNO_BINARY;
  process.env.ORNO_BINARY = path;
  try {
    return await body();
  } finally {
    if (previous === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = previous;
  }
}

describe("run options", () => {
  test("run options are forwarded in the start frame", async () => {
    const frame = await sentStartFrame({ maxParallel: 2, excerptBytes: 8192, maxNodeOutputBytes: 1_000_000 });
    assert.equal(frame.max_parallel, 2);
    assert.equal(frame.excerpt_bytes, 8192);
    assert.equal(frame.max_node_output_bytes, 1_000_000);
  });

  test("secrets are sent as a name to value map", async () => {
    const frame = await sentStartFrame({ secrets: { API_TOKEN: "value" } });
    assert.deepEqual(frame.secrets, { API_TOKEN: "value" });
  });

  for (const [label, secrets, named] of [
    ["an empty name", { "": "canary-empty" }, /empty/i],
    ["a name containing =", { "API=TOKEN": "canary-equals" }, /API=TOKEN/],
    ["a non-string value", { API_TOKEN: 271828182845 }, /API_TOKEN/],
    ["a names list", ["API_TOKEN"], /secrets/],
    ["a plain string", "API_TOKEN", /secrets/],
  ]) {
    test(`secrets with ${label} are rejected at entry`, async () => {
      await assert.rejects(
        orno.run(() => ({ budget }), () => assert.fail("callback started"), { secrets }),
        (error) => {
          assert.ok(error instanceof TypeError, `${error}`);
          assert.match(error.message, named);
          for (const value of ["canary-empty", "canary-equals", "271828182845"]) {
            assert.ok(!error.message.includes(value), error.message);
          }
          return true;
        },
      );
    });
  }
});

for (const [wire, message] of [
  ["2", /unsupported/], ['"1"', /valid SDK protocol/],
  ["absent", /valid SDK protocol/], ["eof", /without a ready frame/],
]) {
  test(`rejects ready protocol fixture ${wire} before invoking either callback`, async () => {
    await assert.rejects(orno.run(
      () => assert.fail("plan started"), () => assert.fail("callback started"),
      { workerEnv: { ...process.env, ORNO_TEST_PROTOCOL: wire } },
    ), { name: "OrnoError", kind: "protocol", message });
  });
}

test("drains a large remaining stdout write after the terminal frame", { timeout: 5000 }, async () => {
  const result = await run(() => ({ budget }), () => "done", {
    workerEnv: { ...process.env, ORNO_TEST_DRAIN: "1" },
  });
  assert.equal(result.output, "done");
});

test("termination signals the worker group even after its leader exits", {
  timeout: 5000, skip: process.platform === "win32",
}, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), "orno-group-"));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const signalFile = join(temp, "signal");
  const engine = new EngineProcess(undefined, { ...process.env, ORNO_TEST_GROUP_SIGNAL: signalFile });
  try {
    for await (const line of engine.lines) {
      const frame = JSON.parse(line);
      if (frame.type === "started") break;
      assert.equal(frame.type, "ready");
      engine.send({ type: "start", plan: { budget }, env: {}, secrets: {} });
    }
    assert.deepEqual(await engine.terminate(100), { code: 0, signal: null });
    assert.equal(readFileSync(signalFile, "utf8"), "SIGTERM");
  } finally {
    await engine.terminate(100);
  }
});

test("worker stderr and exit status win over a broken pipe writing the callback result", async () => {
  await assert.rejects(orno.run(() => ({ budget }), () => "x".repeat(4 * 1024 * 1024), {
    workerEnv: { ...process.env, ORNO_TEST_BROKEN_PIPE: "1" },
  }), (error) => {
    assert.ok(error instanceof orno.OrnoError);
    assert.equal(error.details.kind, "worker");
    assert.equal(error.details.exit_code, 7);
    assert.match(error.message, /worker reported its diagnostic/);
    assert.equal(error.cause?.code, "EPIPE");
    return true;
  });
});

test("pre-aborted runs preserve AbortError without starting a worker", async () => {
  await assert.rejects(orno.run(() => assert.fail("plan started"), () => assert.fail("callback started"), {
    signal: AbortSignal.abort(), workerEnv: "invalid",
  }), { name: "AbortError" });
});

test("abort retires a run callback that rejects after shutdown", { timeout: 5000 }, async () => {
  const controller = new AbortController();
  let rejectCallback;
  const pending = new Promise((_, reject) => { rejectCallback = reject; });
  await assert.rejects(run(() => ({ budget }), () => {
    controller.abort();
    return pending;
  }, { signal: controller.signal }), { name: "AbortError" });
  rejectCallback(new Error("late run callback rejection"));
  await new Promise((resolve) => setImmediate(resolve));
});

test("validates environment maps before starting a worker", async () => {
  for (const key of ["env", "workerEnv"]) {
    for (const value of [null, [], new Map(), { "": "x" }, { "A=B": "x" }, { "A\0B": "x" }, { TOKEN: 6 }, { [Symbol("env")]: "x" }]) {
      await assert.rejects(orno.run(() => assert.fail("plan started"), () => {}, { [key]: value }), {
        name: "TypeError", message: new RegExp(key),
      });
    }
  }
});

test("invalid call options reject locally without writing call frames", async (t) => {
  const temp = mkdtempSync(join(tmpdir(), "orno-invalid-call-"));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const frameLog = join(temp, "frames");
  const cycle = {};
  cycle.self = cycle;
  await run(() => ({ budget, agents: { echo: {} }, commands: { never: command } }), async (ctx) => {
    for (const timeout_secs of [0, -1, 1.5, "2", null, Infinity, 2 ** 53]) {
      await assert.rejects(ctx.agent.echo("hello", { timeout_secs }), { name: "RangeError", message: /timeout_secs/ });
      await assert.rejects(ctx.cmd.never([], { timeout_secs }), { name: "RangeError", message: /timeout_secs/ });
    }
    for (const input of [NaN, { invalid: 10n }, { f() {} }, Symbol(), { toJSON: () => undefined }, cycle]) {
      await assert.rejects(ctx.agent.echo("hello", { input }), TypeError);
    }
    for (const env of [[], null, { "A=B": "x" }, { X: true }]) {
      await assert.rejects(ctx.cmd.never([], { env }), TypeError);
    }
    assert.equal((await ctx.agent.echo("hello", { timeout_secs: 2, input: { x: 1 } })).text, "echo");
  }, { workerEnv: { ...process.env, ORNO_TEST_FRAME_LOG: frameLog } });
  const calls = readFileSync(frameLog, "utf8").trim().split("\n").map(JSON.parse).filter((frame) => frame.type === "call");
  assert.equal(calls.length, 1);
  assert.deepEqual(calls[0].payload, { prompt: "hello", input: { x: 1 }, timeout_secs: 2 });
});

test("unknown worker failure kinds keep their original kind and unknown fields", async () => {
  await run(() => ({ budget, commands: { future_failure: command } }), async (ctx) => {
    await assert.rejects(ctx.cmd.future_failure(), (error) => {
      assert.ok(error instanceof orno.OrnoError);
      assert.equal(error.kind, "future_kind");
      assert.equal(error.node_id, undefined);
      assert.deepEqual(error.details, {
        kind: "unknown", worker_kind: "future_kind", message: "future failure", data: 7,
      });
      return true;
    });
  });
});

test("workerInfo wraps spawn and version protocol failures", async (t) => {
  const path = join(tmpdir(), `orno-absent-${process.pid}`);
  await assert.rejects(withBinary(path, () => orno.workerInfo()), { name: "OrnoError", kind: "worker" });
  const temp = mkdtempSync(join(tmpdir(), "orno-invalid-version-"));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const fake = join(temp, "orno");
  if (process.platform === "win32") return;
  writeFileSync(fake, "#!/bin/sh\nprintf 'invalid worker version\\n'\n", { mode: 0o700 });
  await assert.rejects(withBinary(fake, () => orno.workerInfo()), { name: "OrnoError", kind: "protocol" });
});

describe("callback and onEvent failures", () => {
  test("a callback exception becomes the cause and reports a stack tail", async () => {
    class BadInput extends Error {}
    let thrown;
    function explode() {
      thrown = new BadInput("bad input\n" + "message continuation\n".repeat(12) + "last message line");
      throw thrown;
    }
    await assert.rejects(run(() => ({ budget }), explode), (error) => {
      assert.ok(error instanceof orno.OrnoError);
      assert.equal(error.kind, "exception");
      assert.equal(error.cause, thrown);
      assert.match(error.stack_tail, /at explode/);
      assert.doesNotMatch(error.stack_tail, /message continuation|last message line/);
      return true;
    });
  });

  const throwingOnEvent = ({ event }) => {
    throw new Error(`cannot handle ${event.type}`);
  };

  test("a throwing onEvent does not stop the run", async () => {
    const { output } = await run(() => ({ budget }), () => ({ done: true }), { onEvent: throwingOnEvent });
    assert.deepEqual(output, { done: true });
  });

  test("onEventError raise aborts the run", async () => {
    await assert.rejects(
      run(() => ({ budget }), () => ({ done: true }), { onEvent: throwingOnEvent, onEventError: "raise" }),
      (error) => /cannot handle/.test(`${error.message} ${error.cause?.message ?? ""}`),
    );
  });

  test("an async onEvent is rejected at entry", async () => {
    await assert.rejects(
      orno.run(() => ({ budget }), () => assert.fail("callback started"), { onEvent: async () => {} }),
      TypeError,
    );
  });

  test("an unknown onEventError value is rejected at entry", async () => {
    await assert.rejects(
      orno.run(() => ({ budget }), () => assert.fail("callback started"), { onEventError: "ignore" }),
      { name: "TypeError", message: /onEventError/ },
    );
  });
});

describe("unknown call names", () => {
  const ctx = createRunContext(
    { env: {}, run: { id: "run_sdk_test" } },
    { budget, agents: { a: {}, b: {} }, commands: { build: command, test: command } },
    async () => assert.fail("an unknown name dispatched a call"),
  );

  test("an unknown agent lists the declared agents", () => {
    assert.throws(() => ctx.agent.x("hello"), {
      name: "TypeError", message: "unknown agent 'x'; declared: a, b",
    });
  });

  test("an unknown command lists the declared commands", () => {
    assert.throws(() => ctx.cmd.deploy(), {
      name: "TypeError", message: "unknown command 'deploy'; declared: build, test",
    });
  });

  test("declared names stay enumerable", () => {
    assert.deepEqual(Object.keys(ctx.agent), ["a", "b"]);
    assert.equal(typeof ctx.cmd.build, "function");
  });
});

describe("worker version", { skip: process.platform === "win32" }, () => {
  const packageVersion = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version;

  test("version is the package version", () => {
    assert.equal(orno.version, packageVersion);
  });

  const [major, minor, patch] = packageVersion.match(/^(\d+)\.(\d+)\.(\d+)/).slice(1).map(Number);

  // Answers `--version` with the given version; any other call leaves a marker file.
  async function withFakeWorker(workerVersion, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-info-"));
    const fake = join(temp, "orno");
    writeFileSync(fake, [
      `#!${process.execPath}`,
      "const fs = require('node:fs');",
      `if (process.argv[2] === '--version') { process.stdout.write('orno ${workerVersion}\\n'); process.exit(0); }`,
      "fs.writeFileSync(__filename + '.session', '');",
      "process.exit(3);",
    ].join("\n"), { mode: 0o700 });
    try {
      await body(await withBinary(fake, () => orno.workerInfo()), fake);
    } finally {
      rmSync(temp, { recursive: true, force: true });
    }
  }

  test("workerInfo reports an incompatible worker without starting a session", async () => {
    await withFakeWorker("9.9.0", (info, fake) => {
      assert.equal(info.path, fake);
      assert.equal(info.source, "env");
      assert.equal(info.version, "9.9.0");
      assert.equal(info.compatible, false);
      assert.equal(existsSync(`${fake}.session`), false);
    });
  });

  for (const [label, workerVersion, compatible] of [
    ["the package version", packageVersion, true],
    ["the same major.minor and another patch", `${major}.${minor}.${patch + 1}`, true],
    ["another minor", `${major}.${minor + 1}.${patch}`, false],
  ]) {
    test(`workerInfo with ${label} reports compatible ${compatible}`, async () => {
      await withFakeWorker(workerVersion, (info) => {
        assert.equal(info.version, workerVersion);
        assert.equal(info.compatible, compatible);
      });
    });
  }

  test("run warns when the worker's major.minor differs", async () => {
    const warnings = [];
    const collect = (warning) => warnings.push(warning.message);
    process.on("warning", collect);
    try {
      await run(() => ({ budget }), () => null);
      await run(() => ({ budget }), () => null, { workerEnv: { ...process.env, ORNO_TEST_READY_VERSION: "9.9.0" } });
      await new Promise((resolve) => setImmediate(resolve));
    } finally {
      process.off("warning", collect);
    }
    const versionWarnings = warnings.filter((message) => /version/i.test(message));
    assert.equal(versionWarnings.length, 1, warnings.join("\n"));
    assert.match(versionWarnings[0], /9\.9\.0/);
  });
});

// The real worker, when one is built: `ORNO_BINARY` from the caller or the repository's debug build.
const nativeBinary = [oldBinary, fileURLToPath(new URL("../../../target/debug/orno", import.meta.url))]
  .find((path) => path && path !== binary && existsSync(path));

test("a provider key from the secrets map authenticates without the worker environment", {
  skip: process.platform === "win32" || nativeBinary === undefined ? "needs a built orno binary on POSIX" : false,
}, async (t) => {
  const key = "sk-npm-secrets-map-fixture-0042";
  const authorizations = [];
  const server = createServer(async (request, response) => {
    for await (const chunk of request) void chunk;
    authorizations.push(request.headers.authorization ?? "");
    response.writeHead(200, { "Content-Type": "application/json" });
    response.end(JSON.stringify({
      id: "fixture", object: "chat.completion", model: "gpt-4o-mini",
      choices: [{ index: 0, message: { role: "assistant", content: "authenticated" }, finish_reason: "stop" }],
      usage: { prompt_tokens: 4, completion_tokens: 2, total_tokens: 6 },
    }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const temp = mkdtempSync(join(tmpdir(), "orno-secrets-"));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const events = [];
  const plan = () => ({
    budget: { max_agent_calls: 1, timeout_secs: 15 },
    agents: {
      review: {
        model: "gpt-4o-mini",
        provider: "openai",
        base_url: `http://127.0.0.1:${server.address().port}/v1`,
        policy: {
          max_iterations: 1, max_total_tokens: 1000, max_tool_calls: 0,
          max_subagent_depth: 0, allow_mutations: false, allow_network: false, max_parse_retries: 0,
        },
      },
    },
  });
  const { output } = await withBinary(nativeBinary, () => orno.run(
    plan,
    async (ctx) => (await ctx.agent.review("Say hello.")).text,
    { cwd: temp, workerEnv: {}, secrets: { OPENAI_API_KEY: key }, onEvent: (event) => events.push(event) },
  ));
  assert.equal(output, "authenticated");
  assert.deepEqual(authorizations, [`Bearer ${key}`]);
  assert.ok(!JSON.stringify(events).includes(key));
});

describe("spend and usage against the real worker with FakeLlm", {
  skip: process.platform === "win32" || nativeBinary === undefined ? "needs a built orno binary on POSIX" : false,
}, () => {
  // The fake needs no API key; keep any key in the developer's shell away from the worker.
  const workerEnv = { ...process.env };
  delete workerEnv.ANTHROPIC_API_KEY;

  function fakePlan(baseUrl, { maxTotalTokens = null, model = "claude-test" } = {}) {
    return {
      budget: { max_agent_calls: 1, timeout_secs: 30, max_total_tokens: maxTotalTokens },
      agents: {
        helper: {
          provider: "anthropic",
          model,
          base_url: baseUrl,
          policy: {
            max_iterations: 2, max_total_tokens: 10_000, max_tool_calls: 1,
            max_subagent_depth: 0, allow_network: false, allow_mutations: false, max_parse_retries: 0,
          },
        },
      },
    };
  }

  // Runs one `helper` call; `outcome` settles with the run, `seen` fills as it goes.
  async function runFake(t, reply, plan = fakePlan) {
    const fake = await FakeLlm.start();
    t.after(() => fake.close());
    const cwd = mkdtempSync(join(tmpdir(), "orno-spend-"));
    t.after(() => rmSync(cwd, { recursive: true, force: true }));
    fake.reply(reply);
    const seen = { results: [], callErrors: [], events: [] };
    const outcome = withBinary(nativeBinary, () => orno.run(
      () => plan(fake.baseUrl),
      async (ctx) => {
        try {
          seen.results.push(await ctx.agent.helper("Count."));
        } catch (error) {
          seen.callErrors.push(error);
        }
      },
      { cwd, workerEnv, onEvent: ({ event }) => seen.events.push(event) },
    ));
    return { outcome, seen };
  }

  const runUsage = (events) => events.find((event) => event.type === "run_finished").usage;

  test("a token budget breach rejects with the run's spend", async (t) => {
    const { outcome, seen } = await runFake(
      t,
      { text: "counted", usage: { input_tokens: 30, output_tokens: 12 } },
      (baseUrl) => fakePlan(baseUrl, { maxTotalTokens: 20 }),
    );
    let spend;
    await assert.rejects(outcome, (error) => {
      assert.ok(error instanceof orno.OrnoError, String(error));
      assert.equal(error.kind, "budget_exceeded");
      assert.equal(error.details.budget_kind, "tokens");
      assert.ok(error.details.spend, `no spend in ${JSON.stringify(error.details)}`);
      assert.ok(error.details.spend.total_tokens > 0);
      // The call that crossed the limit was paid for in full.
      assert.deepEqual(
        [error.details.spend.input_tokens, error.details.spend.output_tokens, error.details.spend.total_tokens],
        [30, 12, 42],
      );
      spend = error.details.spend;
      return true;
    });
    assert.deepEqual(spend, runUsage(seen.events));
  });

  test("a node failure carries no spend", async (t) => {
    const { outcome, seen } = await runFake(t, {
      toolCalls: [{ name: "Unlisted", input: {} }],
      usage: { input_tokens: 5, output_tokens: 2 },
    });
    await outcome;
    assert.equal(seen.callErrors.length, 1);
    const [error] = seen.callErrors;
    assert.equal(error.kind, "tool_denied");
    assert.equal(Object.hasOwn(error.details, "spend"), false);
  });

  test("a successful run result exposes the run usage", async (t) => {
    const { outcome, seen } = await runFake(t, { text: "counted", usage: { input_tokens: 11, output_tokens: 7 } });
    const result = await outcome;
    assert.ok(result.usage, "the run result has no usage");
    assert.equal(result.usage.input_tokens, 11);
    assert.equal(result.usage.output_tokens, 7);
    assert.equal(result.usage.total_tokens, 18);
    assert.deepEqual(result.usage, runUsage(seen.events));
  });

  test("agent results carry total tokens, cache counts and effort", async (t) => {
    const { outcome, seen } = await runFake(t, {
      text: "counted",
      usage: { input_tokens: 11, output_tokens: 7, cache_creation_input_tokens: 3, cache_read_input_tokens: 2 },
    }, (baseUrl) => {
      // A model the transport knows, so the requested level resolves.
      const plan = fakePlan(baseUrl, { model: "claude-opus-4-5" });
      plan.agents.helper.effort = "HIGH";
      return plan;
    });
    await outcome;
    const [{ usage, effort }] = seen.results;
    // genai folds both cache counts into the prompt side: 11 + 3 + 2.
    assert.deepEqual(
      [usage.input_tokens, usage.output_tokens, usage.total_tokens, usage.cache_read_tokens, usage.cache_write_tokens],
      [16, 7, 23, 2, 3],
    );
    assert.deepEqual(effort, { requested: "HIGH", resolved: "high" });
  });
});

describe("refused frame, ready.env, and pre-start lifecycle", () => {
  async function withStubWorker(t, source, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-stub-protocol-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const script = join(temp, "worker.mjs");
    writeFileSync(script, `#!${process.execPath}\n${source}\n`, { mode: 0o700 });
    return withBinary(script, body);
  }

  test("readFrame decodes known and unknown refused frames", () => {
    const known = readFrame(JSON.stringify({
      type: "refused", kind: "tape_identity", message: "workflow mismatch",
    }));
    assert.deepEqual(known, {
      type: "refused", details: { kind: "tape_identity" }, message: "workflow mismatch",
    });

    const unknown = readFrame(JSON.stringify({
      type: "refused", kind: "future_gate", message: "blocked by future gate",
    }));
    assert.deepEqual(unknown, {
      type: "refused",
      details: { kind: "unknown", worker_kind: "future_gate" },
      message: "blocked by future gate",
    });
  });

  for (const [label, payload] of [
    ["empty kind", { type: "refused", kind: "", message: "oops" }],
    ["empty message", { type: "refused", kind: "tape_io", message: "" }],
    ["non-string kind", { type: "refused", kind: 42, message: "oops" }],
    ["non-string message", { type: "refused", kind: "tape_io", message: 42 }],
    ["missing kind", { type: "refused", message: "oops" }],
    ["missing message", { type: "refused", kind: "tape_io" }],
  ]) {
    test(`readFrame rejects malformed refused frame (${label}) with protocol error`, () => {
      assert.throws(() => readFrame(JSON.stringify(payload)), (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.deepEqual(error.details, { kind: "protocol" });
        return true;
      });
    });
  }

  test("readFrame validates optional ready.env", () => {
    const valid = readFrame(JSON.stringify({
      type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0",
      capabilities: ["tape"], env: { A: "1" },
    }));
    assert.equal(valid.type, "ready");
    assert.deepEqual(valid.env, { A: "1" });

    for (const badEnv of [["A"], "A=1", 123, { A: 1 }, { A: null }, null]) {
      assert.throws(() => readFrame(JSON.stringify({
        type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: badEnv,
      })), (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.deepEqual(error.details, { kind: "protocol" });
        return true;
      });
    }
  });

  test("pre-ready refused frame rejects before plan or callback", { skip: process.platform === "win32" }, async (t) => {
    for (const [kind, expectedDetails] of [
      ["invalid_options", { kind: "invalid_options" }],
      ["future_gate", { kind: "unknown", worker_kind: "future_gate" }],
    ]) {
      let planCalls = 0;
      let callbackCalls = 0;
      await withStubWorker(t, `
        process.stdout.write(JSON.stringify({ type: "refused", kind: ${JSON.stringify(kind)}, message: "pre-ready refusal" }) + "\\n");
        process.exit(1);
      `, async () => {
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
          ),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, String(error));
            assert.equal(error.message, "pre-ready refusal");
            assert.equal(error.kind, kind);
            assert.deepEqual(error.details, expectedDetails);
            return true;
          },
        );
      });
      assert.equal(planCalls, 0);
      assert.equal(callbackCalls, 0);
    }
  });

  test("post-ready pre-started refused frame runs plan but not callback", { skip: process.platform === "win32" }, async (t) => {
    let planCalls = 0;
    let callbackCalls = 0;
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_ref", version: "3.0.0", env: { A: "1" } }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "refused", kind: "preflight_failed", message: "missing git repo" }) + "\\n");
        process.exit(1);
      }
    `, async () => {
      await assert.rejects(
        orno.run(
          () => { planCalls += 1; return { budget }; },
          () => { callbackCalls += 1; return "never"; },
        ),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.message, "missing git repo");
          assert.equal(error.kind, "preflight_failed");
          assert.deepEqual(error.details, { kind: "preflight_failed" });
          return true;
        },
      );
    });
    assert.equal(planCalls, 1);
    assert.equal(callbackCalls, 0);
  });

  test("refused after started rejects with a protocol error", { skip: process.platform === "win32" }, async (t) => {
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_late", version: "3.0.0" }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
        process.stdout.write(JSON.stringify({ type: "refused", kind: "tape_io", message: "too late" }) + "\\n");
        process.exit(1);
      }
    `, async () => {
      await assert.rejects(
        orno.run(() => ({ budget }), () => new Promise(() => {})),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
  });

  test("finished(ok=false) before started fails cleanly with and without run_finished", { skip: process.platform === "win32" }, async (t) => {
    for (const withEvent of [true, false]) {
      let callbackCalls = 0;
      const eventEmit = withEvent
        ? `process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-22T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_fin", ok: false, failed_nodes: [],
                error: { kind: "mcp_server_failed", server: "fixture", reason: "handshake failed" },
                usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");`
        : "";
      const errorMsg = withEvent ? "could not start mcp server" : "run was interrupted";
      await withStubWorker(t, `
        import { createInterface } from "node:readline";
        process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_fin", version: "3.0.0" }) + "\\n");
        for await (const _line of createInterface({ input: process.stdin })) {
          ${eventEmit}
          process.stdout.write(JSON.stringify({ type: "finished", ok: false, error: ${JSON.stringify(errorMsg)} }) + "\\n");
          process.exit(1);
        }
      `, async () => {
        await assert.rejects(
          orno.run(() => ({ budget }), () => { callbackCalls += 1; return "never"; }),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, String(error));
            assert.equal(error.message, errorMsg);
            if (withEvent) {
              assert.equal(error.kind, "mcp_server_failed");
              assert.deepEqual(error.details, {
                kind: "mcp_server_failed",
                server: "fixture",
                reason: "handshake failed",
                spend: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              });
            } else {
              assert.equal(error.kind, "worker");
              assert.deepEqual(error.details, { kind: "worker", exit_code: 1, signal: null });
            }
            return true;
          },
        );
      });
      assert.equal(callbackCalls, 0);
    }
  });

  test("finished(ok=true) before started rejects with a protocol error", { skip: process.platform === "win32" }, async (t) => {
    let callbackCalls = 0;
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_fin", version: "3.0.0" }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
        process.exit(0);
      }
    `, async () => {
      await assert.rejects(
        orno.run(() => ({ budget }), () => { callbackCalls += 1; return "never"; }),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
    assert.equal(callbackCalls, 0);
  });

  test("valid ready.env succeeds and malformed ready.env rejects with protocol error", { skip: process.platform === "win32" }, async (t) => {
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: { A: "1" } }) + "\\n");
      const lines = createInterface({ input: process.stdin });
      let step = 0;
      for await (const _line of lines) {
        if (step === 0) {
          process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
          step += 1;
        } else {
          process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-22T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_env", ok: true, failed_nodes: [],
                output: "ok", usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");
          process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
          lines.close();
        }
      }
    `, async () => {
      const result = await orno.run(() => ({ budget }), () => "ok");
      assert.equal(result.output, "ok");
    });

    await withStubWorker(t, `
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: { A: 1 } }) + "\\n");
      process.exit(0);
    `, async () => {
      await assert.rejects(
        orno.run(() => assert.fail("plan started"), () => assert.fail("callback started")),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
  });
});

describe("tape options validation, argv forwarding, Ready.env binding, and option snapshotting", () => {
  async function withNoSpawnSentinel(t, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-no-spawn-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const spawnedMarker = join(temp, "spawned");
    const sentinel = join(temp, "orno-sentinel.mjs");
    if (process.platform !== "win32") {
      writeFileSync(sentinel, [
        `#!${process.execPath}`,
        "import { writeFileSync } from 'node:fs';",
        `writeFileSync(${JSON.stringify(spawnedMarker)}, JSON.stringify(process.argv.slice(2)));`,
        "process.exit(99);",
      ].join("\n"), { mode: 0o700 });
    }
    return withBinary(sentinel, async () => {
      await body(spawnedMarker);
      assert.equal(existsSync(spawnedMarker), false, "engine must not be spawned on pre-spawn validation failure");
    });
  }

  async function withStubWorker(t, source, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-tape-stub-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const script = join(temp, "worker.mjs");
    writeFileSync(script, `#!${process.execPath}\n${source}\n`, { mode: 0o700 });
    return withBinary(script, () => body(temp));
  }

  test("rejects conflicting modes, colliding normalized paths, and blank/NUL paths before spawn", async (t) => {
    const relCwd = "relative-tape-workdir";
    const absInRelCwd = resolve(relCwd, "tape.ndjson");
    const invalidCases = [
      ["replay + record", { replay: "in.ndjson", record: "out.ndjson" }],
      ["replay + resume", { replay: "in.ndjson", resume: "base.ndjson" }],
      ["replay + record + resume", { replay: "a.ndjson", record: "b.ndjson", resume: "c.ndjson" }],
      ["identical record and resume", { record: "tape.ndjson", resume: "tape.ndjson" }],
      ["normalized record == resume with ./", { record: "tape.ndjson", resume: "./tape.ndjson" }],
      ["normalized record == resume with ..", { record: "sub/../tape.ndjson", resume: "tape.ndjson" }],
      ["relative cwd record vs absolute resume", { cwd: relCwd, record: "tape.ndjson", resume: absInRelCwd }],
      ["relative cwd absolute record vs relative resume", { cwd: relCwd, record: absInRelCwd, resume: "./tape.ndjson" }],
    ];
    for (const key of ["record", "replay", "resume"]) {
      for (const [desc, badPath] of [
        ["empty", ""],
        ["whitespace", "   "],
        ["tabs and newline", "\t\n "],
        ["NUL byte", "tape\0.ndjson"],
      ]) {
        invalidCases.push([`${key} ${desc}`, { [key]: badPath }]);
      }
    }

    await withNoSpawnSentinel(t, async () => {
      for (const [label, options] of invalidCases) {
        let planCalls = 0;
        let callbackCalls = 0;
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
            options,
          ),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, `${label}: expected OrnoError, got ${error}`);
            assert.equal(error.kind, "invalid_options", `${label}: ${error.kind}`);
            assert.deepEqual(error.details, { kind: "invalid_options" }, label);
            return true;
          },
          label,
        );
        assert.equal(planCalls, 0, `${label}: plan() must not run`);
        assert.equal(callbackCalls, 0, `${label}: callback() must not run`);
      }
    });
  });

  test("validates cwd type before tapeArgs and rejects non-string tape options with TypeError before spawn", async (t) => {
    const typeErrorCases = [
      ["non-string cwd before conflicting tape modes", { cwd: 123, replay: "a.ndjson", record: "b.ndjson" }],
      ["non-string cwd before colliding record/resume", { cwd: 123, record: "a.ndjson", resume: "a.ndjson" }],
      ["non-string cwd before empty tape path", { cwd: null, record: "" }],
    ];
    for (const key of ["record", "replay", "resume"]) {
      for (const badValue of [123, true, null, ["tape.ndjson"], {}]) {
        typeErrorCases.push([`non-string ${key} (${JSON.stringify(badValue)})`, { [key]: badValue }]);
      }
    }

    await withNoSpawnSentinel(t, async () => {
      for (const [label, options] of typeErrorCases) {
        let planCalls = 0;
        let callbackCalls = 0;
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
            options,
          ),
          TypeError,
          label,
        );
        assert.equal(planCalls, 0, `${label}: plan() must not run`);
        assert.equal(callbackCalls, 0, `${label}: callback() must not run`);
      }
    });
  });

  test("forwards exact =-joined tape argv, binds Ready.env into frozen PlanContext/StartFrame, and snapshots options pre-spawn", {
    skip: process.platform === "win32",
  }, async (t) => {
    // Records process.argv and the received StartFrame to files, optionally emitting Ready.env.
    const workerSource = `
      import { writeFileSync } from "node:fs";
      import { createInterface } from "node:readline";
      const capturePath = process.env.ORNO_TEST_CAPTURE;
      const readyEnvRaw = process.env.ORNO_TEST_READY_ENV;
      const readyFrame = {
        type: "ready",
        protocol: 1,
        run_id: "run_stub_tape",
        version: "3.0.0",
        capabilities: ["tape"],
        ...(readyEnvRaw === undefined ? {} : { env: JSON.parse(readyEnvRaw) }),
      };
      const captured = { argv: process.argv.slice(2), start: null };
      writeFileSync(capturePath, JSON.stringify(captured));
      process.stdout.write(JSON.stringify(readyFrame) + "\\n");
      const lines = createInterface({ input: process.stdin });
      let step = 0;
      for await (const line of lines) {
        const frame = JSON.parse(line);
        if (step === 0) {
          captured.start = frame;
          writeFileSync(capturePath, JSON.stringify(captured));
          process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
          step += 1;
        } else {
          process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-23T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_stub_tape", ok: true, failed_nodes: [],
                output: "ok", usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");
          process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
          lines.close();
        }
      }
    `;

    await withStubWorker(t, workerSource, async (temp) => {
      const capturePath = join(temp, "capture.json");
      const envFor = (readyEnv) => ({
        ...process.env,
        ORNO_TEST_CAPTURE: capturePath,
        ...(readyEnv === undefined ? {} : { ORNO_TEST_READY_ENV: JSON.stringify(readyEnv) }),
      });

      // 1. No tape options keeps plain ["sdk-run"] argv and caller env.
      await orno.run(
        (ctx) => {
          assert.ok(Object.isFrozen(ctx.env));
          assert.deepEqual(ctx.env, { LIVE: "yes" });
          return { budget };
        },
        (ctx) => {
          assert.ok(Object.isFrozen(ctx.env));
          assert.deepEqual(ctx.env, { LIVE: "yes" });
          return "live";
        },
        { env: { LIVE: "yes" }, workerEnv: envFor(undefined) },
      );
      let captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv, ["sdk-run"]);
      assert.deepEqual(captured.start.env, { LIVE: "yes" });

      // 2. Single --record=..., --replay=..., --resume=... use exact =-joined form.
      for (const [optKey, flag, value] of [
        ["record", "--record", "-rec.ndjson"],
        ["replay", "--replay", "-rep.ndjson"],
        ["resume", "--resume", "-res.ndjson"],
      ]) {
        await orno.run(() => ({ budget }), () => "ok", {
          [optKey]: value,
          workerEnv: envFor(undefined),
        });
        captured = JSON.parse(readFileSync(capturePath, "utf8"));
        assert.deepEqual(captured.argv, ["sdk-run", "--host", "node", `${flag}=${value}`]);
      }

      // 3. Combined resume + record uses exact =-joined flags under --host node.
      await orno.run(() => ({ budget }), () => "ok", {
        resume: "base.ndjson",
        record: "-next.ndjson",
        workerEnv: envFor(undefined),
      });
      captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv.slice(0, 3), ["sdk-run", "--host", "node"]);
      assert.deepEqual(captured.argv.slice(3).sort(), ["--record=-next.ndjson", "--resume=base.ndjson"]);

      // 4. Ready.env binds into frozen PlanContext.env and RunContext.env and echoes in StartFrame.env
      // even when live options.env differs or when Ready.env is empty ({}).
      for (const readyEnv of [{ STAGE: "recorded", EMPTY: "" }, {}]) {
        let planEnv;
        let runEnv;
        await orno.run(
          (ctx) => {
            assert.ok(Object.isFrozen(ctx.env), "PlanContext.env must be frozen");
            planEnv = { ...ctx.env };
            return { budget };
          },
          (ctx) => {
            assert.ok(Object.isFrozen(ctx.env), "RunContext.env must be frozen");
            runEnv = { ...ctx.env };
            return "replayed";
          },
          {
            replay: "source.ndjson",
            env: { STAGE: "wrong-live", EXTRA: "should-not-leak" },
            workerEnv: envFor(readyEnv),
          },
        );
        captured = JSON.parse(readFileSync(capturePath, "utf8"));
        assert.deepEqual(planEnv, readyEnv);
        assert.deepEqual(runEnv, readyEnv);
        assert.deepEqual(captured.start.env, readyEnv);
      }

      // 5. Pre-spawn snapshotting: mutating options.replay / options.tools inside plan()
      // must NOT desync ready handling from the argv passed to the worker.
      const callbackPlanSpec = {
        budget,
        callback_tools: {
          lookup: { description: "Lookup", input_schema: { type: "object" }, effect: "read_only" },
        },
      };

      // 5a. Started as strict replay with omitted tools; mutating replay=undefined and tools={} in plan()
      // must still exempt checkTools (using the pre-spawn snapshot).
      const replayOptions = { replay: "source.ndjson", workerEnv: envFor({ FROM: "tape" }) };
      const replayResult = await orno.run(
        () => {
          replayOptions.replay = undefined;
          replayOptions.tools = {};
          return callbackPlanSpec;
        },
        () => "snapshotted-replay",
        replayOptions,
      );
      assert.equal(replayResult.output, "snapshotted-replay");
      captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv, ["sdk-run", "--host", "node", "--replay=source.ndjson"]);

      // 5b. Started as record (not replay) with omitted tools; mutating replay="fake.ndjson" in plan()
      // must NOT bypass checkTools.
      const recordOptions = { record: "out.ndjson", workerEnv: envFor(undefined) };
      await assert.rejects(
        orno.run(
          () => {
            recordOptions.replay = "fake.ndjson";
            return callbackPlanSpec;
          },
          () => assert.fail("callback must not start when tools validation fails"),
          recordOptions,
        ),
        (error) => {
          assert.ok(error instanceof Error && !(error instanceof orno.OrnoError), String(error));
          assert.match(error.message, /lookup/);
          return true;
        },
      );
    });
  });
});
