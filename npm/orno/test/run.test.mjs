import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { describe, test } from "node:test";
import { createRunContext } from "../dist/context.js";
import * as orno from "../dist/index.js";
import { budget, command, mockBinary as binary, namesTotalDeadline, useMockEngine } from "./run-helpers.mjs";

const { secret } = orno;
const run = useMockEngine();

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
