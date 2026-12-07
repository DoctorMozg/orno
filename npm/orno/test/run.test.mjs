import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { after, test } from "node:test";
import * as orno from "../dist/index.js";

const { run, secret } = orno;

const binary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
const oldBinary = process.env.ORNO_BINARY;
process.env.ORNO_BINARY = binary;
after(() => {
  if (oldBinary === undefined) delete process.env.ORNO_BINARY;
  else process.env.ORNO_BINARY = oldBinary;
});

const budget = { max_agent_calls: 1, timeout_secs: 30 };
const command = { argv: ["echo"] };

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
    assert.deepEqual(error.details, { kind: "budget_exceeded", budget_kind: "wall_clock" });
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
