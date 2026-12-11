import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, describe, test } from "node:test";
import { OrnoError, run } from "../dist/index.js";

const binary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
const oldBinary = process.env.ORNO_BINARY;
process.env.ORNO_BINARY = binary;
after(() => {
  if (oldBinary === undefined) delete process.env.ORNO_BINARY;
  else process.env.ORNO_BINARY = oldBinary;
});

const workerVersion = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version;
const plan = () => ({
  budget: { max_agent_calls: 4, timeout_secs: 30 },
  agents: { cancellable: {}, echo: {} },
});
// Without per-call cancel the mock never answers `cancellable`; the run deadline kills it so the file still exits.
// Budgets 1-3 are special-cased by the mock, so the deadline stays above them.
const runTimeoutSecs = 5;
const timeout = { timeout: 10_000 };

// A frame log the mock appends every client frame to; read() returns them in order.
function newFrameLog(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-cancel-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "frames.ndjson");
  const read = () => existsSync(path)
    ? readFileSync(path, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line))
    : [];
  return { path, read };
}

// Runs the callback against the mock and returns the client frames it read, in order.
async function runLogged(t, callback, { capabilities, signal, frameLog = newFrameLog(t) } = {}) {
  const workerEnv = { ...process.env, ORNO_TEST_FRAME_LOG: frameLog.path };
  if (capabilities !== undefined) workerEnv.ORNO_TEST_CAPABILITIES = capabilities;
  const options = { workerEnv, timeoutSecs: runTimeoutSecs, ...(signal === undefined ? {} : { signal }) };
  const result = await run(plan, callback, options);
  return { result, frames: frameLog.read() };
}

function callAndCancelFrames(frames) {
  return frames.filter((frame) => frame.type === "call" || frame.type === "cancel");
}

function isCancelled(error) {
  assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
  assert.equal(error.kind, "cancelled");
  return true;
}

function isMissingCancelCapability(error) {
  assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
  assert.equal(error.kind, "protocol");
  assert.equal(error.details.capability, "cancel");
  assert.equal(error.details.worker_version, workerVersion);
  return true;
}

describe("per-call cancel on a worker with the cancel capability", () => {
  test("aborting a pending agent call sends one cancel after its call frame", timeout, async (t) => {
    const { result, frames } = await runLogged(t, async (ctx) => {
      const controller = new AbortController();
      const reply = ctx.agent.cancellable("wait", { signal: controller.signal });
      controller.abort();
      await assert.rejects(reply, (error) => {
        isCancelled(error);
        assert.equal(error.node_id, "cancellable#1");
        return true;
      });
      assert.equal(getEventListeners(controller.signal, "abort").length, 0);
      return "caught";
    });
    assert.equal(result.output, "caught");
    const sent = callAndCancelFrames(frames);
    assert.equal(sent.length, 2, JSON.stringify(sent));
    assert.equal(sent[0].type, "call");
    assert.equal(sent[0].name, "cancellable");
    assert.deepEqual(sent[1], { type: "cancel", id: sent[0].id });
  });

  test("an earlier native abort listener cannot suppress the cancel frame", timeout, async (t) => {
    const { result, frames } = await runLogged(t, async (ctx) => {
      const controller = new AbortController();
      const stop = (event) => event.stopImmediatePropagation();
      controller.signal.addEventListener("abort", stop);
      const reply = ctx.agent.cancellable("wait", { signal: controller.signal });
      assert.equal(getEventListeners(controller.signal, "abort").length, 2);
      controller.abort();
      await assert.rejects(reply, (error) => {
        isCancelled(error);
        assert.equal(error.node_id, "cancellable#1");
        return true;
      });
      assert.deepEqual(getEventListeners(controller.signal, "abort"), [stop]);
      return "caught";
    });
    assert.equal(result.output, "caught");
    const [call, cancel] = callAndCancelFrames(frames);
    assert.equal(call.type, "call");
    assert.deepEqual(cancel, { type: "cancel", id: call.id });
    assert.equal(callAndCancelFrames(frames).length, 2);
  });

  for (const abort of [false, true]) {
    test(`a structural signal removes its listener after ${abort ? "cancel" : "success"}`, timeout, async (t) => {
      const listeners = new Set();
      const signal = {
        aborted: false,
        addEventListener(type, listener, options) {
          assert.equal(type, "abort");
          assert.equal(options.once, true);
          listeners.add(listener);
        },
        removeEventListener(type, listener) {
          assert.equal(type, "abort");
          listeners.delete(listener);
        },
      };
      const { frames } = await runLogged(t, async (ctx) => {
        const reply = ctx.agent[abort ? "cancellable" : "echo"]("hello", { signal });
        assert.equal(listeners.size, 1);
        if (abort) {
          signal.aborted = true;
          for (const listener of listeners) listener();
          await assert.rejects(reply, isCancelled);
        } else {
          assert.equal((await reply).text, "echo");
        }
        assert.equal(listeners.size, 0);
      });
      const sent = callAndCancelFrames(frames);
      assert.deepEqual(sent.map((frame) => frame.type), abort ? ["call", "cancel"] : ["call"]);
      if (abort) assert.deepEqual(sent[1], { type: "cancel", id: sent[0].id });
    });
  }

  test("an already-aborted signal rejects as cancelled without sending the call", timeout, async (t) => {
    const { result, frames } = await runLogged(t, async (ctx) => {
      await assert.rejects(ctx.agent.cancellable("wait", { signal: AbortSignal.abort() }), isCancelled);
      return "caught";
    });
    assert.equal(result.output, "caught");
    assert.deepEqual(callAndCancelFrames(frames), []);
  });

  test("aborting after the call settles sends no cancel and leaves no listener", timeout, async (t) => {
    const controller = new AbortController();
    const { result, frames } = await runLogged(t, async (ctx) => {
      const answer = await ctx.agent.echo("hi", { signal: controller.signal });
      assert.equal(getEventListeners(controller.signal, "abort").length, 0);
      controller.abort();
      return answer.text;
    });
    assert.equal(result.output, "echo");
    const sent = callAndCancelFrames(frames);
    assert.deepEqual(sent.map((frame) => frame.type), ["call"]);
  });

  test("an abort while the call payload serializes still cancels exactly once", timeout, async (t) => {
    const { result, frames } = await runLogged(t, async (ctx) => {
      const controller = new AbortController();
      const input = {
        toJSON() {
          controller.abort();
          return { title: "serialized" };
        },
      };
      await assert.rejects(ctx.agent.cancellable("wait", { input, signal: controller.signal }), isCancelled);
      return "caught";
    });
    assert.equal(result.output, "caught");
    const sent = callAndCancelFrames(frames);
    assert.equal(sent.length, 2, JSON.stringify(sent));
    assert.equal(sent[0].type, "call");
    assert.deepEqual(sent[0].payload.input, { title: "serialized" });
    assert.deepEqual(sent[1], { type: "cancel", id: sent[0].id });
  });

  test("a call that fails to serialize disposes its native abort listener", timeout, async (t) => {
    const { frames } = await runLogged(t, async (ctx) => {
      const controller = new AbortController();
      const error = new Error("cannot encode input");
      const input = {
        toJSON() {
          assert.equal(getEventListeners(controller.signal, "abort").length, 1);
          throw error;
        },
      };
      await assert.rejects(ctx.agent.cancellable("wait", { input, signal: controller.signal }), error);
      assert.deepEqual(getEventListeners(controller.signal, "abort"), []);
      controller.abort();
    });
    assert.deepEqual(callAndCancelFrames(frames), []);
  });

  test("a run-level abort still rejects a pending call with AbortError", timeout, async (t) => {
    const runController = new AbortController();
    const callController = new AbortController();
    const frameLog = newFrameLog(t);
    let callError;
    await assert.rejects(
      runLogged(t, async (ctx) => {
        const reply = ctx.agent.cancellable("wait", { signal: callController.signal });
        runController.abort();
        try {
          await reply;
        } catch (error) {
          callError = error;
        }
      }, { signal: runController.signal, frameLog }),
      { name: "AbortError" },
    );
    assert.equal(callError?.name, "AbortError");
    assert.ok(!(callError instanceof OrnoError));
    assert.equal(getEventListeners(callController.signal, "abort").length, 0);
    assert.deepEqual(frameLog.read().filter((frame) => frame.type === "cancel"), []);
  });
});

for (const [label, capabilities] of [["an empty capability list", "[]"], ["no capability list", "absent"]]) {
  describe(`per-call cancel on a worker with ${label}`, () => {
    test("a live signal rejects as a protocol error without sending the call", timeout, async (t) => {
      const { result, frames } = await runLogged(t, async (ctx) => {
        const controller = new AbortController();
        await assert.rejects(ctx.agent.echo("hi", { signal: controller.signal }), isMissingCancelCapability);
        return "caught";
      }, { capabilities });
      assert.equal(result.output, "caught");
      assert.deepEqual(callAndCancelFrames(frames), []);
    });

    test("an already-aborted signal rejects as cancelled, not as a protocol error", timeout, async (t) => {
      const { result, frames } = await runLogged(t, async (ctx) => {
        await assert.rejects(ctx.agent.cancellable("wait", { signal: AbortSignal.abort() }), isCancelled);
        return "caught";
      }, { capabilities });
      assert.equal(result.output, "caught");
      assert.deepEqual(callAndCancelFrames(frames), []);
    });

    test("calls without a signal work as before", timeout, async (t) => {
      const { result, frames } = await runLogged(t, async (ctx) => {
        const answer = await ctx.agent.echo("hi");
        return answer.text;
      }, { capabilities });
      assert.equal(result.output, "echo");
      assert.deepEqual(callAndCancelFrames(frames).map((frame) => frame.name), ["echo"]);
    });
  });
}
