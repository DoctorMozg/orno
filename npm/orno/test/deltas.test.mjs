import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { after, describe, test } from "node:test";
import { OrnoError, run } from "../dist/index.js";

const mockBinary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
const oldBinary = process.env.ORNO_BINARY;
process.env.ORNO_BINARY = mockBinary;
after(() => {
  if (oldBinary === undefined) delete process.env.ORNO_BINARY;
  else process.env.ORNO_BINARY = oldBinary;
});

const workerVersion = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version;
const timeout = { timeout: 10_000 };
const mockPlan = () => ({
  budget: { max_agent_calls: 4, timeout_secs: 30 },
  agents: { streamer: {}, echo: {} },
  commands: { greet: { argv: ["echo"] } },
});

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-deltas-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

// Runs the callback against the mock and returns the client frames it read, in order.
async function runLogged(t, callback, { capabilities, onEvent } = {}) {
  const path = join(tempDir(t), "frames.ndjson");
  const workerEnv = { ...process.env, ORNO_TEST_FRAME_LOG: path };
  if (capabilities !== undefined) workerEnv.ORNO_TEST_CAPABILITIES = capabilities;
  const result = await run(mockPlan, callback, { workerEnv, timeoutSecs: 5, ...(onEvent ? { onEvent } : {}) });
  const frames = existsSync(path)
    ? readFileSync(path, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line))
    : [];
  return { result, frames, calls: frames.filter((frame) => frame.type === "call") };
}

// Collects OrnoWarning codes emitted while the test runs; emitWarning delivers on a later tick.
function captureWarnings(t) {
  const codes = [];
  const listener = (warning) => {
    if (warning.name === "OrnoWarning") codes.push(warning.code);
  };
  process.on("warning", listener);
  t.after(() => process.off("warning", listener));
  return { codes, settle: () => new Promise((resolve) => setImmediate(resolve)) };
}

// The 3-character chunks the mock streams for `${prompt} done`.
function chunksOf(text) {
  const chunks = [];
  for (let at = 0; at < text.length; at += 3) chunks.push(text.slice(at, at + 3));
  return chunks;
}

describe("onDelta against the mock worker", () => {
  test("deltas reach onDelta in order before the call resolves", timeout, async (t) => {
    const timeline = [];
    const { result, calls } = await runLogged(t, async (ctx) => {
      const answer = await ctx.agent.streamer("Hello brave", {
        onDelta: (delta) => timeline.push(delta),
      });
      timeline.push({ resolved: answer.text });
      return answer.text;
    });
    assert.equal(result.output, "Hello brave done");
    const expected = chunksOf("Hello brave done").map((text) => ({ kind: "text", text, nodeId: "streamer#1" }));
    assert.deepEqual(timeline, [...expected, { resolved: "Hello brave done" }]);
    assert.equal(calls.length, 1);
    assert.equal(calls[0].stream, true);
    assert.equal("onDelta" in calls[0].payload, false, JSON.stringify(calls[0].payload));
    assert.equal(JSON.stringify(calls[0].payload).includes("stream"), false);
  });

  for (const [label, options] of [["no options", undefined], ["an undefined onDelta", { onDelta: undefined }]]) {
    test(`a call with ${label} sends no stream key and gets no deltas`, timeout, async (t) => {
      const { result, calls } = await runLogged(t, async (ctx) => (await ctx.agent.streamer("quiet", options)).text);
      assert.equal(result.output, "quiet done");
      assert.equal(calls.length, 1);
      assert.equal("stream" in calls[0], false, JSON.stringify(calls[0]));
    });
  }

  test("deltas stay out of the events stream", timeout, async (t) => {
    const types = [];
    const texts = [];
    await runLogged(t, async (ctx) => {
      await ctx.agent.streamer("events", { onDelta: (delta) => texts.push(delta.text) });
    }, { onEvent: ({ event }) => types.push(event.type) });
    assert.deepEqual(texts, chunksOf("events done"));
    assert.deepEqual(types, ["run_started", "run_finished"]);
  });

  for (const [label, capabilities] of [["an empty capability list", "[]"], ["no capability list", "absent"],
    ["only the cancel capability", '["cancel"]']]) {
    test(`a worker with ${label} rejects onDelta as a protocol error without sending the call`, timeout, async (t) => {
      const { result, calls } = await runLogged(t, async (ctx) => {
        await assert.rejects(ctx.agent.streamer("hi", { onDelta: () => {} }), (error) => {
          assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
          assert.equal(error.kind, "protocol");
          assert.equal(error.details.capability, "deltas");
          assert.equal(error.details.worker_version, workerVersion);
          return true;
        });
        return (await ctx.agent.echo("still works")).text;
      }, { capabilities });
      assert.equal(result.output, "echo");
      assert.deepEqual(calls.map((call) => call.name), ["echo"]);
    });
  }

  for (const [label, onDelta] of [["an async function", async () => {}], ["a string", "log"],
    ["an object", { call() {} }]]) {
    test(`onDelta as ${label} throws TypeError without sending the call`, timeout, async (t) => {
      const { calls } = await runLogged(t, async (ctx) => {
        await assert.rejects(async () => ctx.agent.streamer("hi", { onDelta }), TypeError);
      });
      assert.deepEqual(calls, []);
    });
  }

  for (const [label, handler] of [
    ["throws", () => { throw new Error("handler broke"); }],
    ["returns a promise", () => Promise.resolve()],
  ]) {
    test(`a handler that ${label} warns ORNO_ON_DELTA_ERROR and the call still resolves`, timeout, async (t) => {
      const warnings = captureWarnings(t);
      let seen = 0;
      const { result } = await runLogged(t, async (ctx) => {
        const answer = await ctx.agent.streamer("noisy", {
          onDelta: () => {
            seen += 1;
            return handler();
          },
        });
        return answer.text;
      });
      await warnings.settle();
      assert.equal(result.output, "noisy done");
      assert.equal(seen, chunksOf("noisy done").length, "every delta still reaches the handler");
      assert.ok(warnings.codes.length > 0, "no OrnoWarning was emitted");
      assert.ok(warnings.codes.every((code) => code === "ORNO_ON_DELTA_ERROR"), warnings.codes.join(","));
    });
  }

  test("a malformed delta frame fails the run", timeout, async () => {
    await assert.rejects(
      run(mockPlan, async (ctx) => {
        await ctx.agent.streamer("malformed", { onDelta: () => {} });
      }, { timeoutSecs: 5 }),
      /malformed/,
    );
  });

  test("deltas for an unknown or already-settled call id are ignored", timeout, async (t) => {
    const warnings = captureWarnings(t);
    const texts = [];
    const { result } = await runLogged(t, async (ctx) => {
      const answer = await ctx.agent.streamer("stray", { onDelta: (delta) => texts.push(delta.text) });
      // An echo after the late delta proves the run loop survived it.
      const echo = await ctx.agent.echo("after");
      return `${answer.text}|${echo.text}`;
    });
    await warnings.settle();
    assert.equal(result.output, "stray done|echo");
    assert.deepEqual(texts, chunksOf("stray done"));
    assert.deepEqual(warnings.codes, []);
  });

  test("aborting a streamed call cancels it and ignores the delta after its cancelled reply", timeout, async (t) => {
    const warnings = captureWarnings(t);
    const seen = [];
    const { result, calls, frames } = await runLogged(t, async (ctx) => {
      const controller = new AbortController();
      const reply = ctx.agent.streamer("cancel", {
        signal: controller.signal,
        onDelta: (delta) => {
          seen.push(delta);
          controller.abort();
        },
      });
      await assert.rejects(reply, (error) => {
        assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
        assert.equal(error.kind, "cancelled");
        assert.equal(error.node_id, "streamer#1");
        return true;
      });
      // An echo after the stale delta proves the run loop survived it.
      return (await ctx.agent.echo("after")).text;
    });
    await warnings.settle();
    assert.equal(result.output, "echo");
    assert.deepEqual(seen, [{ kind: "text", text: chunksOf("cancel done")[0], nodeId: "streamer#1" }]);
    assert.equal(calls[0].stream, true);
    const sent = frames.filter((frame) => frame.type === "call" || frame.type === "cancel");
    assert.deepEqual(sent.map((frame) => frame.type), ["call", "cancel", "call"]);
    assert.deepEqual(sent[1], { type: "cancel", id: sent[0].id });
    assert.deepEqual(warnings.codes, []);
  });

  test("concurrent streamed calls each receive only their own deltas", timeout, async (t) => {
    const first = [];
    const second = [];
    const { result } = await runLogged(t, async (ctx) => {
      const [a, b] = await Promise.all([
        ctx.agent.streamer("hold one", { onDelta: (delta) => first.push(delta) }),
        ctx.agent.streamer("two", { onDelta: (delta) => second.push(delta) }),
      ]);
      return [a.text, b.text];
    });
    assert.deepEqual(result.output, ["hold one done", "two done"]);
    assert.deepEqual(first.map((delta) => delta.text), chunksOf("hold one done"));
    assert.deepEqual(second.map((delta) => delta.text), chunksOf("two done"));
    assert.ok(first.every((delta) => delta.nodeId === "streamer#1"), JSON.stringify(first));
    assert.ok(second.every((delta) => delta.nodeId === "streamer#2"), JSON.stringify(second));
  });
});

// The real worker streams only through the scripted transport, which SDK CI builds without.
const streamingBinary = process.env.ORNO_STREAMING_BINARY;
const skipReal = streamingBinary ? false : "set ORNO_STREAMING_BINARY to a worker built with --features test-transport";

function realPlan({ outputSchema } = {}) {
  const helper = {
    model: "m",
    provider: "openai",
    allowed_tools: [],
    policy: {
      max_iterations: 1, max_total_tokens: 100_000, max_tool_calls: 1, max_subagent_depth: 0,
      allow_mutations: false, allow_network: false, max_parse_retries: 0,
    },
  };
  if (outputSchema) helper.output_schema = outputSchema;
  return { budget: { max_agent_calls: 1, timeout_secs: 30 }, agents: { helper } };
}

// Runs one streamed `helper` call on the real worker with `response` as the scripted model turn.
async function streamOnRealWorker(t, plan, response, secrets = {}) {
  const dir = tempDir(t);
  const tape = join(dir, "responses.json");
  writeFileSync(tape, JSON.stringify([response]));
  const workerEnv = {
    PATH: process.env.PATH ?? "",
    ORNO_TEST_LLM_TRANSPORT: "scripted",
    ORNO_TEST_SCRIPTED_TAPE: tape,
  };
  const deltas = [];
  let text;
  process.env.ORNO_BINARY = streamingBinary;
  try {
    await run(() => plan, async (ctx) => {
      const answer = await ctx.agent.helper("Tell me the answer.", { onDelta: (delta) => deltas.push(delta) });
      text = answer.text;
    }, { cwd: dir, workerEnv, secrets });
    return { deltas, text };
  } finally {
    process.env.ORNO_BINARY = mockBinary;
  }
}

describe("onDelta against the real worker", () => {
  test("a plain single turn streams redacted deltas that join to the result text", { skip: skipReal, timeout: 30_000 },
    async (t) => {
      const secret = "s3cr3t-token-value";
      const response = {
        content: `Hello brave new world, the key is ${secret} and nothing else`,
        finish_reason: "stop",
        usage: { input_tokens: 1, output_tokens: 12, total_tokens: 13 },
      };
      const { deltas, text } = await streamOnRealWorker(t, realPlan(), response, { API_TOKEN: secret });
      assert.ok(deltas.length > 1, `expected several deltas, got ${JSON.stringify(deltas)}`);
      for (const delta of deltas) {
        assert.equal(delta.kind, "text");
        assert.equal(delta.nodeId, "helper#1");
        assert.equal(typeof delta.text, "string");
        assert.ok(!delta.text.includes(secret), delta.text);
      }
      const joined = deltas.map((delta) => delta.text).join("");
      assert.equal(joined, text);
      assert.ok(!joined.includes(secret), joined);
      // The worker's redaction marker is "***", as the Rust sdk_run streaming tests pin.
      assert.equal(joined, "Hello brave new world, the key is *** and nothing else");
    });

  test("structured output streams the model text while the result is the JSON answer", { skip: skipReal, timeout: 30_000 },
    async (t) => {
      const plan = realPlan({
        outputSchema: { type: "object", properties: { answer: { type: "string" } }, required: ["answer"] },
      });
      const response = {
        content: "Here it is",
        finish_reason: "tool_calls",
        tool_calls: [{ call_id: "respond", fn_name: "Respond", fn_arguments: { answer: "done" } }],
        usage: { input_tokens: 1, output_tokens: 4, total_tokens: 5 },
      };
      const { deltas, text } = await streamOnRealWorker(t, plan, response);
      assert.equal(deltas.map((delta) => delta.text).join(""), "Here it is");
      assert.deepEqual(JSON.parse(text), { answer: "done" });
    });
});
