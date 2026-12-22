import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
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
async function runLogged(t, callback, { capabilities, onEvent, secrets } = {}) {
  const path = join(tempDir(t), "frames.ndjson");
  const workerEnv = { ...process.env, ORNO_TEST_FRAME_LOG: path };
  if (capabilities !== undefined) workerEnv.ORNO_TEST_CAPABILITIES = capabilities;
  const result = await run(mockPlan, callback, {
    workerEnv, timeoutSecs: 5, ...(onEvent ? { onEvent } : {}), ...(secrets ? { secrets } : {}),
  });
  const frames = existsSync(path)
    ? readFileSync(path, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line))
    : [];
  return { result, frames, calls: frames.filter((frame) => frame.type === "call") };
}

// Collects OrnoWarning codes emitted while the test runs; emitWarning delivers on a later tick.
function captureWarnings(t) {
  const codes = [];
  // Everything a warning listener or stderr could print, to check that no secret reaches it.
  const texts = [];
  const messages = [];
  const listener = (warning) => {
    if (warning.name !== "OrnoWarning") return;
    codes.push(warning.code);
    messages.push(warning.message);
    texts.push([warning.message, warning.stack, warning.detail ?? ""].join("\n"));
  };
  process.on("warning", listener);
  t.after(() => process.off("warning", listener));
  return { codes, texts, messages, settle: () => new Promise((resolve) => setImmediate(resolve)) };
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

  test("a handler that aborts its own call sees no buffered or flushed delta, and a concurrent call completes",
    timeout, async (t) => {
      const warnings = captureWarnings(t);
      const seen = [];
      const other = [];
      const { result, frames } = await runLogged(t, async (ctx) => {
        const controller = new AbortController();
        const reply = ctx.agent.streamer("cancel-buffered", {
          signal: controller.signal,
          onDelta: (delta) => {
            seen.push({ ...delta, aborted: controller.signal.aborted });
            controller.abort();
          },
        });
        const concurrent = ctx.agent.streamer("two", { onDelta: (delta) => other.push(delta) });
        await assert.rejects(reply, (error) => {
          assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
          assert.equal(error.kind, "cancelled");
          assert.equal(error.node_id, "streamer#1");
          return true;
        });
        return (await concurrent).text;
      });
      await warnings.settle();
      assert.equal(result.output, "two done");
      // The mock buffered a second delta beside the first and flushed a third before the cancelled reply.
      assert.deepEqual(seen, [
        { kind: "text", text: chunksOf("cancel-buffered done")[0], nodeId: "streamer#1", aborted: false },
      ]);
      assert.deepEqual(other.map((delta) => delta.text), chunksOf("two done"));
      assert.ok(other.every((delta) => delta.nodeId === "streamer#2"), JSON.stringify(other));
      const calls = frames.filter((frame) => frame.type === "call");
      const cancels = frames.filter((frame) => frame.type === "cancel");
      assert.deepEqual(cancels, [{ type: "cancel", id: calls[0].id }]);
      assert.deepEqual(warnings.codes, []);
    });

  // Plain Errors only: a custom Error.name could itself be sensitive, so warnings need not echo it.
  const placeholderSecret = "placeholder-secret-value";
  for (const [label, handler, isError] of [
    ["throws an Error", () => { throw new Error(`token is ${placeholderSecret}`); }, true],
    ["returns a promise rejected with an Error", () => Promise.reject(new Error(`token is ${placeholderSecret}`)), true],
    ["throws a bare string", () => { throw `token is ${placeholderSecret}`; }, false],
  ]) {
    test(`a handler that ${label} holding a secret warns without the secret and later deltas and the call complete`,
      timeout, async (t) => {
        const warnings = captureWarnings(t);
        const unhandled = [];
        const onUnhandled = (reason) => unhandled.push(reason);
        process.on("unhandledRejection", onUnhandled);
        t.after(() => process.off("unhandledRejection", onUnhandled));
        const seen = [];
        const { result } = await runLogged(t, async (ctx) => {
          const answer = await ctx.agent.streamer("leaky", {
            onDelta: (delta) => {
              seen.push(delta.text);
              return handler();
            },
          });
          return answer.text;
        }, { secrets: { API_TOKEN: placeholderSecret } });
        await warnings.settle();
        await warnings.settle();
        assert.equal(result.output, "leaky done");
        assert.deepEqual(seen, chunksOf("leaky done"), "every delta still reaches the handler");
        assert.equal(unhandled.length, 0, "the SDK must handle the handler's failure");
        assert.ok(warnings.messages.length > 0, "no OrnoWarning was emitted");
        assert.ok(warnings.codes.every((code) => code === "ORNO_ON_DELTA_ERROR"), warnings.codes.join(","));
        // Failure messages below never print warning text, so a leak cannot reach the test output.
        const secretBytes = Buffer.from(placeholderSecret);
        for (const [index, text] of warnings.texts.entries()) {
          assert.ok(!Buffer.from(text).includes(secretBytes), `warning ${index} contains the secret bytes`);
        }
        for (const [index, message] of warnings.messages.entries()) {
          assert.ok(message.includes("streamer#1"), `warning ${index} message does not name the call`);
          if (isError) assert.ok(/\bError\b/.test(message), `warning ${index} message does not name the Error category`);
        }
      });
  }

  for (const [label, onDelta] of [["an async generator function", async function* () {}],
    ["a generator function", function* () {}]]) {
    test(`onDelta as ${label} throws TypeError without sending the call`, timeout, async (t) => {
      const { result, calls } = await runLogged(t, async (ctx) => {
        await assert.rejects(async () => ctx.agent.streamer("hi", { onDelta }), TypeError);
        return (await ctx.agent.echo("still works")).text;
      });
      assert.equal(result.output, "echo");
      assert.deepEqual(calls.map((call) => call.name), ["echo"]);
    });
  }

  for (const [label, onDelta, refused] of [
    ["a generator with a spoofed tag", Object.defineProperty(function* () {}, Symbol.toStringTag, {
      value: "Function",
    }), "a generator function"],
    ["an async generator with a spoofed tag", Object.defineProperty(async function* () {}, Symbol.toStringTag, {
      value: "Function",
    }), "an async generator function"],
    ["a bound async function", (async function () {}).bind(null), "an async function"],
    ["a bound generator function", (function* () {}).bind(null), "a generator function"],
    ["a bound async generator function", (async function* () {}).bind(null), "an async generator function"],
  ]) {
    test(`onDelta rejects ${label} before dispatch`, timeout, async (t) => {
      const { result, calls } = await runLogged(t, async (ctx) => {
        await assert.rejects(async () => ctx.agent.streamer("hi", { onDelta }), (error) => {
          assert.ok(error instanceof TypeError);
          assert.equal(error.message, `onDelta must be a synchronous function, not ${refused}`);
          return true;
        });
        return (await ctx.agent.echo("still works")).text;
      });
      assert.equal(result.output, "echo");
      assert.deepEqual(calls.map((call) => call.name), ["echo"]);
    });
  }

  for (const [label, handler] of [
    ["a synchronous function with a misleading tag", (seen) => Object.defineProperty(function (delta) {
      seen.push(delta.text);
    }, Symbol.toStringTag, { value: "GeneratorFunction" })],
    ["a bound synchronous function", (seen) => function (delta) { this.push(delta.text); }.bind(seen)],
    ["a synchronous arrow function", (seen) => (delta) => seen.push(delta.text)],
  ]) {
    test(`${label} receives every delta`, timeout, async (t) => {
      const seen = [];
      const onDelta = handler(seen);
      const { result } = await runLogged(t, async (ctx) => (
        await ctx.agent.streamer("sync", { onDelta })
      ).text);
      assert.equal(result.output, "sync done");
      assert.deepEqual(seen, chunksOf("sync done"));
    });
  }

  for (const [label, makeThenable, expectedGetterReads] of [
    ["a getter-backed thenable", (then, read) => ({
      get then() { return read() === 1 ? then : undefined; },
    }), 1],
    ["a callable thenable", (then) => Object.assign(() => {}, { then }), 0],
    ["an array thenable", (then) => Object.assign([], { then }), 0],
  ]) {
    test(`${label} handles its backing rejection and later deltas and calls complete`, timeout, async (t) => {
      const warnings = captureWarnings(t);
      const unhandled = [];
      const onUnhandled = (reason) => unhandled.push(reason);
      process.on("unhandledRejection", onUnhandled);
      t.after(() => process.off("unhandledRejection", onUnhandled));
      const seen = [];
      const receivers = [];
      let thenable;
      let reads = 0;
      const { result } = await runLogged(t, async (ctx) => {
        const answer = await ctx.agent.streamer("thenable", {
          onDelta: (delta) => {
            seen.push(delta.text);
            if (seen.length > 1) return;
            const backing = Promise.reject(new Error(`token is ${placeholderSecret}`));
            function then(resolve, reject) {
              receivers.push(this);
              return backing.then(resolve, reject);
            }
            thenable = makeThenable(then, () => ++reads);
            return thenable;
          },
        });
        const echo = await ctx.agent.echo("after");
        return `${answer.text}|${echo.text}`;
      }, { secrets: { API_TOKEN: placeholderSecret } });
      await warnings.settle();
      assert.equal(result.output, "thenable done|echo");
      assert.deepEqual(seen, chunksOf("thenable done"));
      assert.equal(reads, expectedGetterReads, "unexpected number of then getter reads");
      assert.equal(receivers.length, 1, "the SDK invokes then once");
      assert.equal(receivers[0] === thenable, true, "then receives the original thenable as this");
      assert.equal(unhandled.length, 0, "the SDK must handle the backing rejection");
      assert.ok(warnings.codes.every((code) => code === "ORNO_ON_DELTA_ERROR"));
      assert.ok(warnings.messages.some((message) => message.includes("streamer#1") && message.includes("(Error)")),
        "expected a warning for the backing rejection");
      assert.ok(warnings.texts.every((text) => !text.includes(placeholderSecret)), "a warning contains the secret");
    });
  }

  for (const resolvesToSelf of [true, false]) {
    const target = resolvesToSelf ? "itself" : "another thenable";
    test(`a thenable that resolves to ${target} is observed once without following the resolution`, timeout, async (t) => {
      const warnings = captureWarnings(t);
      const seen = [];
      let reads = 0;
      let calls = 0;
      let nestedReads = 0;
      const nested = {
        get then() {
          nestedReads += 1;
          return (_resolve, reject) => reject(new Error("the nested value must not be observed"));
        },
      };
      const thenable = {
        get then() {
          reads += 1;
          // Stop a recursive observer from starving the test runner's timeout.
          if (reads > 2) return undefined;
          return (resolve) => {
            calls += 1;
            resolve(resolvesToSelf ? thenable : nested);
          };
        },
      };
      const { result } = await runLogged(t, async (ctx) => (
        await ctx.agent.streamer("resolve", {
          onDelta: (delta) => {
            seen.push(delta.text);
            if (seen.length === 1) return thenable;
          },
        })
      ).text);

      await warnings.settle();
      assert.equal(result.output, "resolve done");
      assert.deepEqual(seen, chunksOf("resolve done"));
      assert.equal(reads, 1, "the returned thenable's getter is read once");
      assert.equal(calls, 1, "the returned thenable's method is called once");
      assert.equal(nestedReads, 0, "the fulfillment value is ignored");
      assert.deepEqual(warnings.codes, ["ORNO_ON_DELTA_ERROR"]);
      assert.match(warnings.messages[0], /onDelta returned a promise/);
    });
  }

  for (const [label, then, rejectionWarnings] of [
    ["rejects", (_resolve, reject) => reject(new Error("callback failed")), ["ORNO_ON_DELTA_ERROR"]],
    ["fulfills before trying to reject", (resolve, reject) => {
      resolve("done");
      reject(new Error("late rejection"));
    }, []],
    ["stays pending", () => {}, []],
  ]) {
    test(`a thenable that ${label} leaves delta delivery and run completion independent of settlement`,
      timeout, async (t) => {
        const warnings = captureWarnings(t);
        const seen = [];
        let calls = 0;
        const { result } = await runLogged(t, async (ctx) => (
          await ctx.agent.streamer("settle", {
            onDelta: (delta) => {
              seen.push(delta.text);
              if (seen.length === 1) return {
                then(resolve, reject) {
                  calls += 1;
                  then(resolve, reject);
                },
              };
            },
          })
        ).text);

        await warnings.settle();
        assert.equal(result.output, "settle done");
        assert.deepEqual(seen, chunksOf("settle done"));
        assert.equal(calls, 1);
        assert.deepEqual(warnings.codes, ["ORNO_ON_DELTA_ERROR", ...rejectionWarnings]);
        assert.match(warnings.messages[0], /onDelta returned a promise/);
        if (rejectionWarnings.length > 0) assert.match(warnings.messages[1], /\(Error\)/);
      });
  }

  test("a synchronous onDelta returning a generator object neither iterates it nor warns", timeout, async (t) => {
    const warnings = captureWarnings(t);
    const seen = [];
    let iterations = 0;
    function* generate() {
      iterations += 1;
      yield "unused";
    }
    const { result } = await runLogged(t, async (ctx) => (
      await ctx.agent.streamer("generate", {
        onDelta: (delta) => {
          seen.push(delta.text);
          return generate();
        },
      })
    ).text);

    await warnings.settle();
    assert.equal(result.output, "generate done");
    assert.deepEqual(seen, chunksOf("generate done"));
    assert.equal(iterations, 0);
    assert.deepEqual(warnings.codes, []);
  });
});

// The real worker streams only through the scripted transport, which SDK CI builds without.
const streamingBinary = process.env.ORNO_STREAMING_BINARY;
const skipReal = streamingBinary ? false : "set ORNO_STREAMING_BINARY to a worker built with --features test-transport";

const realReasoning = [
  { type: "text", text: "weigh the greeting first" },
  { type: "signature", signature: "sig-greeting" },
];
const realRawBlock = { provider: "openai", model: "m", data: { type: "web_search_call", id: "ws_1", status: "completed" } };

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
  let transcript;
  process.env.ORNO_BINARY = streamingBinary;
  try {
    await run(() => plan, async (ctx) => {
      const answer = await ctx.agent.helper("Tell me the answer.", { onDelta: (delta) => deltas.push(delta) });
      text = answer.text;
      transcript = answer.transcript;
    }, { cwd: dir, workerEnv, secrets });
    return { deltas, text, transcript };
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
        reasoning: realReasoning,
        raw_blocks: [realRawBlock],
        usage: { input_tokens: 1, output_tokens: 12, total_tokens: 13 },
      };
      const { deltas, text, transcript } = await streamOnRealWorker(t, realPlan(), response, { API_TOKEN: secret });
      assert.deepEqual(transcript.find((message) => message.role === "assistant"), {
        role: "assistant", content: text, reasoning: realReasoning, raw: [realRawBlock],
      });
      assert.ok(deltas.every((delta) => !delta.text.includes("weigh the greeting")), JSON.stringify(deltas));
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

// A loopback gate for the scripted transport, which holds a streamed answer after its first chunk
// until a byte arrives; closing the sockets ends the worker's wait instead.
async function openGate(t) {
  const sockets = new Set();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const close = () => {
    for (const socket of sockets) socket.destroy();
    server.close();
  };
  t.after(close);
  return { address: `127.0.0.1:${server.address().port}`, close };
}

// Runs `callback` on the real worker with `responses` as the scripted model turns, in pop order.
async function runOnRealWorker(t, plan, responses, callback, { secrets = {}, env = {} } = {}) {
  const dir = tempDir(t);
  const tape = join(dir, "responses.json");
  writeFileSync(tape, JSON.stringify(responses));
  const workerEnv = {
    PATH: process.env.PATH ?? "",
    ORNO_TEST_LLM_TRANSPORT: "scripted",
    ORNO_TEST_SCRIPTED_TAPE: tape,
    ...env,
  };
  process.env.ORNO_BINARY = streamingBinary;
  try {
    return await run(() => plan, callback, { cwd: dir, workerEnv, secrets });
  } finally {
    process.env.ORNO_BINARY = mockBinary;
  }
}

const turn = (content) => ({
  content, finish_reason: "stop", usage: { input_tokens: 1, output_tokens: 4, total_tokens: 5 },
});

describe("onDelta cancellation against the real worker", () => {
  const plan = () => ({ ...realPlan(), budget: { max_agent_calls: 2, timeout_secs: 30 } });

  // The gate holds after the first chunk "πλζ" (6 bytes). The secret "~" gives the redactor a 3-byte
  // window, so only "π" is visible before the gate and "λζ" is flushed before the cancelled reply.
  test("a handler that aborts its held call on the first delta sees no flushed delta, and a concurrent call completes",
    { skip: skipReal, timeout: 30_000 }, async (t) => {
      const gate = await openGate(t);
      const seen = [];
      let concurrentText;
      await runOnRealWorker(t, plan(), [turn("πλζ and the rest"), turn("Concurrent answer")],
        async (ctx) => {
          const controller = new AbortController();
          let concurrent;
          const reply = ctx.agent.helper("Stream, then stop.", {
            signal: controller.signal,
            onDelta: (delta) => {
              seen.push({ ...delta, aborted: controller.signal.aborted });
              // The streamed call popped its turn before the gate, so this call gets the second one.
              concurrent ??= ctx.agent.helper("Answer plainly.");
              controller.abort();
            },
          });
          await assert.rejects(reply, (error) => {
            assert.ok(error instanceof OrnoError, `expected an OrnoError, got ${error?.name}: ${error?.message}`);
            assert.equal(error.kind, "cancelled");
            assert.equal(error.node_id, "helper#1");
            return true;
          });
          gate.close();
          assert.ok(concurrent, "onDelta never fired");
          concurrentText = (await concurrent).text;
        }, { secrets: { API_TOKEN: "~" }, env: { ORNO_TEST_SCRIPTED_STREAM_GATE: gate.address } });
      assert.deepEqual(seen, [{ kind: "text", text: "π", nodeId: "helper#1", aborted: false }]);
      assert.equal(concurrentText, "Concurrent answer");
    });

  test("a structural signal stops deltas as soon as it reports aborted, before listener notification",
    { skip: skipReal, timeout: 30_000 }, async (t) => {
      const warnings = captureWarnings(t);
      const seen = [];
      const listeners = new Set();
      const signal = {
        aborted: false,
        addEventListener(_type, listener) { listeners.add(listener); },
        removeEventListener(_type, listener) { listeners.delete(listener); },
      };
      const { output } = await runOnRealWorker(t, plan(), [turn("One very short answer")], async (ctx) => {
        const reply = ctx.agent.helper("Stream the answer.", {
          signal,
          onDelta: (delta) => {
            seen.push({ ...delta, aborted: signal.aborted });
            // Leave the listener unnotified so later frames exercise the signal state check.
            signal.aborted = true;
          },
        });
        assert.equal(listeners.size, 1);
        return (await reply).text;
      });

      await warnings.settle();
      assert.equal(output, "One very short answer");
      assert.deepEqual(seen, [{ kind: "text", text: "One", nodeId: "helper#1", aborted: false }]);
      assert.equal(listeners.size, 0);
      assert.deepEqual(warnings.codes, []);
    });
});
