import assert from "node:assert/strict";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { addAbortSignal } from "node:stream";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { OrnoError, run } from "../dist/index.js";
import { FakeLlm } from "../dist/testing.js";

// The fake is only useful against the real worker, so never fall back to mock-engine.mjs;
// skip instead, since release CI runs `npm test` without a built binary.
const binaryName = process.platform === "win32" ? "orno.exe" : "orno";
const builtBinary = fileURLToPath(new URL(`../../../target/debug/${binaryName}`, import.meta.url));
if (!process.env.ORNO_BINARY && existsSync(builtBinary)) process.env.ORNO_BINARY = builtBinary;
const skip = process.env.ORNO_BINARY ? false : "build target/debug/orno first or set ORNO_BINARY";

const MODEL = "claude-test";
// genai reads Anthropic usage counts as i32, so larger values turn into 0.
const INT32_MAX = 2 ** 31 - 1;
// The fake needs no API key; keep any key in the developer's shell away from the worker.
const workerEnv = { ...process.env };
delete workerEnv.ANTHROPIC_API_KEY;

function fakePlan(baseUrl, { maxAgentCalls = 1 } = {}) {
  return {
    budget: { max_agent_calls: maxAgentCalls, timeout_secs: 30 },
    agents: {
      helper: {
        provider: "anthropic",
        model: MODEL,
        base_url: baseUrl,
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
  };
}

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-fake-llm-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

async function ask(plan, prompt, cwd) {
  let result;
  await run(
    () => plan,
    async (ctx) => {
      result = await ctx.agent.helper(prompt);
    },
    { cwd, workerEnv },
  );
  return result;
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

function blocksOf(message, type) {
  return Array.isArray(message.content) ? message.content.filter((block) => block.type === type) : [];
}

test("fake LLM returns canned text and records the request", { skip }, async (t) => {
  const fake = await withFake(t);
  const prompt = "Say hello to the test.";
  fake.reply({ text: "hello from fake" });

  const result = await ask(fakePlan(fake.baseUrl), prompt, tempDir(t));

  assert.equal(result.text, "hello from fake");
  assert.equal(fake.requests.length, 1);
  assert.equal(fake.requests[0].model, MODEL);
  const [first] = fake.requests[0].messages;
  assert.equal(first.role, "user");
  assert.ok(textOf(first.content).includes(prompt));
});

test("fake LLM scripts a tool call then a text reply", { skip }, async (t) => {
  const fake = await withFake(t);
  const cwd = tempDir(t);
  writeFileSync(join(cwd, "notes.txt"), "the secret word is pelican\n");
  const plan = fakePlan(fake.baseUrl);
  plan.agents.helper.allowed_tools = ["Read"];
  plan.agents.helper.policy.roots = [cwd];
  // No `id`: the fake generates one, and the tool result must echo it back.
  fake.reply({ toolCalls: [{ name: "Read", input: { path: "notes.txt" } }] });
  fake.reply({ text: "the word was pelican" });

  const result = await ask(plan, "What is the secret word?", cwd);

  assert.equal(result.text, "the word was pelican");
  assert.equal(fake.requests.length, 2);
  const [assistant, toolTurn] = fake.requests[1].messages.slice(-2);
  const uses = blocksOf(assistant, "tool_use");
  assert.equal(uses.length, 1);
  const [toolUse] = uses;
  assert.equal(toolUse.name, "Read");
  assert.equal(typeof toolUse.id, "string");
  assert.ok(toolUse.id.length > 0);
  const results = blocksOf(toolTurn, "tool_result");
  assert.deepEqual(results.map((block) => block.tool_use_id), [toolUse.id]);
  assert.ok(textOf(results[0].content).includes("the secret word is pelican"));
});

test("fake LLM usage reaches the agent result", { skip }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ text: "counted", usage: { input_tokens: 11, output_tokens: 7 } });

  const { usage } = await ask(fakePlan(fake.baseUrl), "Count.", tempDir(t));

  assert.deepEqual([usage.input_tokens, usage.output_tokens], [11, 7]);
});

// A valid usage block with one field, or one `cache_creation.<key>`, set to `value`.
function usageWith(field, value) {
  const [parent, child] = field.split(".");
  return { input_tokens: 1, output_tokens: 1, [parent]: child === undefined ? value : { [child]: value } };
}

function escapeRegExp(text) {
  return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

// A bare `cache_creation` must not match a message naming only `cache_creation_input_tokens`.
function fieldPattern(field) {
  return field === "cache_creation" ? /cache_creation(?!_)/ : new RegExp(escapeRegExp(field));
}

// JSON.stringify(NaN) is "null", which would make test names ambiguous.
function describeValue(value) {
  return Number.isNaN(value) ? "NaN" : JSON.stringify(value);
}

const badUsageCases = [
  ["cache_read_input_tokens", true],
  ["cache_read_input_tokens", "5"],
  ["cache_read_input_tokens", -1],
  ["cache_read_input_tokens", 1.5],
  ["cache_read_input_tokens", Number.NaN],
  ["cache_read_input_tokens", INT32_MAX + 1],
  ["cache_creation_input_tokens", true],
  ["cache_creation_input_tokens", INT32_MAX + 1],
  ["cache_creation.ephemeral_5m_input_tokens", true],
  ["cache_creation.ephemeral_5m_input_tokens", "5"],
  ["cache_creation.ephemeral_5m_input_tokens", -1],
  ["cache_creation.ephemeral_5m_input_tokens", 1.5],
  ["cache_creation.ephemeral_5m_input_tokens", INT32_MAX + 1],
  ["cache_creation.ephemeral_1h_input_tokens", -1],
  ["cache_creation.ephemeral_1h_input_tokens", INT32_MAX + 1],
  ["cache_creation", [1]],
  ["cache_creation", 5],
  ["input_tokens", INT32_MAX + 1],
  ["output_tokens", INT32_MAX + 1],
];

for (const [field, value] of badUsageCases) {
  test(`fake LLM reply rejects usage ${field} = ${describeValue(value)} naming the field`, async (t) => {
    const fake = await withFake(t);
    assert.throws(() => fake.reply({ text: "x", usage: usageWith(field, value) }), {
      name: "TypeError",
      message: fieldPattern(field),
    });
  });
}

test("fake LLM reply accepts usage counts at the int32 bounds", async (t) => {
  const fake = await withFake(t);
  for (const count of [0, INT32_MAX]) {
    fake.reply({
      text: "x",
      usage: {
        input_tokens: count,
        output_tokens: count,
        cache_creation_input_tokens: count,
        cache_read_input_tokens: count,
        cache_creation: { ephemeral_5m_input_tokens: count, ephemeral_1h_input_tokens: count },
      },
    });
  }
});

test("fake LLM full usage block reaches the agent result", { skip }, async (t) => {
  const fake = await withFake(t);
  fake.reply({
    text: "counted",
    usage: {
      input_tokens: 11,
      output_tokens: 7,
      cache_creation_input_tokens: 3,
      cache_read_input_tokens: 2,
      cache_creation: { ephemeral_5m_input_tokens: 1, ephemeral_1h_input_tokens: 2 },
    },
  });

  const { usage } = await ask(fakePlan(fake.baseUrl), "Count.", tempDir(t));

  // genai folds both cache counts into the prompt side: 11 + 3 + 2.
  assert.deepEqual([usage.input_tokens, usage.output_tokens], [16, 7]);
});

test("fake LLM exhausted queue fails the call naming the fake", { skip }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ text: "only one" });
  let first;
  let failure;

  await run(
    () => fakePlan(fake.baseUrl, { maxAgentCalls: 2 }),
    async (ctx) => {
      first = await ctx.agent.helper("First.");
      // orno retries the fake's HTTP 500 a few times before giving up.
      failure = await ctx.agent.helper("Second.").then(
        () => assert.fail("the second call should fail with an empty queue"),
        (error) => error,
      );
    },
    { cwd: tempDir(t), workerEnv },
  );

  assert.equal(first.text, "only one");
  assert.ok(failure instanceof OrnoError, `expected OrnoError, got ${failure}`);
  const text = `${failure.message} ${JSON.stringify(failure.details)}`;
  assert.match(text, /FakeLlm/);
});

test("fake LLM binds loopback and stops listening on close", { skip }, async () => {
  const fake = await FakeLlm.start();
  let port;
  let open;
  // Close in finally so a failed assertion cannot leave the server holding the event loop.
  try {
    const url = new URL(fake.baseUrl);
    assert.equal(url.protocol, "http:");
    assert.equal(url.hostname, "127.0.0.1");
    port = Number(url.port);
    assert.ok(port > 0);
    open = connect(port, "127.0.0.1");
    await once(open, "connect");
  } finally {
    open?.destroy();
    await fake.close();
  }

  // `once` rejects on an "error" event, so a regressed close() fails here instead of hanging.
  const closed = connect(port, "127.0.0.1");
  try {
    await assert.rejects(once(closed, "connect"), { code: "ECONNREFUSED" });
  } finally {
    closed.destroy();
  }
});

function postFixture(fake, body, headers = {}) {
  return fetch(`${fake.baseUrl}/messages`, {
    method: "POST",
    body,
    headers: { "content-type": "application/json", ...headers },
    signal: AbortSignal.timeout(5_000),
  });
}

test("fake LLM streams Unicode deltas and usage through the worker", { skip, timeout: 35_000 }, async (t) => {
  const fake = await withFake(t);
  const text = "Café 世界 👋";
  const deltas = [];
  fake.reply({ text, usage: { input_tokens: 11, output_tokens: 7 } });

  const { output: result } = await run(
    () => fakePlan(fake.baseUrl),
    async (ctx) => ctx.agent.helper("Greet.", { onDelta: (delta) => deltas.push(delta) }),
    { cwd: tempDir(t), workerEnv, signal: t.signal },
  );

  assert.equal(result.text, text);
  assert.ok(deltas.length > 0);
  assert.ok(deltas.every((delta) => delta.kind === "text" && delta.nodeId === "helper#1"));
  assert.equal(deltas.map((delta) => delta.text).join(""), text);
  assert.deepEqual([result.usage.input_tokens, result.usage.output_tokens], [11, 7]);
  assert.equal(fake.requests.length, 1);
  assert.equal(fake.requests[0].stream, true);
  assert.equal(fake.pendingReplies, 0);
});

test("fake LLM streams ordered Anthropic text and tool blocks", async (t) => {
  const fake = await withFake(t);
  const text = "Prépare 🧪";
  const input = { label: "東京" };
  const body = { model: MODEL, stream: true };
  fake.reply({
    text,
    toolCalls: [{ id: "toolu_test", name: "lookup", input }],
    usage: { input_tokens: 8, output_tokens: 3 },
  });

  const response = await postFixture(fake, JSON.stringify(body));
  assert.equal(response.status, 200);
  assert.match(response.headers.get("content-type") ?? "", /^text\/event-stream\b/);
  const frames = (await response.text()).trim().split(/\r?\n\r?\n/).map((frame) => {
    const [event, data] = frame.split(/\r?\n/);
    const payload = JSON.parse(data.replace(/^data: /, ""));
    assert.equal(event, `event: ${payload.type}`);
    return payload;
  });
  const [start, ...afterStart] = frames;
  const [finish, stop] = afterStart.slice(-2);
  const blocks = afterStart.slice(0, -2);
  const [textStart, ...afterTextStart] = blocks;
  const toolStartAt = afterTextStart.findIndex((frame) => frame.type === "content_block_start");
  assert.ok(toolStartAt > 1);
  const [toolStart, ...afterToolStart] = afterTextStart.slice(toolStartAt);
  const textFrames = afterTextStart.slice(0, toolStartAt);
  const toolFrames = afterToolStart;
  assert.equal(start.type, "message_start");
  assert.deepEqual(start.message.content, []);
  assert.equal(start.message.usage.input_tokens, 8);
  assert.deepEqual([textStart.type, textStart.index, textStart.content_block.type], ["content_block_start", 0, "text"]);
  assert.deepEqual([toolStart.index, toolStart.content_block.type, toolStart.content_block.id, toolStart.content_block.name], [1, "tool_use", "toolu_test", "lookup"]);
  for (const [index, blockFrames, deltaType] of [[0, textFrames, "text_delta"], [1, toolFrames, "input_json_delta"]]) {
    const blockStop = blockFrames.pop();
    assert.deepEqual([blockStop.type, blockStop.index], ["content_block_stop", index]);
    assert.ok(blockFrames.length > 0);
    assert.ok(blockFrames.every((frame) => frame.index === index &&
      frame.type === "content_block_delta" && frame.delta.type === deltaType));
  }
  assert.equal((textStart.content_block.text ?? "") + textFrames.map((frame) => frame.delta.text).join(""), text);
  assert.deepEqual(JSON.parse(toolFrames.map((frame) => frame.delta.partial_json).join("")), input);
  assert.deepEqual([finish.type, finish.delta.stop_reason, finish.usage.output_tokens, stop.type],
    ["message_delta", "tool_use", 3, "message_stop"]);
  assert.deepEqual(fake.requests, [body]);
});

test("fake LLM serves typed HTTP errors and success from one queue", async (t) => {
  const fake = await withFake(t);
  const first = { model: MODEL, messages: [{ role: "user", content: "First" }], stream: true };
  const second = { model: MODEL, messages: [{ role: "user", content: "Second" }] };
  assert.equal(fake.pendingReplies, 0);
  fake.replyError({ status: 401, type: "authentication_error", message: "fixture says no" });
  fake.reply({ text: "accepted" });
  assert.equal(fake.pendingReplies, 2);

  const rejected = await postFixture(fake, JSON.stringify(first));
  assert.equal(rejected.status, 401);
  assert.deepEqual(await rejected.json(), {
    type: "error",
    error: { type: "authentication_error", message: "fixture says no" },
  });
  assert.equal(fake.pendingReplies, 1);
  assert.deepEqual(fake.requests, [first]);

  const accepted = await postFixture(fake, JSON.stringify(second));
  assert.equal(accepted.status, 200);
  assert.deepEqual((await accepted.json()).content, [{ type: "text", text: "accepted" }]);
  assert.equal(fake.pendingReplies, 0);
  assert.deepEqual(fake.requests, [first, second]);
});

test("fake LLM authentication failure does not consume the next worker reply", { skip, timeout: 35_000 }, async (t) => {
  const fake = await withFake(t);
  const failures = [];
  const prompts = ["First.", "Second."];
  fake.replyError({ status: 401, type: "authentication_error", message: "fixture says no" });
  fake.reply({ text: "accepted" });

  const { output: result } = await run(
    () => fakePlan(fake.baseUrl, { maxAgentCalls: 2 }),
    async (ctx) => {
      await assert.rejects(ctx.agent.helper(prompts[0]), OrnoError);
      assert.equal(fake.pendingReplies, 1);
      assert.equal(fake.requests.length, 1);
      return ctx.agent.helper(prompts[1]);
    },
    {
      cwd: tempDir(t),
      workerEnv,
      signal: t.signal,
      onEvent: ({ event }) => {
        if (event.type === "llm_request_failed") failures.push(event.failure.kind);
      },
    },
  );

  assert.equal(result.text, "accepted");
  assert.deepEqual(failures, ["auth_failed"]);
  assert.deepEqual(fake.requests.map((request) => request.model), [MODEL, MODEL]);
  assert.deepEqual(fake.requests.map((request) => textOf(request.messages[0].content)), prompts);
  assert.equal(fake.pendingReplies, 0);
});

for (const [label, body, headers, status] of [
  ["malformed JSON", "{", {}, 400],
  ["oversized JSON", JSON.stringify({ model: MODEL, padding: "x".repeat(2 ** 20 + 1) }), {}, 413],
  ["oversized headers", "{}", { "x-test": "x".repeat(32 * 1024) }, 431],
]) {
  test(`fake LLM rejects ${label} without recording or consuming a reply`, async (t) => {
    const fake = await withFake(t);
    fake.reply({ text: "still queued" });

    const rejected = await postFixture(fake, body, headers);
    assert.equal(rejected.status, status);
    await rejected.text();
    assert.deepEqual(fake.requests, []);
    assert.equal(fake.pendingReplies, 1);

    const accepted = await postFixture(fake, JSON.stringify({ model: MODEL }));
    assert.deepEqual((await accepted.json()).content, [{ type: "text", text: "still queued" }]);
    assert.deepEqual(fake.requests, [{ model: MODEL }]);
    assert.equal(fake.pendingReplies, 0);
  });
}

test("fake LLM closes active sockets after a client drops a partial request", { timeout: 10_000 }, async (t) => {
  const fake = await withFake(t);
  fake.reply({ text: "still queued" });
  const port = Number(new URL(fake.baseUrl).port);
  const partial = "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{";
  const abandoned = connect(port, "127.0.0.1");
  try {
    await once(abandoned, "connect", { signal: t.signal });
    const closed = once(abandoned, "close", { signal: t.signal });
    abandoned.end(partial);
    abandoned.resume();
    await closed;
  } finally {
    abandoned.destroy();
  }

  const active = addAbortSignal(t.signal, connect(port, "127.0.0.1"));
  try {
    await once(active, "connect", { signal: t.signal });
    active.write("GET /fixture-probe HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
    let response = Buffer.alloc(0);
    let probeBody;
    for await (const chunk of active.iterator({ destroyOnReturn: false })) {
      response = Buffer.concat([response, chunk]);
      const headersEnd = response.indexOf("\r\n\r\n");
      if (headersEnd < 0) continue;
      const headers = response.subarray(0, headersEnd).toString("ascii");
      assert.match(headers, /^HTTP\/1\.1 404 /);
      const lengthHeader = /^content-length: (\d+)\r?$/im.exec(headers);
      assert.ok(lengthHeader, "the probe response must have a Content-Length");
      const body = response.subarray(headersEnd + 4);
      if (body.length < Number(lengthHeader[1])) continue;
      probeBody = body.toString("utf8");
      break;
    }
    assert.ok(probeBody, "the accepted connection must return the complete probe response");
    assert.equal(JSON.parse(probeBody).error.type, "not_found_error");

    active.write(partial);
    const closed = once(active, "close", { signal: t.signal }).catch((error) => {
      assert.equal(error.code, "ECONNRESET");
    });
    active.resume();
    await Promise.all([fake.close(), closed]);
    assert.deepEqual(fake.requests, []);
    assert.equal(fake.pendingReplies, 1);
  } finally {
    active.destroy();
  }
});
