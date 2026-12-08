import assert from "node:assert/strict";
import { once } from "node:events";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
          on_parse_error: "fail",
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
