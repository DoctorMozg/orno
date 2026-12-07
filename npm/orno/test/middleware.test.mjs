import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { test } from "node:test";
import { isReportedUsage, OrnoError, run } from "@doctormozg/orno";

const email = "test-contact@example.test";
const redactedEmail = "[REDACTED:EMAIL]";
const pii = { recognizers: [{ id: "email", kind: "email", action: "redact" }] };
const budget = { max_agent_calls: 1, timeout_secs: 15 };

test("native middleware protects command replies, events and worker settlement", async () => {
  const events = [];
  const result = await run(
    () => ({
      budget,
      middleware: { pii },
      commands: {
        contact: { argv: [process.execPath, "-e", "console.log(['test-contact', 'example.test'].join('@'))"] },
      },
    }),
    async (ctx) => {
      const { ok, stdout } = await ctx.cmd.contact();
      assert.equal(ok, true);
      return { reply: stdout.trim(), local: email };
    },
    { onEvent: ({ event }) => events.push(event) },
  );
  assert.deepEqual(result.output, { reply: redactedEmail, local: email });
  const finished = events.find((event) => event.type === "run_finished");
  assert.equal(finished?.ok, true);
  assert.deepEqual(finished.output, { reply: redactedEmail, local: redactedEmail });
  assert.ok(!JSON.stringify(events).includes(email));
});

test("native agent middleware protects structured SDK input and reports cache usage", async (t) => {
  const requests = [];
  const events = [];
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    requests.push({ url: request.url, body: Buffer.concat(chunks).toString("utf8") });
    response.writeHead(200, { "Content-Type": "application/json" });
    response.end(JSON.stringify({
      id: "fixture-completion",
      object: "chat.completion",
      model: "gpt-5-mini",
      choices: [{ index: 0, message: { role: "assistant", content: email }, finish_reason: "stop" }],
      usage: { prompt_tokens: 4, completion_tokens: 2, total_tokens: 6, prompt_tokens_details: { cached_tokens: 0 } },
    }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  const { port } = server.address();
  const plan = (action) => ({
    budget,
    middleware: { pii, cache_telemetry: {} },
    agents: {
      review: {
        model: "gpt-5-mini",
        provider: "openai",
        base_url: `http://127.0.0.1:${port}/v1`,
        headers: { authorization: "Bearer fixture-key" },
        middleware: { pii: { ...pii, fields: [{ id: "private", pointer: "/input/private", action }] } },
        policy: {
          max_iterations: 1, max_total_tokens: 8192, max_tool_calls: 0,
          max_subagent_depth: 0, allow_mutations: false, allow_network: false, on_parse_error: "fail",
        },
      },
    },
  });
  const input = { private: "internal fixture value", public: "keep me" };
  const review = (ctx) => ctx.agent.review("Summarize this test input", { input });
  const { output } = await run(() => plan("redact"), review, {
    onEvent: ({ event }) => events.push(event),
  });
  assert.equal(output.text, redactedEmail);
  assert.equal(requests.length, 1);
  assert.equal(requests[0].url, "/v1/chat/completions");
  assert.ok(requests[0].body.includes("keep me"));
  assert.ok(requests[0].body.includes("[REDACTED:FIELD]"));
  assert.ok(!requests[0].body.includes(input.private));
  const response = events.find((event) => event.type === "llm_response_received");
  assert.ok(isReportedUsage(response?.reported_usage));
  assert.deepEqual(response.reported_usage, {
    input_tokens: 4, output_tokens: 2, cache_read_tokens: 0, cache_write_tokens: null,
  });
  assert.ok(!JSON.stringify(events).includes(email));
  assert.ok(!JSON.stringify(events).includes(input.private));

  await run(() => plan("block"), async (ctx) => {
    await assert.rejects(review(ctx), (error) => error instanceof OrnoError && error.kind === "privacy_blocked");
  });
  assert.equal(requests.length, 1);
});
