import assert from "node:assert/strict";
import { ChildProcess } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import * as orno from "../dist/index.js";
import { EngineProcess } from "../dist/process.js";

const { OrnoError, run } = orno;
const mockBinary = fileURLToPath(new URL("./mock-engine.mjs", import.meta.url));
const timeout = { timeout: 10_000 };
const mockPlan = () => ({
  budget: { max_agent_calls: 4, timeout_secs: 30 },
  agents: { hooked: {}, echo: {}, streamer: {} },
});

function tempDir(t) {
  const dir = mkdtempSync(join(tmpdir(), "orno-hooks-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

async function withBinary(binary, callback) {
  const previous = process.env.ORNO_BINARY;
  process.env.ORNO_BINARY = binary;
  try {
    return await callback();
  } finally {
    if (previous === undefined) delete process.env.ORNO_BINARY;
    else process.env.ORNO_BINARY = previous;
  }
}

function mockWorker(t, env = {}) {
  const cwd = tempDir(t);
  const frameLog = join(cwd, "frames.ndjson");
  const spawnLog = join(cwd, "pid");
  const workerEnv = {
    PATH: process.env.PATH ?? "", ORNO_TEST_FRAME_LOG: frameLog, ORNO_TEST_SPAWN_LOG: spawnLog, ...env,
  };
  return {
    run: (callback, options = {}, plan = mockPlan) => withBinary(mockBinary, () => run(plan, callback, {
      cwd, workerEnv, signal: t.signal, ...options,
    })),
    spawned: () => existsSync(spawnLog),
    frames: () => existsSync(frameLog)
      ? readFileSync(frameLog, "utf8").trim().split("\n").map((line) => JSON.parse(line))
      : [],
  };
}

function observeSentFrameKinds(t) {
  const send = t.mock.method(EngineProcess.prototype, "send");
  return () => send.mock.calls.map(({ arguments: [frame] }) => frame.type);
}

const agentText = async (ctx) => (await ctx.agent.hooked("Look up Ada")).text;
const hookReplies = (frames) => frames.filter((frame) => frame.type === "hook_result");

for (const [workerLabel, env] of [["an older worker", { ORNO_TEST_CAPABILITIES: "absent" }], ["a hooks-capable worker", {}]]) {
  for (const [label, options] of [["omitted hooks", {}], ["an empty hooks registry", { hooks: {} }]]) {
    test(`${label} sends no hooks key and still works with ${workerLabel}`, timeout, async (t) => {
      const worker = mockWorker(t, env);

      const result = await worker.run(agentText, options);

      const frames = worker.frames();
      assert.equal(result.output, "hooked done");
      assert.equal(frames[0].type, "start");
      assert.equal(Object.hasOwn(frames[0], "hooks"), false);
      assert.deepEqual(hookReplies(frames), []);
    });
  }
}

test("an empty hooks registry preserves onDelta with a worker that only supports deltas", timeout, async (t) => {
  const worker = mockWorker(t, { ORNO_TEST_CAPABILITIES: '["deltas"]' });
  const deltas = [];

  const result = await worker.run(async (ctx) => (await ctx.agent.streamer("go on", {
    onDelta: (delta) => deltas.push(delta),
  })).text, { hooks: {} });

  assert.equal(result.output, "go on done");
  assert.deepEqual(deltas.map((delta) => delta.text), ["go ", "on ", "don", "e"]);
  assert.ok(deltas.every((delta) => delta.kind === "text" && delta.nodeId === "streamer#1"));
  const [start, call] = worker.frames();
  assert.equal(Object.hasOwn(start, "hooks"), false);
  assert.equal(call.stream, true);
});

test("all hooks receive the child context and full payloads and allow by replying without abort", timeout, async (t) => {
  const worker = mockWorker(t);
  const seen = {};
  const result = await worker.run(agentText, {
    secrets: { SIGNATURE: "hook-signature-fixture" },
    hooks: {
      beforeLlmCall: (...args) => { seen.beforeLlmCall = args; },
      beforeDispatch: (...args) => { seen.beforeDispatch = args; },
      afterResult: (...args) => { seen.afterResult = args; },
    },
  });

  const context = { nodeId: "hooked#1", agentName: "leaf", depth: 2, iteration: 3 };
  const lookup = { call_id: "lookup-7", fn_name: "callback_lookup", fn_arguments: { name: "Ada" } };
  assert.equal(result.output, "hooked done");
  assert.deepEqual(seen, {
    beforeLlmCall: [context, "summary"],
    beforeDispatch: [context, {
      content: "Looking up Ada", calls: [lookup],
      reasoning: [{ type: "signature", signature: "hook-signature-fixture" }],
      raw: [{ provider: "anthropic", model: "m", data: { type: "server_tool_use", id: "hook-signature-fixture" } }],
    }],
    afterResult: [context, lookup, {
      role: "tool_result", call_id: "lookup-7", content: "found Ada",
      images: [{ media_type: "image/png", data: "aGVsbG8=" }],
    }],
  });
  const frames = worker.frames();
  assert.deepEqual([...frames[0].hooks].sort(), ["after_result", "before_dispatch", "before_llm_call"]);
  assert.deepEqual(hookReplies(frames), [501, 502, 503].map((id) => ({ type: "hook_result", id })));
});

test("hooks receive model call kind other and tool results without images", timeout, async (t) => {
  const worker = mockWorker(t, { ORNO_TEST_HOOK_PAYLOADS: "other_without_images" });
  const seen = {};

  const result = await worker.run(agentText, {
    hooks: {
      beforeLlmCall: (...args) => { seen.beforeLlmCall = args; },
      afterResult: (...args) => { seen.afterResult = args; },
    },
  });

  const context = { nodeId: "hooked#1", agentName: "leaf", depth: 2, iteration: 3 };
  const lookup = { call_id: "lookup-7", fn_name: "callback_lookup", fn_arguments: { name: "Ada" } };
  assert.equal(result.output, "hooked done");
  assert.deepEqual(seen, {
    beforeLlmCall: [context, "other"],
    afterResult: [context, lookup, { role: "tool_result", call_id: "lookup-7", content: "found Ada" }],
  });
  const frames = worker.frames();
  assert.deepEqual([...frames[0].hooks].sort(), ["after_result", "before_llm_call"]);
  assert.deepEqual(hookReplies(frames), [{ type: "hook_result", id: 501 }, { type: "hook_result", id: 502 }]);
});

test("start lists only the registered hook and its async answer waits while other replies are read", timeout, async (t) => {
  const worker = mockWorker(t);
  let echo;
  const order = [];
  const result = await worker.run(async (ctx) => {
    echo = ctx.agent.echo;
    const answer = await agentText(ctx);
    order.push(answer);
    return answer;
  }, {
    hooks: {
      async beforeLlmCall() {
        await echo("first reply");
        await echo("second reply");
        order.push("hook completed");
      },
    },
  });

  assert.equal(result.output, "hooked done");
  assert.deepEqual(order, ["hook completed", "hooked done"]);
  const frames = worker.frames();
  assert.deepEqual(frames[0].hooks, ["before_llm_call"]);
  assert.deepEqual(frames.slice(1).map((frame) => frame.name ?? frame.type), [
    "hooked", "echo", "echo", "hook_result", "finish",
  ]);
  assert.deepEqual(hookReplies(frames), [{ type: "hook_result", id: 501 }]);
});

class ModelHook {
  constructor(calls) {
    this.calls = calls;
  }

  beforeLlmCall(ctx, kind) {
    this.calls.push([ctx.nodeId, kind]);
  }
}

for (const implementation of ["object", "class"]) {
  test(`a ${implementation} hook method receives its original receiver`, timeout, async (t) => {
    const worker = mockWorker(t);
    const calls = [];
    const objectHooks = {
      beforeLlmCall(ctx, kind) {
        assert.equal(this, objectHooks);
        calls.push([ctx.nodeId, kind]);
      },
    };
    const hooks = implementation === "class" ? new ModelHook(calls) : objectHooks;

    const result = await worker.run(agentText, { hooks });

    assert.equal(result.output, "hooked done");
    assert.deepEqual(calls, [["hooked#1", "summary"]]);
    assert.deepEqual(hookReplies(worker.frames()), [{ type: "hook_result", id: 501 }]);
  });
}

for (const outcome of ["allows", "aborts"]) {
  test(`a pending hook that ${outcome} after the run finishes sends no answer`, timeout, async (t) => {
    const worker = mockWorker(t);
    const attemptedFrameKinds = observeSentFrameKinds(t);
    const lifecycle = [];
    let enterHook;
    const hookEntered = new Promise((resolve) => { enterHook = resolve; });
    let releaseHook;
    const hookPending = new Promise((resolve) => { releaseHook = resolve; });

    const result = await worker.run(async (ctx) => {
      const call = agentText(ctx);
      return Promise.race([
        hookEntered.then(() => "hook entered"),
        call.then(() => "call resolved before hook", () => "call rejected before hook"),
      ]);
    }, {
      hooks: {
        async beforeLlmCall() {
          lifecycle.push("entered");
          enterHook();
          await hookPending;
          lifecycle.push("released");
          if (outcome === "aborts") throw new orno.HookAbort("late hook abort");
        },
      },
    });

    assert.equal(result.output, "hook entered");
    assert.deepEqual(lifecycle, ["entered"]);
    releaseHook();
    // Let the detached handler settle before checking attempted sends, including writes after stdin closed.
    await setImmediate();
    assert.deepEqual(lifecycle, ["entered", "released"]);
    assert.deepEqual(attemptedFrameKinds(), ["start", "call", "finish"]);
    assert.deepEqual(worker.frames().map((frame) => frame.type), ["start", "call", "finish"]);
  });
}

test("cancelling one call retires its in-flight hook and ignores its late result", timeout, async (t) => {
  const worker = mockWorker(t, { ORNO_TEST_CANCEL_HOOK: "1" });
  const attemptedFrameKinds = observeSentFrameKinds(t);
  const controller = new AbortController();
  let completeHook;
  const pending = new Promise((resolve) => { completeHook = resolve; });
  const result = await worker.run(async (ctx) => {
    await assert.rejects(ctx.agent.hooked("Look up Ada", { signal: controller.signal }), {
      name: "OrnoError", kind: "cancelled",
    });
    completeHook();
    await setImmediate();
    return "cancelled";
  }, {
    hooks: {
      async beforeLlmCall() {
        controller.abort();
        await pending;
      },
    },
  });
  assert.equal(result.output, "cancelled");
  assert.deepEqual(attemptedFrameKinds(), ["start", "call", "cancel", "finish"]);
});

test("HookAbort sends only the caller's reason and rejects that agent call", timeout, async (t) => {
  const worker = mockWorker(t);
  let abort;
  const result = await worker.run(async (ctx) => {
    await assert.rejects(ctx.agent.hooked("Look up Ada"), (error) => {
      assert.ok(error instanceof OrnoError);
      assert.equal(error.kind, "executor_error");
      assert.equal(error.node_id, "hooked#1");
      assert.match(error.message, /hook `before_dispatch` aborted the agent run: no$/);
      return true;
    });
    return (await ctx.agent.echo("continue the run")).text;
  }, {
    hooks: {
      beforeDispatch() {
        abort = new orno.HookAbort("no");
        throw abort;
      },
    },
  });

  assert.ok(abort instanceof Error);
  assert.equal(abort.name, "HookAbort");
  assert.equal(abort.reason, "no");
  assert.equal(result.output, "echo");
  assert.deepEqual(hookReplies(worker.frames()), [{ type: "hook_result", id: 501, abort: "no" }]);
});

test("a HookAbort getter is read once and cannot turn an abort into allow", timeout, async (t) => {
  const worker = mockWorker(t);
  let reasonReads = 0;
  const abort = new orno.HookAbort("stop");
  Object.defineProperty(abort, "reason", {
    get() { return ++reasonReads === 1 ? "stop" : undefined; },
  });

  const result = await worker.run(async (ctx) => {
    await assert.rejects(ctx.agent.hooked("Look up Ada"), { kind: "executor_error" });
    return "continued";
  }, { hooks: { beforeDispatch() { throw abort; } } });

  assert.equal(result.output, "continued");
  assert.equal(reasonReads, 1);
  assert.deepEqual(hookReplies(worker.frames()), [{ type: "hook_result", id: 501, abort: "stop" }]);
});

for (const [ErrorType, name] of [[Error, "Error"], [RangeError, "RangeError"]]) {
  test(`an unexpected ${name} from a hook is logged and fails the call closed`, timeout, async (t) => {
    const worker = mockWorker(t);
    const logged = [];
    const reason = `${name}: lookup hook failed`;
    t.mock.method(console, "error", (...args) => logged.push(args.map(String).join(" ")));

    await worker.run(async (ctx) => {
      await assert.rejects(ctx.agent.hooked("Look up Ada"), (error) => {
        assert.ok(error instanceof OrnoError);
        assert.equal(error.kind, "executor_error");
        assert.ok(error.message.endsWith(`hook \`after_result\` aborted the agent run: ${reason}`), error.message);
        return true;
      });
    }, {
      hooks: { async afterResult() { throw new ErrorType("lookup hook failed"); } },
    });

    assert.deepEqual(logged, ["Orno hook after_result threw. The agent call is aborted."]);
    assert.deepEqual(hookReplies(worker.frames()), [{ type: "hook_result", id: 501, abort: reason }]);
  });
}

test("a string thrown from a hook is logged and fails the call closed", timeout, async (t) => {
  const worker = mockWorker(t);
  const logged = [];
  const message = "lookup hook threw a string";
  let errorMessage;
  t.mock.method(console, "error", (...args) => logged.push(args.map(String).join(" ")));

  await worker.run(async (ctx) => {
    await assert.rejects(ctx.agent.hooked("Look up Ada"), (error) => {
      assert.ok(error instanceof OrnoError);
      assert.equal(error.kind, "executor_error");
      errorMessage = error.message;
      return true;
    });
  }, {
    hooks: { afterResult() { throw message; } },
  });

  assert.deepEqual(logged, ["Orno hook after_result threw. The agent call is aborted."]);
  const replies = hookReplies(worker.frames());
  assert.equal(replies.length, 1);
  const [reply] = replies;
  assert.equal(reply.id, 501);
  assert.equal(typeof reply.abort, "string");
  assert.ok(reply.abort.includes(message), reply.abort);
  assert.ok(errorMessage.endsWith(`hook \`after_result\` aborted the agent run: ${reply.abort}`), errorMessage);
});

for (const [label, capabilities] of [["no capability list", "absent"], ["only earlier capabilities", '["cancel", "deltas"]']]) {
  test(`a worker with ${label} rejects non-empty hooks before start`, timeout, async (t) => {
    const version = `${orno.version.split(".").slice(0, 2).join(".")}.999`;
    const worker = mockWorker(t, { ORNO_TEST_CAPABILITIES: capabilities, ORNO_TEST_READY_VERSION: version });
    const attemptedFrameKinds = observeSentFrameKinds(t);
    let callbackCalled = false;

    await assert.rejects(worker.run(() => { callbackCalled = true; }, { hooks: { beforeLlmCall() {} } }), (error) => {
      assert.ok(error instanceof OrnoError);
      assert.equal(error.kind, "protocol");
      assert.deepEqual(error.details, { kind: "protocol", capability: "hooks", worker_version: version });
      assert.ok(error.message.includes(version), error.message);
      assert.match(error.message, /upgrade orno/i);
      return true;
    });

    assert.equal(worker.spawned(), true);
    assert.equal(callbackCalled, false);
    assert.deepEqual(attemptedFrameKinds(), []);
    assert.deepEqual(worker.frames(), []);
  });
}

for (const [label, hooks, key] of [
  ["null", null, "hooks"],
  ["an array", [], "hooks"],
  ["an unknown key", { before_llm_call() {} }, "before_llm_call"],
  ["a non-function beforeLlmCall", { beforeLlmCall: true }, "beforeLlmCall"],
  ["a non-function beforeDispatch", { beforeDispatch: "allow" }, "beforeDispatch"],
  ["a non-function afterResult", { afterResult: null }, "afterResult"],
]) {
  test(`hooks as ${label} throw TypeError before spawning the worker`, timeout, async (t) => {
    const worker = mockWorker(t);
    const spawn = t.mock.method(ChildProcess.prototype, "spawn");
    let planCalled = false;
    let callbackCalled = false;
    const plan = () => { planCalled = true; return mockPlan(); };

    await assert.rejects(worker.run(() => { callbackCalled = true; }, { hooks }, plan), (error) => {
      assert.ok(error instanceof TypeError);
      assert.match(error.message, new RegExp(key));
      return true;
    });

    assert.equal(spawn.mock.callCount(), 0);
    assert.equal(worker.spawned(), false);
    assert.equal(planCalled, false);
    assert.equal(callbackCalled, false);
    assert.deepEqual(worker.frames(), []);
  });
}

const hookFrame = {
  type: "hook", id: 401, node_id: "hooked#1", agent_name: "hooked", depth: 0, iteration: 0,
};
const llmHook = { ...hookFrame, hook: "before_llm_call", llm_call: "turn" };

test("beforeDispatch preserves primitive JSON and requires fn_arguments", timeout, async (t) => {
  const call = { call_id: "lookup-7", fn_name: "callback_lookup" };
  const turn = {
    content: "Looking up Ada",
    calls: [{ ...call, fn_arguments: null }],
    reasoning: [{ type: "summary", text: "Look up the name" }],
    raw: [{ provider: "anthropic", model: "m", data: false }],
  };
  const frame = { ...hookFrame, hook: "before_dispatch", turn };
  const validWorker = mockWorker(t, { ORNO_TEST_HOOK_FRAME: JSON.stringify(frame) });
  const validSeen = [];

  const result = await validWorker.run(agentText, {
    hooks: { beforeDispatch: (...args) => { validSeen.push(args); } },
  });

  assert.equal(result.output, "hooked done");
  assert.deepEqual(validSeen, [[{ nodeId: "hooked#1", agentName: "hooked", depth: 0, iteration: 0 }, turn]]);

  const malformedFrame = { ...frame, turn: { ...turn, calls: [call] } };
  const malformedWorker = mockWorker(t, { ORNO_TEST_HOOK_FRAME: JSON.stringify(malformedFrame) });
  const malformedSeen = [];

  await assert.rejects(malformedWorker.run(agentText, {
    hooks: { beforeDispatch: (...args) => { malformedSeen.push(args); } },
  }), { name: "OrnoError", kind: "protocol", message: /malformed SDK frame/i });

  assert.deepEqual(malformedSeen, []);
});

test("a valid hook before started fails the run without running the registered handler", timeout, async (t) => {
  const worker = mockWorker(t, { ORNO_TEST_HOOK_FRAME: JSON.stringify(llmHook), ORNO_TEST_HOOK_BEFORE_STARTED: "1" });
  const attemptedFrameKinds = observeSentFrameKinds(t);
  const seen = [];

  await assert.rejects(worker.run(() => { seen.push("run callback"); }, {
    hooks: { beforeLlmCall: () => { seen.push("hook callback"); } },
  }), /\bhook\b.*\bbefore\s+(?:the\s+)?(?:run\s+)?[`"']?start(?:ed)?\b/i);

  assert.deepEqual(seen, []);
  assert.ok(!attemptedFrameKinds().includes("hook_result"));
  assert.deepEqual(worker.frames().map((frame) => frame.type), ["start"]);
});

test("a valid hook for an unregistered kind fails the run without answering it", timeout, async (t) => {
  const worker = mockWorker(t, { ORNO_TEST_HOOK_FRAME: JSON.stringify(llmHook) });
  const attemptedFrameKinds = observeSentFrameKinds(t);
  let dispatched = false;

  await assert.rejects(worker.run(agentText, {
    hooks: { beforeDispatch: () => { dispatched = true; } },
  }), /(?:unregistered|not registered|no (?:registered )?(?:handler|hook))/i);

  assert.equal(dispatched, false);
  assert.ok(!attemptedFrameKinds().includes("hook_result"));
  assert.deepEqual(worker.frames().map((frame) => frame.type), ["start", "call"]);
});

const malformedHooks = [
  ["invalid id", "beforeLlmCall", { ...llmHook, id: 1.5 }],
  ["invalid context", "beforeLlmCall", { ...llmHook, depth: -1 }],
  ["invalid model call kind", "beforeLlmCall", { ...llmHook, llm_call: "retry" }],
  ["malformed nested raw block", "beforeDispatch", {
    ...hookFrame, hook: "before_dispatch",
    turn: { content: "Looking up Ada", calls: [], reasoning: [], raw: [{ provider: "anthropic", model: "m" }] },
  }],
  ["a malformed proposed tool call", "beforeDispatch", {
    ...hookFrame, hook: "before_dispatch",
    turn: {
      content: "Looking up Ada", calls: [{ call_id: "lookup-7", fn_arguments: { name: "Ada" } }],
      reasoning: [], raw: [],
    },
  }],
  ["malformed tool result", "afterResult", {
    ...hookFrame, hook: "after_result",
    call: { call_id: "lookup-7", fn_name: "callback_lookup", fn_arguments: { name: "Ada" } },
    result: { role: "tool_result", call_id: "lookup-7", content: "found Ada", images: [{ media_type: "image/png" }] },
  }],
  ["a malformed tool call accompanying a result", "afterResult", {
    ...hookFrame, hook: "after_result",
    call: { call_id: "lookup-7", fn_arguments: { name: "Ada" } },
    result: { role: "tool_result", call_id: "lookup-7", content: "found Ada" },
  }],
];

for (const [label, handler, frame] of malformedHooks) {
  test(`a hook with ${label} fails the run as a malformed SDK frame`, timeout, async (t) => {
    const worker = mockWorker(t, { ORNO_TEST_HOOK_FRAME: JSON.stringify(frame) });
    const attemptedFrameKinds = observeSentFrameKinds(t);
    let called = false;

    await assert.rejects(worker.run(agentText, {
      hooks: { [handler]: () => { called = true; } },
    }), { name: "OrnoError", kind: "protocol", message: /malformed SDK frame/i });

    assert.equal(called, false);
    assert.ok(!attemptedFrameKinds().includes("hook_result"));
    assert.deepEqual(hookReplies(worker.frames()), []);
  });
}

const streamingBinary = process.env.ORNO_STREAMING_BINARY;
const skip = streamingBinary ? false : "set ORNO_STREAMING_BINARY to a worker built with --features test-transport";
const answerText = "Hello brave new world";
const raw = [{ provider: "anthropic", model: "m", data: { type: "server_tool_use", id: "server-1" } }];
const hookReasoning = [{ type: "text", text: "look up the user" }, { type: "signature", signature: "sig-hook" }];

test("the real worker allows streaming through a hook and keeps raw blocks and reasoning on both calls",
  { skip, timeout: 30_000 }, async (t) => {
    const cwd = tempDir(t);
    const tape = join(cwd, "responses.json");
    const turn = {
      content: answerText, finish_reason: "stop", raw_blocks: raw, reasoning: hookReasoning,
      usage: { input_tokens: 1, output_tokens: 4, total_tokens: 5 },
    };
    writeFileSync(tape, JSON.stringify([turn, turn]));
    const plan = () => ({
      budget: { max_agent_calls: 3, timeout_secs: 30 },
      agents: { helper: {
        model: "m", provider: "anthropic", allowed_tools: [],
        policy: {
          max_iterations: 1, max_total_tokens: 10_000, max_tool_calls: 1, max_subagent_depth: 0,
          allow_mutations: false, allow_network: false, max_parse_retries: 0,
        },
      } },
    });
    const deltas = [];
    const seen = [];
    const controller = new AbortController();
    let releaseHook;
    const pending = new Promise((resolve) => { releaseHook = resolve; });

    const { output: { streamed, unstreamed } } = await withBinary(streamingBinary, () => run(plan, async (ctx) => {
      const streamed = await ctx.agent.helper("Tell me the answer", { onDelta: (delta) => deltas.push(delta) });
      const unstreamed = await ctx.agent.helper("Tell me the answer");
      await assert.rejects(ctx.agent.helper("Cancel during the hook", { signal: controller.signal }), {
        name: "OrnoError", kind: "cancelled",
      });
      releaseHook();
      return { streamed, unstreamed };
    }, {
      cwd, signal: t.signal,
      workerEnv: {
        PATH: process.env.PATH ?? "", ORNO_TEST_LLM_TRANSPORT: "scripted", ORNO_TEST_SCRIPTED_TAPE: tape,
      },
      hooks: {
        beforeLlmCall(context, kind) {
          seen.push({ context, kind });
          if (context.nodeId === "helper#3") {
            controller.abort();
            return pending;
          }
        },
      },
    }));

    assert.equal(streamed.text, answerText);
    assert.equal(unstreamed.text, answerText);
    assert.ok(deltas.length > 1);
    assert.ok(deltas.every((delta) => delta.kind === "text" && delta.nodeId === "helper#1"));
    assert.equal(deltas.map((delta) => delta.text).join(""), streamed.text);
    assert.ok(deltas.every((delta) => !delta.text.includes("look up the user")));
    assert.deepEqual(streamed.transcript.find((message) => message.role === "assistant"), {
      role: "assistant", content: answerText, reasoning: hookReasoning, raw,
    });
    assert.deepEqual(unstreamed.transcript.find((message) => message.role === "assistant"), {
      role: "assistant", content: answerText, reasoning: hookReasoning, raw,
    });
    assert.deepEqual(seen, [1, 2, 3].map((n) => ({
      context: { nodeId: `helper#${n}`, agentName: "helper", depth: 0, iteration: 0 }, kind: "turn",
    })));
  });
