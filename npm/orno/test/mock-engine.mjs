#!/usr/bin/env node
import { execFileSync, spawn } from "node:child_process";
import { appendFileSync, closeSync, readFileSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";

function send(message) {
  process.stdout.write(JSON.stringify(message) + "\n");
}

// The mock makes no agent calls, so every run spends nothing unless a test sets the usage.
// ORNO_TEST_RUN_USAGE is JSON or "absent"; ORNO_TEST_RUN_FINISHED is "omit" or "failed".
const usage = process.env.ORNO_TEST_RUN_USAGE === "absent" ? undefined
  : process.env.ORNO_TEST_RUN_USAGE ? JSON.parse(process.env.ORNO_TEST_RUN_USAGE)
  : { input_tokens: 0, output_tokens: 0, total_tokens: 0 };
const runFinished = process.env.ORNO_TEST_RUN_FINISHED ?? "ok";
// ORNO_TEST_CAPABILITIES is a JSON array or "absent", which simulates a worker older than capabilities.
const capabilities = process.env.ORNO_TEST_CAPABILITIES === "absent" ? undefined
  : process.env.ORNO_TEST_CAPABILITIES ? JSON.parse(process.env.ORNO_TEST_CAPABILITIES)
  : ["cancel", "deltas", "hooks"];
const frameLog = process.env.ORNO_TEST_FRAME_LOG;
const injectedHook = process.env.ORNO_TEST_HOOK_FRAME && JSON.parse(process.env.ORNO_TEST_HOOK_FRAME);
const hookBeforeStarted = process.env.ORNO_TEST_HOOK_BEFORE_STARTED === "1";
const useOtherHookPayloads = process.env.ORNO_TEST_HOOK_PAYLOADS === "other_without_images";

function sendFailure(error) {
  send({
    type: "event",
    event: {
      schema_version: 10,
      seq: 2,
      timestamp: "2026-12-06T00:00:01Z",
      event: { type: "run_finished", run_id: "run_sdk_test", ok: false, failed_nodes: [], error, usage },
    },
  });
}

// The streamer answers `${prompt} done`; with `stream: true` it first sends that text in 3-character deltas.
function streamerText(call) {
  return `${call.payload.prompt} done`;
}

function streamerDeltas(call) {
  const text = streamerText(call);
  const deltas = [];
  for (let at = 0; at < text.length; at += 3) {
    deltas.push({ type: "delta", id: call.id, node_id: call.nodeId, kind: "text", text: text.slice(at, at + 3) });
  }
  return call.stream === true ? deltas : [];
}

function sendStreamerReply(call) {
  send({
    type: "reply", id: call.id, ok: true,
    value: {
      text: streamerText(call), state: {}, finish_reason: "stop",
      usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
    },
  });
}

// Prompts steer boundary stimuli, only on a streamed call so a host without deltas sees a plain reply:
// "hold" waits for the next streamer call and interleaves both calls' deltas; "stray" adds deltas
// for an unknown id and for the call after its reply; "malformed" sends a delta frame without its
// text; "cancel" sends one delta and waits for a cancel frame; "cancel-buffered" sends two deltas in
// one write, waits for a cancel frame and, like the worker flushing held-back text, sends a third
// delta before the cancelled reply.
function answerStreamer(call) {
  const prompt = call.payload.prompt;
  const streamed = call.stream === true;
  if (streamed && prompt.startsWith("hold")) {
    heldStreamer = call;
    return;
  }
  if (streamed && prompt === "malformed") {
    send({ type: "delta", id: call.id, node_id: call.nodeId, kind: "text" });
    return;
  }
  if (streamed && prompt === "cancel") {
    send(streamerDeltas(call)[0]);
    awaitingCancel.set(call.id, call.nodeId);
    return;
  }
  if (streamed && prompt === "cancel-buffered") {
    const [first, second, third] = streamerDeltas(call);
    // One write, so the second delta is already buffered when the handler aborts on the first.
    process.stdout.write(`${JSON.stringify(first)}\n${JSON.stringify(second)}\n`);
    awaitingCancel.set(call.id, call.nodeId);
    flushOnCancel.set(call.id, third);
    return;
  }
  if (streamed && prompt === "stray") {
    send({ type: "delta", id: call.id + 1000, node_id: "ghost#1", kind: "text", text: "ghost" });
  }
  if (heldStreamer) {
    const held = heldStreamer;
    heldStreamer = undefined;
    const first = streamerDeltas(held);
    const second = streamerDeltas(call);
    for (let at = 0; at < Math.max(first.length, second.length); at += 1) {
      if (at < second.length) send(second[at]);
      if (at < first.length) send(first[at]);
    }
    sendStreamerReply(call);
    sendStreamerReply(held);
    return;
  }
  for (const delta of streamerDeltas(call)) send(delta);
  sendStreamerReply(call);
  if (streamed && prompt === "stray") {
    send({ type: "delta", id: call.id, node_id: call.nodeId, kind: "text", text: "late" });
  }
}

function sendCancelled(id, nodeId) {
  send({
    type: "reply", id, ok: false,
    value: {
      kind: "cancelled", message: `node ${nodeId} was cancelled`,
      reason: "cancelled by the embedder", node_id: nodeId,
    },
  });
}

const toolCall = { call_id: "lookup-7", fn_name: "callback_lookup", fn_arguments: { name: "Ada" } };
const hookPayloads = {
  before_llm_call: { llm_call: useOtherHookPayloads ? "other" : "summary" },
  before_dispatch: {
    turn: {
      content: "Looking up Ada",
      calls: [toolCall],
      reasoning: [{ type: "signature", signature: "hook-signature-fixture" }],
      raw: [{ provider: "anthropic", model: "m", data: { type: "server_tool_use", id: "hook-signature-fixture" } }],
    },
  },
  after_result: {
    call: toolCall,
    result: {
      role: "tool_result", call_id: "lookup-7", content: "found Ada",
      ...(useOtherHookPayloads ? {} : { images: [{ media_type: "image/png", data: "aGVsbG8=" }] }),
    },
  },
};
const pendingHooks = new Map();
let hookId = 500;
let hookedCount = 0;

function sendNextHook(call) {
  const hook = call.hooks.shift();
  if (hook === undefined) {
    send({
      type: "reply", id: call.id, ok: true,
      value: {
        text: "hooked done", state: {}, finish_reason: "stop",
        usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
      },
    });
    return;
  }

  const id = ++hookId;
  pendingHooks.set(id, { call, hook });
  send({
    type: "hook", id, hook, node_id: call.nodeId, agent_name: "leaf", depth: 2, iteration: 3,
    ...hookPayloads[hook],
  });
}

if (process.argv[2] === "--version") {
  process.stdout.write("orno 2.1.0\n");
  process.exit(0);
}
if (process.argv[2] === "--signal-probe") {
  let count = 0;
  setInterval(() => {}, 1000);
  process.on("SIGINT", () => {
    count += 1;
    if (count === 1) {
      setTimeout(() => {
        process.stdout.write(`interrupts: ${count}\n`, () => process.exit(130));
      }, 50);
    }
  });
  const group = execFileSync("ps", ["-o", "pgid=", "-p", String(process.pid)], { encoding: "utf8" }).trim();
  process.stdout.write(`group: ${group}\n`);
  await new Promise(() => {});
}
if (process.argv[2] === "--group-member") {
  process.on("SIGTERM", () => {
    writeFileSync(process.env.ORNO_TEST_GROUP_SIGNAL, "SIGTERM");
    process.exit(0);
  });
  send({ type: "started" });
  setInterval(() => {}, 1000);
  await new Promise(() => {});
}
if (process.argv[2] !== "sdk-run") {
  throw new Error("expected sdk-run");
}
if (process.env.ORNO_TEST_SPAWN_LOG) writeFileSync(process.env.ORNO_TEST_SPAWN_LOG, String(process.pid));

function packageVersion() {
  try {
    return JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8")).version;
  } catch {
    // The empty-environment test runs a copy of this file from a temporary directory.
    return "0.0.0";
  }
}

function hang() {
  // A stuck worker that ignores stdin EOF and SIGTERM.
  process.on("SIGTERM", () => {});
  setInterval(() => {}, 1000);
  writeFileSync(process.env.ORNO_TEST_PID_FILE, String(process.pid));
}

let firstCall;
let timeout;
let startFrame;
// Calls still waiting for their cancel frame, by id, with their node id. Tests make at most one
// `cancellable` call per run, so it is node cancellable#1.
const awaitingCancel = new Map();
// Deltas a `cancel-buffered` streamer sends between the cancel frame and its cancelled reply.
const flushOnCancel = new Map();
let streamerCount = 0;
let heldStreamer;
await new Promise((resolve) => setTimeout(resolve, Number(process.env.ORNO_TEST_READY_DELAY_MS ?? 0)));
// Created after the delay: readline can drop lines that arrive before iteration starts.
const lines = createInterface({ input: process.stdin });
const protocol = process.env.ORNO_TEST_PROTOCOL;
if (protocol === "eof") process.exit(0);
if (process.env.ORNO_TEST_SILENT === "1") {
  // Never open the session; exit once the SDK closes stdin.
  writeFileSync(process.env.ORNO_TEST_PID_FILE, String(process.pid));
} else {
  send({
    type: "ready",
    run_id: "run_sdk_test",
    version: process.env.ORNO_TEST_READY_VERSION ?? packageVersion(),
    ...(protocol === "absent" ? {} : { protocol: protocol === undefined ? 1 : JSON.parse(protocol) }),
    ...(capabilities === undefined ? {} : { capabilities }),
  });
}
for await (const line of lines) {
  if (frameLog) appendFileSync(frameLog, line + "\n");
  const message = JSON.parse(line);
  switch (message.type) {
    case "start":
      startFrame = message;
      timeout = message.plan.budget.timeout_secs;
      if (process.env.ORNO_TEST_GROUP_SIGNAL) {
        spawn(process.execPath, [process.argv[1], "--group-member"], { stdio: ["ignore", "inherit", "inherit"] }).unref();
        break;
      }
      if (process.env.ORNO_TEST_BROKEN_PIPE === "1") {
        lines.close();
        process.stdin.pause();
        closeSync(0);
        send({ type: "started" });
        setTimeout(() => {
          process.stderr.write("worker reported its diagnostic after stdin closed\n", () => process.exit(7));
        }, 30);
        break;
      }
      if (process.env.ORNO_TEST_HANG === "1") {
        hang();
        send({ type: "started" });
        break;
      }
      if (timeout === 0) {
        process.stderr.write("invalid timeout\n");
        process.exitCode = 1;
        lines.close();
        break;
      }
      if (timeout === 3) {
        hang();
        send({ type: "started" });
        break;
      }
      if (timeout === 2) {
        sendFailure({ kind: "mcp_server_failed", server: "fixture", reason: "handshake failed" });
        process.stderr.write("could not open test MCP server\n");
        process.exitCode = 1;
        lines.close();
        break;
      }
      if (hookBeforeStarted) send(injectedHook);
      send({ type: "started" });
      send({
        type: "event",
        event: {
          schema_version: 10,
          seq: 1,
          timestamp: "2026-12-06T00:00:00Z",
          event: { type: "run_started", orno_version: packageVersion(), run_id: "run_sdk_test" },
        },
      });
      break;
    case "call":
      if (message.name === "never") break;
      if (message.name === "start_frame") {
        send({
          type: "reply", id: message.id, ok: true,
          value: {
            ok: true, exit_code: 0, signal: null, timed_out: false, stderr: "",
            stdout: JSON.stringify(startFrame),
          },
        });
        break;
      }
      if (message.name === "worker_environment") {
        send({
          type: "reply", id: message.id, ok: true,
          value: {
            ok: true, exit_code: 0, signal: null, timed_out: false, stderr: "",
            stdout: JSON.stringify({
              inherited: process.env.ORNO_TEST_INHERITED ?? null,
              allowed: process.env.ORNO_TEST_ALLOWED ?? null,
              pipeline: process.env.PIPELINE ?? null,
              override: process.env.ORNO_BINARY ?? null,
              coverage: process.env.NODE_V8_COVERAGE ?? null,
            }),
          },
        });
        break;
      }
      if (message.name === "cancellable") {
        awaitingCancel.set(message.id, "cancellable#1");
        break;
      }
      if (message.name === "streamer") {
        streamerCount += 1;
        answerStreamer({ ...message, nodeId: `streamer#${streamerCount}` });
        break;
      }
      if (message.name === "hooked") {
        if (injectedHook && !hookBeforeStarted) send(injectedHook);
        const nodeId = `hooked#${++hookedCount}`;
        if (process.env.ORNO_TEST_CANCEL_HOOK === "1") awaitingCancel.set(message.id, nodeId);
        sendNextHook({
          id: message.id, nodeId,
          hooks: injectedHook ? [] : [...(startFrame.hooks ?? [])],
        });
        break;
      }
      if (message.name === "callback") {
        send({ type: "tool_call", id: message.id, tool: "lookup", args: { name: "Ada" }, agent_node_id: "callback#1" });
        break;
      }
      if (message.name === "future_failure") {
        send({ type: "reply", id: message.id, ok: false, value: { kind: "future_kind", message: "future failure", data: 7 } });
        break;
      }
      if (message.name === "echo") {
        send({
          type: "reply", id: message.id, ok: true,
          value: {
            text: "echo", state: {}, finish_reason: "stop",
            usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
          },
        });
        break;
      }
      if (message.name === "denied") {
        send({
          type: "reply", id: message.id, ok: false,
          value: {
            kind: "tool_denied", message: "denied", tool_name: "Read",
            reason: "path outside roots", reason_code: "outside_roots", node_id: "denied#1",
          },
        });
        break;
      }
      if (!firstCall) {
        firstCall = message;
        break;
      }
      for (const call of [message, firstCall]) {
        send({
          type: "reply", id: call.id, ok: true,
          value: {
            ok: true, exit_code: 0, signal: null, timed_out: false, stderr: "",
            stdout: [call.payload.args[0], call.phase, call.label].join(":"),
          },
        });
      }
      break;
    case "cancel":
      // Like the worker: a cancel for an unknown or answered id is ignored.
      if (awaitingCancel.has(message.id)) {
        const nodeId = awaitingCancel.get(message.id);
        awaitingCancel.delete(message.id);
        if (flushOnCancel.has(message.id)) {
          send(flushOnCancel.get(message.id));
          flushOnCancel.delete(message.id);
        }
        sendCancelled(message.id, nodeId);
        // A stale delta after the cancelled reply, which the SDK must ignore.
        if (nodeId.startsWith("streamer#")) {
          send({ type: "delta", id: message.id, node_id: nodeId, kind: "text", text: "stale" });
        }
      }
      break;
    case "tool_result":
      send({ type: "reply", id: message.id, ok: true, value: { text: message.content } });
      break;
    case "hook_result": {
      const active = pendingHooks.get(message.id);
      if (!active) break;
      pendingHooks.delete(message.id);
      const { call, hook } = active;
      if (message.abort === undefined) {
        sendNextHook(call);
      } else {
        const error = `hook \`${hook}\` aborted the agent run: ${message.abort}`;
        send({
          type: "reply", id: call.id, ok: false,
          value: { kind: "executor_error", node_id: call.nodeId, message: error, error },
        });
      }
      break;
    }
    case "finish": {
      if (timeout === 1 || runFinished === "failed") {
        const budgetKind = timeout === 1 ? "wall_clock" : "tokens";
        sendFailure({ kind: "budget_exceeded", budget_kind: budgetKind });
        send({ type: "finished", ok: false, error: `the run budget was exceeded (${budgetKind})` });
        process.exitCode = 1;
        lines.close();
        break;
      }
      const output = typeof message.output === "string" ? "redacted" : message.output;
      if (runFinished !== "omit") {
        send({
          type: "event",
          event: {
            schema_version: 10,
            seq: 2,
            timestamp: "2026-12-06T00:00:01Z",
            event: {
              type: "run_finished", run_id: "run_sdk_test", ok: true, failed_nodes: [],
              ...(output == null ? {} : { output }), usage,
            },
          },
        });
      }
      send({ type: "finished", ok: true });
      if (process.env.ORNO_TEST_DRAIN === "1") {
        await new Promise((resolve, reject) => {
          process.stdout.write(" ".repeat(4 * 1024 * 1024), (error) => error ? reject(error) : resolve());
        });
      }
      // Keep logging actual input until EOF when an in-flight hook outlives the run.
      if (pendingHooks.size === 0) lines.close();
      pendingHooks.clear();
      break;
    }
    case "fail": {
      // Like the real worker: the stack tail is the last eight lines of the sent stack.
      const stack = typeof message.error_type === "string" && typeof message.stack === "string"
        ? message.stack.split("\n").slice(-8).join("\n") : "";
      sendFailure({ kind: "exception", message: message.message, stack_tail: stack });
      process.exitCode = 1;
      send({ type: "finished", ok: false, error: message.message });
      lines.close();
      break;
    }
    default:
      throw new Error(`unknown message: ${message.type}`);
  }
}
