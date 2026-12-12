#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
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
  : ["cancel", "deltas"];
const frameLog = process.env.ORNO_TEST_FRAME_LOG;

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
if (process.argv[2] !== "sdk-run") {
  throw new Error("expected sdk-run");
}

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
if (process.env.ORNO_TEST_SILENT === "1") {
  // Never open the session; exit once the SDK closes stdin.
  writeFileSync(process.env.ORNO_TEST_PID_FILE, String(process.pid));
} else {
  send({
    type: "ready",
    run_id: "run_sdk_test",
    version: process.env.ORNO_TEST_READY_VERSION ?? packageVersion(),
    protocol: 1,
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
            event: { type: "run_finished", run_id: "run_sdk_test", ok: true, failed_nodes: [], output, usage },
          },
        });
      }
      send({
        type: "finished",
        ok: true,
        output,
      });
      lines.close();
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
