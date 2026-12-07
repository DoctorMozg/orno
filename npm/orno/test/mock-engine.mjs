#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { createInterface } from "node:readline";

function send(message) {
  process.stdout.write(JSON.stringify(message) + "\n");
}

function sendFailure(error) {
  send({
    type: "event",
    event: {
      schema_version: 7,
      seq: 2,
      timestamp: "2026-12-06T00:00:01Z",
      event: { type: "run_finished", run_id: "run_sdk_test", ok: false, failed_nodes: [], error },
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

const lines = createInterface({ input: process.stdin });
let firstCall;
let timeout;
send({ type: "ready", run_id: "run_sdk_test" });
for await (const line of lines) {
  const message = JSON.parse(line);
  switch (message.type) {
    case "start":
      timeout = message.plan.budget.timeout_secs;
      if (timeout === 0) {
        process.stderr.write("invalid timeout\n");
        process.exitCode = 1;
        lines.close();
        break;
      }
      if (timeout === 3) {
        // Hang mode: a stuck worker that ignores stdin EOF and SIGTERM.
        process.on("SIGTERM", () => {});
        setInterval(() => {}, 1000);
        writeFileSync(process.env.ORNO_TEST_PID_FILE, String(process.pid));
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
          schema_version: 7,
          seq: 1,
          timestamp: "2026-12-06T00:00:00Z",
          event: { type: "run_started", run_id: "run_sdk_test" },
        },
      });
      break;
    case "call":
      if (message.name === "never") break;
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
    case "finish": {
      if (timeout === 1) {
        sendFailure({ kind: "budget_exceeded", budget_kind: "wall_clock" });
        send({ type: "finished", ok: false, error: "the run budget was exceeded (wall_clock)" });
        process.exitCode = 1;
        lines.close();
        break;
      }
      const output = typeof message.output === "string" ? "redacted" : message.output;
      send({
        type: "event",
        event: {
          schema_version: 7,
          seq: 2,
          timestamp: "2026-12-06T00:00:01Z",
          event: { type: "run_finished", run_id: "run_sdk_test", ok: true, failed_nodes: [], output },
        },
      });
      send({
        type: "finished",
        ok: true,
        output,
      });
      lines.close();
      break;
    }
    case "fail":
      process.exitCode = 1;
      send({ type: "finished", ok: false, error: message.message });
      lines.close();
      break;
    default:
      throw new Error(`unknown message: ${message.type}`);
  }
}
