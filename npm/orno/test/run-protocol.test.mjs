import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { describe, test } from "node:test";
import * as orno from "../dist/index.js";
import { readFrame } from "../dist/protocol.js";
import { budget, withBinary } from "./run-helpers.mjs";

describe("refused frame, ready.env, and pre-start lifecycle", () => {
  async function withStubWorker(t, source, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-stub-protocol-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const script = join(temp, "worker.mjs");
    writeFileSync(script, `#!${process.execPath}\n${source}\n`, { mode: 0o700 });
    return withBinary(script, body);
  }

  test("readFrame decodes known and unknown refused frames", () => {
    const known = readFrame(JSON.stringify({
      type: "refused", kind: "tape_identity", message: "workflow mismatch",
    }));
    assert.deepEqual(known, {
      type: "refused", details: { kind: "tape_identity" }, message: "workflow mismatch",
    });

    const unknown = readFrame(JSON.stringify({
      type: "refused", kind: "future_gate", message: "blocked by future gate",
    }));
    assert.deepEqual(unknown, {
      type: "refused",
      details: { kind: "unknown", worker_kind: "future_gate" },
      message: "blocked by future gate",
    });
  });

  for (const [label, payload] of [
    ["empty kind", { type: "refused", kind: "", message: "oops" }],
    ["empty message", { type: "refused", kind: "tape_io", message: "" }],
    ["non-string kind", { type: "refused", kind: 42, message: "oops" }],
    ["non-string message", { type: "refused", kind: "tape_io", message: 42 }],
    ["missing kind", { type: "refused", message: "oops" }],
    ["missing message", { type: "refused", kind: "tape_io" }],
  ]) {
    test(`readFrame rejects malformed refused frame (${label}) with protocol error`, () => {
      assert.throws(() => readFrame(JSON.stringify(payload)), (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.deepEqual(error.details, { kind: "protocol" });
        return true;
      });
    });
  }

  test("readFrame validates optional ready.env", () => {
    const valid = readFrame(JSON.stringify({
      type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0",
      capabilities: ["tape"], env: { A: "1" },
    }));
    assert.equal(valid.type, "ready");
    assert.deepEqual(valid.env, { A: "1" });

    for (const badEnv of [["A"], "A=1", 123, { A: 1 }, { A: null }, null]) {
      assert.throws(() => readFrame(JSON.stringify({
        type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: badEnv,
      })), (error) => {
        assert.ok(error instanceof orno.OrnoError, String(error));
        assert.equal(error.kind, "protocol");
        assert.deepEqual(error.details, { kind: "protocol" });
        return true;
      });
    }
  });

  test("pre-ready refused frame rejects before plan or callback", { skip: process.platform === "win32" }, async (t) => {
    for (const [kind, expectedDetails] of [
      ["invalid_options", { kind: "invalid_options" }],
      ["future_gate", { kind: "unknown", worker_kind: "future_gate" }],
    ]) {
      let planCalls = 0;
      let callbackCalls = 0;
      await withStubWorker(t, `
        process.stdout.write(JSON.stringify({ type: "refused", kind: ${JSON.stringify(kind)}, message: "pre-ready refusal" }) + "\\n");
        process.exit(1);
      `, async () => {
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
          ),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, String(error));
            assert.equal(error.message, "pre-ready refusal");
            assert.equal(error.kind, kind);
            assert.deepEqual(error.details, expectedDetails);
            return true;
          },
        );
      });
      assert.equal(planCalls, 0);
      assert.equal(callbackCalls, 0);
    }
  });

  test("post-ready pre-started refused frame runs plan but not callback", { skip: process.platform === "win32" }, async (t) => {
    let planCalls = 0;
    let callbackCalls = 0;
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_ref", version: "3.0.0", env: { A: "1" } }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "refused", kind: "preflight_failed", message: "missing git repo" }) + "\\n");
        process.exit(1);
      }
    `, async () => {
      await assert.rejects(
        orno.run(
          () => { planCalls += 1; return { budget }; },
          () => { callbackCalls += 1; return "never"; },
        ),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.message, "missing git repo");
          assert.equal(error.kind, "preflight_failed");
          assert.deepEqual(error.details, { kind: "preflight_failed" });
          return true;
        },
      );
    });
    assert.equal(planCalls, 1);
    assert.equal(callbackCalls, 0);
  });

  test("refused after started rejects with a protocol error", { skip: process.platform === "win32" }, async (t) => {
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_late", version: "3.0.0" }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
        process.stdout.write(JSON.stringify({ type: "refused", kind: "tape_io", message: "too late" }) + "\\n");
        process.exit(1);
      }
    `, async () => {
      await assert.rejects(
        orno.run(() => ({ budget }), () => new Promise(() => {})),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
  });

  test("finished(ok=false) before started fails cleanly with and without run_finished", { skip: process.platform === "win32" }, async (t) => {
    for (const withEvent of [true, false]) {
      let callbackCalls = 0;
      const eventEmit = withEvent
        ? `process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-22T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_fin", ok: false, failed_nodes: [],
                error: { kind: "mcp_server_failed", server: "fixture", reason: "handshake failed" },
                usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");`
        : "";
      const errorMsg = withEvent ? "could not start mcp server" : "run was interrupted";
      await withStubWorker(t, `
        import { createInterface } from "node:readline";
        process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_fin", version: "3.0.0" }) + "\\n");
        for await (const _line of createInterface({ input: process.stdin })) {
          ${eventEmit}
          process.stdout.write(JSON.stringify({ type: "finished", ok: false, error: ${JSON.stringify(errorMsg)} }) + "\\n");
          process.exit(1);
        }
      `, async () => {
        await assert.rejects(
          orno.run(() => ({ budget }), () => { callbackCalls += 1; return "never"; }),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, String(error));
            assert.equal(error.message, errorMsg);
            if (withEvent) {
              assert.equal(error.kind, "mcp_server_failed");
              assert.deepEqual(error.details, {
                kind: "mcp_server_failed",
                server: "fixture",
                reason: "handshake failed",
                spend: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              });
            } else {
              assert.equal(error.kind, "worker");
              assert.deepEqual(error.details, { kind: "worker", exit_code: 1, signal: null });
            }
            return true;
          },
        );
      });
      assert.equal(callbackCalls, 0);
    }
  });

  test("finished(ok=true) before started rejects with a protocol error", { skip: process.platform === "win32" }, async (t) => {
    let callbackCalls = 0;
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_fin", version: "3.0.0" }) + "\\n");
      for await (const _line of createInterface({ input: process.stdin })) {
        process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
        process.exit(0);
      }
    `, async () => {
      await assert.rejects(
        orno.run(() => ({ budget }), () => { callbackCalls += 1; return "never"; }),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
    assert.equal(callbackCalls, 0);
  });

  test("valid ready.env succeeds and malformed ready.env rejects with protocol error", { skip: process.platform === "win32" }, async (t) => {
    await withStubWorker(t, `
      import { createInterface } from "node:readline";
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: { A: "1" } }) + "\\n");
      const lines = createInterface({ input: process.stdin });
      let step = 0;
      for await (const _line of lines) {
        if (step === 0) {
          process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
          step += 1;
        } else {
          process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-22T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_env", ok: true, failed_nodes: [],
                output: "ok", usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");
          process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
          lines.close();
        }
      }
    `, async () => {
      const result = await orno.run(() => ({ budget }), () => "ok");
      assert.equal(result.output, "ok");
    });

    await withStubWorker(t, `
      process.stdout.write(JSON.stringify({ type: "ready", protocol: 1, run_id: "run_env", version: "3.0.0", env: { A: 1 } }) + "\\n");
      process.exit(0);
    `, async () => {
      await assert.rejects(
        orno.run(() => assert.fail("plan started"), () => assert.fail("callback started")),
        (error) => {
          assert.ok(error instanceof orno.OrnoError, String(error));
          assert.equal(error.kind, "protocol");
          assert.deepEqual(error.details, { kind: "protocol" });
          return true;
        },
      );
    });
  });
});

describe("tape options validation, argv forwarding, Ready.env binding, and option snapshotting", () => {
  async function withNoSpawnSentinel(t, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-no-spawn-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const spawnedMarker = join(temp, "spawned");
    const sentinel = join(temp, "orno-sentinel.mjs");
    if (process.platform !== "win32") {
      writeFileSync(sentinel, [
        `#!${process.execPath}`,
        "import { writeFileSync } from 'node:fs';",
        `writeFileSync(${JSON.stringify(spawnedMarker)}, JSON.stringify(process.argv.slice(2)));`,
        "process.exit(99);",
      ].join("\n"), { mode: 0o700 });
    }
    return withBinary(sentinel, async () => {
      await body(spawnedMarker);
      assert.equal(existsSync(spawnedMarker), false, "engine must not be spawned on pre-spawn validation failure");
    });
  }

  async function withStubWorker(t, source, body) {
    const temp = mkdtempSync(join(tmpdir(), "orno-tape-stub-"));
    t.after(() => rmSync(temp, { recursive: true, force: true }));
    const script = join(temp, "worker.mjs");
    writeFileSync(script, `#!${process.execPath}\n${source}\n`, { mode: 0o700 });
    return withBinary(script, () => body(temp));
  }

  test("rejects conflicting modes, colliding normalized paths, and blank/NUL paths before spawn", async (t) => {
    const relCwd = "relative-tape-workdir";
    const absInRelCwd = resolve(relCwd, "tape.ndjson");
    const invalidCases = [
      ["replay + record", { replay: "in.ndjson", record: "out.ndjson" }],
      ["replay + resume", { replay: "in.ndjson", resume: "base.ndjson" }],
      ["replay + record + resume", { replay: "a.ndjson", record: "b.ndjson", resume: "c.ndjson" }],
      ["identical record and resume", { record: "tape.ndjson", resume: "tape.ndjson" }],
      ["normalized record == resume with ./", { record: "tape.ndjson", resume: "./tape.ndjson" }],
      ["normalized record == resume with ..", { record: "sub/../tape.ndjson", resume: "tape.ndjson" }],
      ["relative cwd record vs absolute resume", { cwd: relCwd, record: "tape.ndjson", resume: absInRelCwd }],
      ["relative cwd absolute record vs relative resume", { cwd: relCwd, record: absInRelCwd, resume: "./tape.ndjson" }],
    ];
    for (const key of ["record", "replay", "resume"]) {
      for (const [desc, badPath] of [
        ["empty", ""],
        ["whitespace", "   "],
        ["tabs and newline", "\t\n "],
        ["NUL byte", "tape\0.ndjson"],
      ]) {
        invalidCases.push([`${key} ${desc}`, { [key]: badPath }]);
      }
    }

    await withNoSpawnSentinel(t, async () => {
      for (const [label, options] of invalidCases) {
        let planCalls = 0;
        let callbackCalls = 0;
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
            options,
          ),
          (error) => {
            assert.ok(error instanceof orno.OrnoError, `${label}: expected OrnoError, got ${error}`);
            assert.equal(error.kind, "invalid_options", `${label}: ${error.kind}`);
            assert.deepEqual(error.details, { kind: "invalid_options" }, label);
            return true;
          },
          label,
        );
        assert.equal(planCalls, 0, `${label}: plan() must not run`);
        assert.equal(callbackCalls, 0, `${label}: callback() must not run`);
      }
    });
  });

  test("validates cwd type before tapeArgs and rejects non-string tape options with TypeError before spawn", async (t) => {
    const typeErrorCases = [
      ["non-string cwd before conflicting tape modes", { cwd: 123, replay: "a.ndjson", record: "b.ndjson" }],
      ["non-string cwd before colliding record/resume", { cwd: 123, record: "a.ndjson", resume: "a.ndjson" }],
      ["non-string cwd before empty tape path", { cwd: null, record: "" }],
    ];
    for (const key of ["record", "replay", "resume"]) {
      for (const badValue of [123, true, null, ["tape.ndjson"], {}]) {
        typeErrorCases.push([`non-string ${key} (${JSON.stringify(badValue)})`, { [key]: badValue }]);
      }
    }

    await withNoSpawnSentinel(t, async () => {
      for (const [label, options] of typeErrorCases) {
        let planCalls = 0;
        let callbackCalls = 0;
        await assert.rejects(
          orno.run(
            () => { planCalls += 1; return { budget }; },
            () => { callbackCalls += 1; return "never"; },
            options,
          ),
          TypeError,
          label,
        );
        assert.equal(planCalls, 0, `${label}: plan() must not run`);
        assert.equal(callbackCalls, 0, `${label}: callback() must not run`);
      }
    });
  });

  test("forwards exact =-joined tape argv, binds Ready.env into frozen PlanContext/StartFrame, and snapshots options pre-spawn", {
    skip: process.platform === "win32",
  }, async (t) => {
    // Records process.argv and the received StartFrame to files, optionally emitting Ready.env.
    const workerSource = `
      import { writeFileSync } from "node:fs";
      import { createInterface } from "node:readline";
      const capturePath = process.env.ORNO_TEST_CAPTURE;
      const readyEnvRaw = process.env.ORNO_TEST_READY_ENV;
      const readyFrame = {
        type: "ready",
        protocol: 1,
        run_id: "run_stub_tape",
        version: "3.0.0",
        capabilities: ["tape"],
        ...(readyEnvRaw === undefined ? {} : { env: JSON.parse(readyEnvRaw) }),
      };
      const captured = { argv: process.argv.slice(2), start: null };
      writeFileSync(capturePath, JSON.stringify(captured));
      process.stdout.write(JSON.stringify(readyFrame) + "\\n");
      const lines = createInterface({ input: process.stdin });
      let step = 0;
      for await (const line of lines) {
        const frame = JSON.parse(line);
        if (step === 0) {
          captured.start = frame;
          writeFileSync(capturePath, JSON.stringify(captured));
          process.stdout.write(JSON.stringify({ type: "started" }) + "\\n");
          step += 1;
        } else {
          process.stdout.write(JSON.stringify({
            type: "event",
            event: {
              schema_version: 10, seq: 1, timestamp: "2026-12-23T00:00:00Z",
              event: {
                type: "run_finished", run_id: "run_stub_tape", ok: true, failed_nodes: [],
                output: "ok", usage: { input_tokens: 0, output_tokens: 0, total_tokens: 0 },
              },
            },
          }) + "\\n");
          process.stdout.write(JSON.stringify({ type: "finished", ok: true }) + "\\n");
          lines.close();
        }
      }
    `;

    await withStubWorker(t, workerSource, async (temp) => {
      const capturePath = join(temp, "capture.json");
      const envFor = (readyEnv) => ({
        ...process.env,
        ORNO_TEST_CAPTURE: capturePath,
        ...(readyEnv === undefined ? {} : { ORNO_TEST_READY_ENV: JSON.stringify(readyEnv) }),
      });

      // 1. No tape options keeps plain ["sdk-run"] argv and caller env.
      await orno.run(
        (ctx) => {
          assert.ok(Object.isFrozen(ctx.env));
          assert.deepEqual(ctx.env, { LIVE: "yes" });
          return { budget };
        },
        (ctx) => {
          assert.ok(Object.isFrozen(ctx.env));
          assert.deepEqual(ctx.env, { LIVE: "yes" });
          return "live";
        },
        { env: { LIVE: "yes" }, workerEnv: envFor(undefined) },
      );
      let captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv, ["sdk-run"]);
      assert.deepEqual(captured.start.env, { LIVE: "yes" });

      // 2. Single --record=..., --replay=..., --resume=... use exact =-joined form.
      for (const [optKey, flag, value] of [
        ["record", "--record", "-rec.ndjson"],
        ["replay", "--replay", "-rep.ndjson"],
        ["resume", "--resume", "-res.ndjson"],
      ]) {
        await orno.run(() => ({ budget }), () => "ok", {
          [optKey]: value,
          workerEnv: envFor(undefined),
        });
        captured = JSON.parse(readFileSync(capturePath, "utf8"));
        assert.deepEqual(captured.argv, ["sdk-run", "--host", "node", `${flag}=${value}`]);
      }

      // 3. Combined resume + record uses exact =-joined flags under --host node.
      await orno.run(() => ({ budget }), () => "ok", {
        resume: "base.ndjson",
        record: "-next.ndjson",
        workerEnv: envFor(undefined),
      });
      captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv.slice(0, 3), ["sdk-run", "--host", "node"]);
      assert.deepEqual(captured.argv.slice(3).sort(), ["--record=-next.ndjson", "--resume=base.ndjson"]);

      // 4. Ready.env binds into frozen PlanContext.env and RunContext.env and echoes in StartFrame.env
      // even when live options.env differs or when Ready.env is empty ({}).
      for (const readyEnv of [{ STAGE: "recorded", EMPTY: "" }, {}]) {
        let planEnv;
        let runEnv;
        await orno.run(
          (ctx) => {
            assert.ok(Object.isFrozen(ctx.env), "PlanContext.env must be frozen");
            planEnv = { ...ctx.env };
            return { budget };
          },
          (ctx) => {
            assert.ok(Object.isFrozen(ctx.env), "RunContext.env must be frozen");
            runEnv = { ...ctx.env };
            return "replayed";
          },
          {
            replay: "source.ndjson",
            env: { STAGE: "wrong-live", EXTRA: "should-not-leak" },
            workerEnv: envFor(readyEnv),
          },
        );
        captured = JSON.parse(readFileSync(capturePath, "utf8"));
        assert.deepEqual(planEnv, readyEnv);
        assert.deepEqual(runEnv, readyEnv);
        assert.deepEqual(captured.start.env, readyEnv);
      }

      // 5. Pre-spawn snapshotting: mutating options.replay / options.tools inside plan()
      // must NOT desync ready handling from the argv passed to the worker.
      const callbackPlanSpec = {
        budget,
        callback_tools: {
          lookup: { description: "Lookup", input_schema: { type: "object" }, effect: "read_only" },
        },
      };

      // 5a. Started as strict replay with omitted tools; mutating replay=undefined and tools={} in plan()
      // must still exempt checkTools (using the pre-spawn snapshot).
      const replayOptions = { replay: "source.ndjson", workerEnv: envFor({ FROM: "tape" }) };
      const replayResult = await orno.run(
        () => {
          replayOptions.replay = undefined;
          replayOptions.tools = {};
          return callbackPlanSpec;
        },
        () => "snapshotted-replay",
        replayOptions,
      );
      assert.equal(replayResult.output, "snapshotted-replay");
      captured = JSON.parse(readFileSync(capturePath, "utf8"));
      assert.deepEqual(captured.argv, ["sdk-run", "--host", "node", "--replay=source.ndjson"]);

      // 5b. Started as record (not replay) with omitted tools; mutating replay="fake.ndjson" in plan()
      // must NOT bypass checkTools.
      const recordOptions = { record: "out.ndjson", workerEnv: envFor(undefined) };
      await assert.rejects(
        orno.run(
          () => {
            recordOptions.replay = "fake.ndjson";
            return callbackPlanSpec;
          },
          () => assert.fail("callback must not start when tools validation fails"),
          recordOptions,
        ),
        (error) => {
          assert.ok(error instanceof Error && !(error instanceof orno.OrnoError), String(error));
          assert.match(error.message, /lookup/);
          return true;
        },
      );
    });
  });
});
