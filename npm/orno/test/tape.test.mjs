import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import * as orno from "../dist/index.js";
import { FakeLlm } from "../dist/testing.js";

const { OrnoError, run } = orno;

const binaryName = process.platform === "win32" ? "orno.exe" : "orno";
const builtBinary = fileURLToPath(new URL(`../../../target/debug/${binaryName}`, import.meta.url));
if (!process.env.ORNO_BINARY && existsSync(builtBinary)) process.env.ORNO_BINARY = builtBinary;
const skip = process.env.ORNO_BINARY ? false : "build target/debug/orno first or set ORNO_BINARY";

const workerEnv = { ...process.env };
delete workerEnv.ANTHROPIC_API_KEY;
delete workerEnv.OPENAI_API_KEY;
delete workerEnv.OPENROUTER_API_KEY;
delete workerEnv.ORNO_TEST_LLM_TRANSPORT;

const RUN_TIMEOUT_MS = 20_000;

const SPY_SCRIPT_SOURCE = `
import { appendFileSync, renameSync, writeFileSync } from "node:fs";

const [logPath, arg = "", markerPath = ""] = process.argv.slice(2);
appendFileSync(logPath, arg + "\\n", "utf8");
if (arg === "slow") {
  if (markerPath) {
    const tmp = markerPath + ".tmp";
    writeFileSync(tmp, String(process.pid), "utf8");
    renameSync(tmp, markerPath);
  }
  setTimeout(() => {
    process.stdout.write("slow-done\\n");
  }, 60_000);
} else {
  process.stdout.write(arg + "\\n");
}
`;

async function withTempDir(body) {
  const dir = mkdtempSync(join(tmpdir(), "orno-tape-"));
  try {
    return await body(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function writeSpy(dir) {
  const script = join(dir, "spy.mjs");
  const log = join(dir, "effects.log");
  writeFileSync(script, SPY_SCRIPT_SOURCE, "utf8");
  writeFileSync(log, "", "utf8");
  return { script, log };
}

function readEffects(logPath) {
  if (!existsSync(logPath)) return [];
  const raw = readFileSync(logPath, "utf8").trim();
  return raw === "" ? [] : raw.split(/\r?\n/);
}

function clearEffects(logPath) {
  writeFileSync(logPath, "", "utf8");
}

function readTapeLines(tapePath) {
  return readFileSync(tapePath, "utf8")
    .trim()
    .split(/\r?\n/)
    .filter((line) => line.length > 0)
    .map((line) => JSON.parse(line));
}

function readPidFile(markerPath) {
  if (!existsSync(markerPath)) return undefined;
  const parsed = Number.parseInt(readFileSync(markerPath, "utf8").trim(), 10);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function isProcessGone(pid) {
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    if (error && error.code === "ESRCH") return true;
    if (error && error.code === "EPERM") return false;
    throw error;
  }
}

async function waitForProcessExit(pid, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (isProcessGone(pid)) return true;
    await delay(20);
  }
  return isProcessGone(pid);
}

function matchesProcessCommand(pid, expectedScriptPath) {
  if (!expectedScriptPath || process.platform === "win32") return false;
  try {
    const cmdline = process.platform === "linux"
      ? readFileSync(`/proc/${pid}/cmdline`, "utf8")
      : execFileSync("ps", ["-o", "args=", "-p", String(pid)], {
          encoding: "utf8",
          stdio: ["ignore", "pipe", "ignore"],
        });
    return cmdline.includes(expectedScriptPath);
  } catch {
    return false;
  }
}

function killProcessBestEffort(pid, expectedScriptPath) {
  if (isProcessGone(pid)) return false;
  if (!matchesProcessCommand(pid, expectedScriptPath)) return false;
  if (process.platform !== "win32") {
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      // Fall through to direct PID kill if not a process group leader.
    }
  }
  try {
    process.kill(pid, "SIGKILL");
  } catch {
    // Already exited.
  }
  return true;
}

function spyPlan(workflow, spy) {
  return {
    workflow,
    budget: { max_agent_calls: 1, max_cmd_calls: 6, timeout_secs: 30 },
    commands: {
      spy: { argv: [process.execPath, spy.script, spy.log] },
    },
  };
}

function callbackPlan(baseUrl) {
  return {
    workflow: "node-callback-tools-replay",
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    agents: {
      helper: {
        provider: "anthropic",
        model: "claude-test",
        base_url: baseUrl,
        allowed_tools: ["callback.lookup"],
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
    callback_tools: {
      lookup: {
        description: "Look up a user by name.",
        input_schema: { type: "object", properties: { q: { type: "string" } } },
        effect: "read_only",
      },
    },
  };
}

test("record then strict replay restores Ready.env, preserves runId, causes zero spy effects, and leaves source tape untouched", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const tapePath = join(dir, "record-replay.ndjson");
    const recordedEnv = { STAGE: "prod", COUNT: "3" };
    let seenPlanEnvs = [];
    let seenRunEnvs = [];

    const plan = (ctx) => {
      seenPlanEnvs.push({ env: { ...ctx.env }, frozen: Object.isFrozen(ctx.env), runId: ctx.run.id });
      return spyPlan("node-record-replay", spy);
    };
    const callback = async (ctx) => {
      seenRunEnvs.push({ env: { ...ctx.env }, frozen: Object.isFrozen(ctx.env), runId: ctx.run.id });
      const first = await ctx.cmd.spy([`stage:${ctx.env.STAGE ?? ""}`]);
      const second = await ctx.cmd.spy([`count:${ctx.env.COUNT ?? ""}`]);
      return {
        stage: ctx.env.STAGE,
        count: ctx.env.COUNT,
        out: [first.stdout.trim(), second.stdout.trim()],
      };
    };

    const recorded = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: recordedEnv,
      record: tapePath,
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(recorded.output, {
      stage: "prod",
      count: "3",
      out: ["stage:prod", "count:3"],
    });
    assert.deepEqual(readEffects(spy.log), ["stage:prod", "count:3"]);
    const sourceBytes = readFileSync(tapePath);
    const header = readTapeLines(tapePath)[0];
    assert.equal(header.type, "header");
    assert.equal(header.format_version, 2);
    assert.equal(header.host, "node");
    assert.equal(header.workflow, "node-record-replay");
    assert.equal(header.run_id, recorded.runId);
    assert.deepEqual(header.env, recordedEnv);

    // Strict replay with omitted live env and with conflicting live env.
    for (const liveEnv of [undefined, { STAGE: "wrong", EXTRA: "should-not-appear" }]) {
      clearEffects(spy.log);
      seenPlanEnvs = [];
      seenRunEnvs = [];
      const replayed = await run(plan, callback, {
        cwd: dir,
        workerEnv,
        ...(liveEnv === undefined ? {} : { env: liveEnv }),
        replay: tapePath,
        signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
      });
      assert.deepEqual(replayed.output, recorded.output);
      assert.equal(replayed.runId, recorded.runId);
      assert.deepEqual(readEffects(spy.log), []);
      assert.deepEqual(seenPlanEnvs, [{ env: recordedEnv, frozen: true, runId: recorded.runId }]);
      assert.deepEqual(seenRunEnvs, [{ env: recordedEnv, frozen: true, runId: recorded.runId }]);
      assert.ok(readFileSync(tapePath).equals(sourceBytes), "strict replay must not modify source tape");
    }
  });
});

test("leading-hyphen relative tape filenames work for record, replay, and resume with cwd", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const plan = () => spyPlan("node-leading-hyphen", spy);
    const callback = async (ctx) => {
      const first = await ctx.cmd.spy(["first"]);
      const second = await ctx.cmd.spy([ctx.env.SECOND ?? "second"]);
      return [first.stdout.trim(), second.stdout.trim()];
    };

    const recorded = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: { SECOND: "second" },
      record: "-run.ndjson",
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.ok(existsSync(join(dir, "-run.ndjson")));
    assert.deepEqual(recorded.output, ["first", "second"]);
    assert.deepEqual(readEffects(spy.log), ["first", "second"]);

    clearEffects(spy.log);
    const replayed = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      replay: "-run.ndjson",
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(replayed.output, ["first", "second"]);
    assert.equal(replayed.runId, recorded.runId);
    assert.deepEqual(readEffects(spy.log), []);

    clearEffects(spy.log);
    const resumed = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: { SECOND: "second-live" },
      resume: "-run.ndjson",
      record: "-combined.ndjson",
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.ok(existsSync(join(dir, "-combined.ndjson")));
    assert.deepEqual(resumed.output, ["first", "second-live"]);
    assert.equal(resumed.runId, recorded.runId);
    assert.deepEqual(readEffects(spy.log), ["second-live"]);

    clearEffects(spy.log);
    const replayedCombined = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      replay: "-combined.ndjson",
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(replayedCombined.output, ["first", "second-live"]);
    assert.equal(replayedCombined.runId, recorded.runId);
    assert.deepEqual(readEffects(spy.log), []);
  });
});

test("resume replays prefix hit, runs live miss and post-miss matching call, and combined tape replays strictly", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const sourceTape = join(dir, "source.ndjson");
    const combinedTape = join(dir, "combined.ndjson");
    const plan = () => spyPlan("node-resume-combined", spy);
    const callback = async (ctx) => {
      const a = await ctx.cmd.spy(["one"]);
      const b = await ctx.cmd.spy([ctx.env.MODE === "resumed" ? "two-changed" : "two"]);
      // Matches recorded spy#3 hash, but must execute live after the miss on spy#2.
      const c = await ctx.cmd.spy(["three"]);
      return {
        mode: ctx.env.MODE,
        results: [a.stdout.trim(), b.stdout.trim(), c.stdout.trim()],
      };
    };

    const recorded = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: { MODE: "recorded" },
      record: sourceTape,
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(recorded.output, { mode: "recorded", results: ["one", "two", "three"] });
    assert.deepEqual(readEffects(spy.log), ["one", "two", "three"]);
    const sourceBytes = readFileSync(sourceTape);

    clearEffects(spy.log);
    const resumed = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: { MODE: "resumed" },
      resume: sourceTape,
      record: combinedTape,
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(resumed.output, { mode: "resumed", results: ["one", "two-changed", "three"] });
    assert.equal(resumed.runId, recorded.runId);
    assert.deepEqual(readEffects(spy.log), ["two-changed", "three"]);
    assert.ok(readFileSync(sourceTape).equals(sourceBytes), "resume must not modify source tape");

    const combinedBytes = readFileSync(combinedTape);
    const combinedHeader = readTapeLines(combinedTape)[0];
    assert.equal(combinedHeader.host, "node");
    assert.equal(combinedHeader.run_id, recorded.runId);
    assert.deepEqual(combinedHeader.env, { MODE: "resumed" });

    clearEffects(spy.log);
    const replayedCombined = await run(plan, callback, {
      cwd: dir,
      workerEnv,
      env: { MODE: "wrong" },
      replay: combinedTape,
      signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
    });
    assert.deepEqual(replayedCombined.output, resumed.output);
    assert.equal(replayedCombined.runId, recorded.runId);
    assert.deepEqual(readEffects(spy.log), []);
    assert.ok(readFileSync(combinedTape).equals(combinedBytes), "strict replay must not modify combined tape");
  });
});

test("Stage 1 and Stage 2 worker refusals surface typed OrnoError without running skipped callbacks", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const sourceTape = join(dir, "source.ndjson");
    const corruptTape = join(dir, "corrupt.ndjson");
    const existingTarget = join(dir, "existing.ndjson");
    writeFileSync(corruptTape, "{not valid json\n", "utf8");
    writeFileSync(existingTarget, "already-exists\n", "utf8");

    await run(
      () => spyPlan("wf-alpha", spy),
      async (ctx) => (await ctx.cmd.spy(["seed"])).stdout.trim(),
      {
        cwd: dir,
        workerEnv,
        record: sourceTape,
        signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
      },
    );

    // Stage 1: missing replay tape -> tape_io; plan() and run() never called.
    {
      let planCalls = 0;
      let runCalls = 0;
      await assert.rejects(
        run(
          () => { planCalls += 1; return spyPlan("wf-alpha", spy); },
          () => { runCalls += 1; return "never"; },
          {
            cwd: dir,
            workerEnv,
            replay: join(dir, "missing.ndjson"),
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.equal(error.kind, "tape_io");
          assert.deepEqual(error.details, { kind: "tape_io" });
          return true;
        },
      );
      assert.equal(planCalls, 0);
      assert.equal(runCalls, 0);
    }

    // Stage 1: corrupt replay tape -> tape_format; plan() and run() never called.
    {
      let planCalls = 0;
      let runCalls = 0;
      await assert.rejects(
        run(
          () => { planCalls += 1; return spyPlan("wf-alpha", spy); },
          () => { runCalls += 1; return "never"; },
          {
            cwd: dir,
            workerEnv,
            replay: corruptTape,
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.equal(error.kind, "tape_format");
          assert.deepEqual(error.details, { kind: "tape_format" });
          return true;
        },
      );
      assert.equal(planCalls, 0);
      assert.equal(runCalls, 0);
    }

    // Stage 1: existing record target -> tape_io; plan() and run() never called.
    {
      let planCalls = 0;
      let runCalls = 0;
      await assert.rejects(
        run(
          () => { planCalls += 1; return spyPlan("wf-alpha", spy); },
          () => { runCalls += 1; return "never"; },
          {
            cwd: dir,
            workerEnv,
            record: existingTarget,
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.equal(error.kind, "tape_io");
          assert.deepEqual(error.details, { kind: "tape_io" });
          return true;
        },
      );
      assert.equal(planCalls, 0);
      assert.equal(runCalls, 0);
    }

    // Stage 2: workflow mismatch -> tape_identity; plan() called once, run() never called.
    {
      let planCalls = 0;
      let runCalls = 0;
      await assert.rejects(
        run(
          () => { planCalls += 1; return spyPlan("wf-beta", spy); },
          () => { runCalls += 1; return "never"; },
          {
            cwd: dir,
            workerEnv,
            replay: sourceTape,
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.equal(error.kind, "tape_identity");
          assert.deepEqual(error.details, { kind: "tape_identity" });
          return true;
        },
      );
      assert.equal(planCalls, 1);
      assert.equal(runCalls, 0);
    }

    // Stage 2: policy mismatch -> tape_identity; plan() called once, run() never called.
    {
      let planCalls = 0;
      let runCalls = 0;
      await assert.rejects(
        run(
          () => {
            planCalls += 1;
            return { ...spyPlan("wf-alpha", spy), middleware: { pii: {} } };
          },
          () => { runCalls += 1; return "never"; },
          {
            cwd: dir,
            workerEnv,
            replay: sourceTape,
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.equal(error.kind, "tape_identity");
          assert.deepEqual(error.details, { kind: "tape_identity" });
          return true;
        },
      );
      assert.equal(planCalls, 1);
      assert.equal(runCalls, 0);
    }
  });
});

test("Stage 1 symlink collision between resume and record rejects with invalid_options before plan or run", {
  skip: skip || (process.platform === "win32" ? "symlinks need POSIX" : false),
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const sourceTape = join(dir, "source.ndjson");
    const linkTape = join(dir, "link.ndjson");

    await run(
      () => spyPlan("wf-symlink", spy),
      async (ctx) => (await ctx.cmd.spy(["seed"])).stdout.trim(),
      {
        cwd: dir,
        workerEnv,
        record: sourceTape,
        signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
      },
    );
    symlinkSync(sourceTape, linkTape);

    let planCalls = 0;
    let runCalls = 0;
    await assert.rejects(
      run(
        () => { planCalls += 1; return spyPlan("wf-symlink", spy); },
        () => { runCalls += 1; return "never"; },
        {
          cwd: dir,
          workerEnv,
          resume: sourceTape,
          record: linkTape,
          signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
        },
      ),
      (error) => {
        assert.ok(error instanceof OrnoError, String(error));
        assert.equal(error.kind, "invalid_options");
        assert.deepEqual(error.details, { kind: "invalid_options" });
        return true;
      },
    );
    assert.equal(planCalls, 0);
    assert.equal(runCalls, 0);
  });
});

test("AbortController.abort() during record produces a valid format-2 DuringScript interrupted recording that replays strictly", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const spy = writeSpy(dir);
    const tapePath = join(dir, "aborted.ndjson");
    const readyMarker = join(dir, "slow.ready");
    const controller = new AbortController();
    const guardTimer = setTimeout(() => controller.abort(new Error("test timeout")), RUN_TIMEOUT_MS);

    const plan = () => spyPlan("node-abort-record", spy);
    const recordPromise = run(
      plan,
      async (ctx) => {
        const first = await ctx.cmd.spy(["first"]);
        const second = await ctx.cmd.spy(["slow", readyMarker]);
        return [first.stdout.trim(), second.stdout.trim()];
      },
      {
        cwd: dir,
        workerEnv,
        record: tapePath,
        signal: controller.signal,
      },
    );

    let settled = false;
    recordPromise.then(() => { settled = true; }, () => { settled = true; });

    let slowPid;
    let slowPidExited = false;

    try {
      try {
        const waitDeadline = Date.now() + 15_000;
        while (!existsSync(readyMarker) && !settled && Date.now() < waitDeadline) {
          await delay(20);
        }
        assert.ok(existsSync(readyMarker), "slow spy did not write ready marker before abort");
        slowPid = readPidFile(readyMarker);
        assert.ok(slowPid !== undefined, "slow spy ready marker did not contain a valid PID");

        controller.abort();
        await assert.rejects(recordPromise, { name: "AbortError" });

        slowPidExited = await waitForProcessExit(slowPid, 5_000);
        assert.ok(slowPidExited, `slow spy process ${slowPid} was still alive after cancellation`);
      } finally {
        controller.abort();
        clearTimeout(guardTimer);
        await recordPromise.catch(() => {});
        slowPid ??= readPidFile(readyMarker);
        if (slowPid !== undefined && !slowPidExited) {
          killProcessBestEffort(slowPid, spy.script);
        }
      }

      assert.ok(existsSync(tapePath), "interrupted tape file must exist");
      const lines = readTapeLines(tapePath);
      assert.equal(lines[0].type, "header");
      assert.equal(lines[0].format_version, 2);
      assert.equal(lines[0].host, "node");
      assert.ok(
        lines.some((line) => line.type === "call" && line.node_id === "spy#1" && line.result?.resolved !== undefined),
        `expected settled spy#1 in ${JSON.stringify(lines)}`,
      );
      assert.ok(
        lines.some((line) => line.type === "call" && line.node_id === "spy#2" && line.result === "unsettled"),
        `expected unsettled spy#2 in ${JSON.stringify(lines)}`,
      );
      assert.ok(
        lines.some((line) => line.type === "interrupted" && line.stage === "during_script" && line.run_started === true),
        `expected DuringScript interruption marker in ${JSON.stringify(lines)}`,
      );

      // Verify the interrupted recording is strictly replayable with zero spy effects.
      clearEffects(spy.log);
      rmSync(readyMarker, { force: true });
      let replayedFirst;
      await assert.rejects(
        run(
          plan,
          async (ctx) => {
            const first = await ctx.cmd.spy(["first"]);
            replayedFirst = first.stdout.trim();
            await ctx.cmd.spy(["slow", readyMarker]);
            return "unreachable";
          },
          {
            cwd: dir,
            workerEnv,
            replay: tapePath,
            signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
          },
        ),
        (error) => {
          assert.ok(error instanceof OrnoError, String(error));
          assert.match(error.message, /interrupted/i);
          return true;
        },
      );
      assert.equal(replayedFirst, "first");
      assert.deepEqual(readEffects(spy.log), []);
      assert.equal(existsSync(readyMarker), false, "strict replay must not spawn slow spy");
    } finally {
      const replayPid = readPidFile(readyMarker);
      if (replayPid !== undefined && replayPid !== slowPid) {
        killProcessBestEffort(replayPid, spy.script);
      }
    }
  });
});

test("offline strict replay of callback_tools exempts omitted tools, validates explicit empty tools, and skips spy handlers", {
  skip,
}, async () => {
  await withTempDir(async (dir) => {
    const tapePath = join(dir, "callback-tools.ndjson");
    let fake = await FakeLlm.start();
    let plan;
    let recorded;
    const recordCalls = [];

    try {
      plan = callbackPlan(fake.baseUrl);
      fake.reply({ toolCalls: [{ name: "callback_lookup", input: { q: "ada" } }] });
      fake.reply({ text: "Ada is an admin." });
      recorded = await run(
        () => plan,
        async (ctx) => (await ctx.agent.helper("Who is ada?")).text,
        {
          cwd: dir,
          workerEnv,
          record: tapePath,
          tools: {
            lookup: (args) => {
              recordCalls.push(args);
              return { name: args.q, role: "admin" };
            },
          },
          signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
        },
      );
      assert.equal(recorded.output, "Ada is an admin.");
      assert.deepEqual(recordCalls, [{ q: "ada" }]);
      assert.equal(fake.requests.length, 2);
    } finally {
      if (fake !== undefined) {
        await fake.close();
        fake = undefined;
      }
    }

    // FakeLlm is closed now, proving all replays below are completely offline.

    // 1. Omitted tools (both absent property and explicit tools: undefined) succeeds offline.
    for (const extraOptions of [{}, { tools: undefined }]) {
      const replayedOmitted = await run(
        () => plan,
        async (ctx) => (await ctx.agent.helper("Who is ada?")).text,
        {
          cwd: dir,
          workerEnv,
          replay: tapePath,
          ...extraOptions,
          signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
        },
      );
      assert.equal(replayedOmitted.output, "Ada is an admin.");
      assert.equal(replayedOmitted.runId, recorded.runId);
    }

    // 2. Explicit empty tools: {} fails normal SDK callback_tools validation.
    await assert.rejects(
      run(
        () => plan,
        () => assert.fail("callback must not start when explicit tools: {} omits lookup"),
        {
          cwd: dir,
          workerEnv,
          replay: tapePath,
          tools: {},
          signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
        },
      ),
      (error) => {
        assert.ok(error instanceof Error && !(error instanceof OrnoError), `${error.name}: ${error.message}`);
        assert.match(error.message, /lookup/);
        return true;
      },
    );

    // 3. Explicit spy tools: { lookup: spy } passes validation and invokes spy 0 times.
    let spyInvocations = 0;
    const replayedWithSpy = await run(
      () => plan,
      async (ctx) => (await ctx.agent.helper("Who is ada?")).text,
      {
        cwd: dir,
        workerEnv,
        replay: tapePath,
        tools: {
          lookup: () => {
            spyInvocations += 1;
            return { name: "unexpected" };
          },
        },
        signal: AbortSignal.timeout(RUN_TIMEOUT_MS),
      },
    );
    assert.equal(replayedWithSpy.output, "Ada is an admin.");
    assert.equal(replayedWithSpy.runId, recorded.runId);
    assert.equal(spyInvocations, 0);
  });
});
