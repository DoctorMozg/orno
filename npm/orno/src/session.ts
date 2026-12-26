import { CallRegistry } from "./calls.js";
import { createRunContext, type RunContext } from "./context.js";
import {
  DeadlineTimer, HANDSHAKE_TIMEOUT_MS, SHUTDOWN_GRACE_MS, handshakeTimeout, runDeadline, runTimeout,
} from "./deadline.js";
import { OrnoError, protocolError, type OrnoErrorDetails } from "./errors.js";
import type { RunUsage } from "./events.js";
import { HookServer } from "./hookServer.js";
import { failFrame, jsonOutput, startFrame } from "./json.js";
import {
  abortError, checkTools, deliverEvent, missingCapability, warnOnVersionMismatch,
  type ParsedRunOptions, type Plan, type RunCallback, type RunResult,
} from "./options.js";
import type { PlanSpec } from "./pipeline-types.js";
import { EngineProcess } from "./process.js";
import {
  errorDetails, isRecord, isRunUsage, readFrame, type EngineFrame, type JsonValue,
} from "./protocol.js";
import { ToolServer } from "./tools.js";

const PROTOCOL: OrnoErrorDetails = Object.freeze({ kind: "protocol" });

interface Handshake<P extends PlanSpec> {
  readonly ctx: RunContext<P>;
  readonly runId: string;
}

export class RunSession<P extends PlanSpec> {
  readonly #parsed: ParsedRunOptions;
  readonly #engine: EngineProcess;
  readonly #spawnedAt: number;
  readonly #deadline = new DeadlineTimer();
  readonly #calls: CallRegistry;
  readonly #tools: ToolServer;
  readonly #hooks: HookServer;
  readonly #tasks = new Set<Promise<void>>();
  #stopped = false;
  #stopReason: unknown;
  #handshake: Handshake<P> | undefined;
  #started = false;
  #refusal: Extract<EngineFrame, { type: "refused" }> | undefined;
  #terminal: Extract<EngineFrame, { type: "finished" }> | undefined;
  #runFailure: OrnoErrorDetails | undefined;
  #runUsage: RunUsage | undefined;
  #returned: { output: unknown } | undefined;
  #taskFailure: { error: unknown } | undefined;
  #thrownByCallback: { error: unknown } | undefined;

  constructor(parsed: ParsedRunOptions, engine?: EngineProcess) {
    this.#parsed = parsed;
    this.#spawnedAt = performance.now();
    this.#engine = engine ?? new EngineProcess(parsed.cwd, parsed.workerEnv, parsed.extraArgs);
    const send = this.#engine.send.bind(this.#engine);
    this.#tools = new ToolServer(parsed.tools, send);
    this.#hooks = new HookServer(parsed.hooks, send);
    this.#calls = new CallRegistry({
      send,
      isStopped: () => this.#stopped,
      endedError: () => this.#endedError(),
      onRetireNode: (nodeId) => this.#retireNode(nodeId),
    });
  }

  async run(plan: Plan<P>, callback: RunCallback<NoInfer<P>, unknown>): Promise<RunResult<unknown>> {
    const { signal } = this.#parsed;
    const onAbort = (): void => { this.#abandon(); };
    signal?.addEventListener("abort", onAbort, { once: true });
    this.#deadline.arm(HANDSHAKE_TIMEOUT_MS, () => handshakeTimeout(this.#elapsedSecs()), (e) => this.#abandon(e));

    try {
      await this.#readLoop(plan, callback);
      return await this.#resolveOutcome();
    } finally {
      this.#deadline.clear();
      signal?.removeEventListener("abort", onAbort);
      this.#stop();
      await this.#engine.terminate(SHUTDOWN_GRACE_MS);
      // Arbitrary user promises can outlive shutdown; their rejection handlers stay attached.
      this.#tasks.clear();
    }
  }

  #elapsedSecs(): number {
    return (performance.now() - this.#spawnedAt) / 1000;
  }

  #retireNode(nodeId: string): void {
    this.#hooks.retireNode(nodeId);
    this.#tools.retireNode(nodeId);
  }

  // Pending callbacks get an AbortError so they unwind like a cancelled fetch.
  #endedError(): Error {
    return this.#parsed.signal?.aborted ? abortError() : abortError("Orno run already ended", this.#stopReason);
  }

  #stop(cause?: unknown): void {
    if (this.#stopped) return;
    this.#stopped = true;
    this.#stopReason = cause;
    this.#engine.closeInput();
    this.#tools.clear();
    this.#hooks.clear();
    this.#calls.failAll(this.#endedError());
  }

  // A hung worker never closes stdout, so the line loop must be ended from here.
  #abandon(cause?: unknown): void {
    this.#stop(cause);
    this.#engine.lines.close();
  }

  #track = (task: Promise<void>): void => {
    this.#tasks.add(task);
    void task.then(() => { this.#tasks.delete(task); }, (error: unknown) => {
      this.#tasks.delete(task);
      if (this.#stopped) return;
      if (this.#engine.isTransportFailure(error)) this.#stop(error);
      else {
        this.#taskFailure = { error };
        this.#abandon(error);
      }
    });
  };

  async #invoke(callback: RunCallback<NoInfer<P>, unknown>, context: RunContext<P>): Promise<void> {
    let value: unknown;
    let frame: { type: "finish"; output?: JsonValue };
    try {
      value = await callback(context);
      if (this.#stopped) return;
      frame = value === undefined ? { type: "finish" }
        : { type: "finish", output: jsonOutput(value, "run()", new Set()) };
    } catch (error) {
      if (this.#stopped) return;
      if (this.#engine.isTransportFailure(error)) throw error;
      this.#thrownByCallback = { error };
      this.#engine.send(failFrame(error));
      return;
    }
    this.#engine.send(frame);
    this.#returned = { output: value };
  }

  async #readLoop(plan: Plan<P>, callback: RunCallback<NoInfer<P>, unknown>): Promise<void> {
    try {
      for await (const line of this.#engine.lines) {
        if (this.#parsed.signal?.aborted) throw abortError();
        const frame = readFrame(line);
        if (this.#handshake === undefined && frame.type !== "ready" && frame.type !== "refused") {
          throw protocolError("Orno sent an SDK frame before ready");
        }
        if (this.#handleFrame(frame, plan, callback)) break;
      }
    } catch (error) {
      if (!this.#engine.isTransportFailure(error)) throw error;
      this.#stop(error);
    }
  }

  #handleFrame(frame: EngineFrame, plan: Plan<P>, callback: RunCallback<NoInfer<P>, unknown>): boolean {
    switch (frame.type) {
      case "refused":
        if (this.#started) throw protocolError("Orno refused an already-started SDK run");
        this.#refusal = frame;
        this.#stop();
        return true;
      case "ready":
        this.#handleReady(frame, plan);
        return false;
      case "started":
        if (this.#handshake === undefined || this.#started) throw protocolError("Orno started out of sequence");
        this.#started = true;
        this.#track(this.#invoke(callback, this.#handshake.ctx));
        return false;
      case "event":
        this.#handleEvent(frame);
        return false;
      case "reply":
        this.#calls.handleReply(frame);
        return false;
      case "finished":
        if (!this.#started && frame.ok) throw protocolError("Orno finished before the run started");
        this.#terminal = frame;
        this.#stop();
        return true;
      case "tool_call":
        if (!this.#started) throw protocolError("Orno sent a tool call before the run started");
        if (!this.#stopped && !this.#calls.isNodeCancelled(frame.agentNodeId)) {
          this.#tools.start(frame, this.#track);
        }
        return false;
      case "hook":
        if (!this.#started) throw protocolError("Orno sent a hook before the run started");
        if (!this.#stopped && !this.#calls.isNodeCancelled(frame.nodeId)) {
          this.#hooks.start(frame, this.#track);
        }
        return false;
      case "delta":
        this.#calls.handleDelta(frame);
        return false;
    }
  }

  #handleReady(frame: Extract<EngineFrame, { type: "ready" }>, plan: Plan<P>): void {
    if (this.#handshake !== undefined) throw protocolError("Orno sent a repeated ready frame");
    warnOnVersionMismatch(frame.version);
    if (this.#hooks.kinds.length > 0 && !frame.capabilities.includes("hooks")) {
      throw missingCapability("hooks", "loop hooks", frame.version);
    }
    const { env, secrets, options, tools, isReplay, hasExplicitTools, timeoutSecs } = this.#parsed;
    const effectiveEnv = frame.env !== undefined ? Object.freeze({ ...frame.env }) : env;
    const base = Object.freeze({ env: effectiveEnv, run: Object.freeze({ id: frame.runId }) });
    const value = plan(base);
    if (!isRecord(value) || typeof value.then === "function") {
      const error = new TypeError("plan() must return a plan object synchronously");
      if (isRecord(value)) {
        // The invalid asynchronous plan may still reject after this run stops.
        void Promise.resolve(value).catch((cause: unknown) => { error.cause = cause; });
      }
      throw error;
    }
    if (!isReplay || hasExplicitTools) checkTools(value, tools);
    this.#calls.setWorkerInfo(frame.version, frame.capabilities);
    this.#handshake = {
      ctx: createRunContext<P>(base, value, this.#calls.dispatch),
      runId: frame.runId,
    };
    this.#engine.send(startFrame(value, effectiveEnv, secrets, options, this.#hooks.kinds));
    const runPhase = runDeadline(value, timeoutSecs, this.#elapsedSecs());
    this.#deadline.arm(runPhase.ms, () => runTimeout(runPhase, this.#elapsedSecs()), (e) => this.#abandon(e));
  }

  #handleEvent(frame: Extract<EngineFrame, { type: "event" }>): void {
    const { event } = frame.event;
    const finished = event.type === "run_finished";
    if (finished && event.ok === false) this.#runFailure = errorDetails(event.error, "run");
    const usage = finished && isRunUsage(event.usage) ? { ...event.usage } : undefined;
    deliverEvent(this.#parsed.options, frame.event);
    if (finished) {
      // A failed run's own failure is the more useful error; the bad usage only adds context.
      if (usage === undefined) {
        throw new OrnoError("Orno emitted a run_finished event without valid usage", this.#runFailure ?? PROTOCOL);
      }
      this.#runUsage = usage;
    }
  }

  async #resolveOutcome(): Promise<RunResult<unknown>> {
    const { signal } = this.#parsed;
    if (signal?.aborted) throw abortError();
    if (this.#deadline.timedOut !== undefined) throw this.#deadline.timedOut;
    this.#deadline.clear();
    this.#stop();
    const exit = await this.#engine.terminate(SHUTDOWN_GRACE_MS);
    if (signal?.aborted) throw abortError();
    if (this.#taskFailure !== undefined) throw this.#taskFailure.error;
    if (this.#refusal !== undefined) throw new OrnoError(this.#refusal.message, this.#refusal.details);
    if (this.#terminal?.ok !== true || exit.code !== 0) {
      const error = this.#engine.failure(exit);
      const message = this.#terminal?.ok === false ? this.#terminal.error : error.message;
      const cause = this.#thrownByCallback === undefined ? error.cause : this.#thrownByCallback.error;
      if (this.#runFailure !== undefined) {
        const details = this.#runUsage === undefined ? this.#runFailure : { ...this.#runFailure, spend: this.#runUsage };
        throw new OrnoError(message, details, { cause });
      }
      if (this.#terminal?.ok === false) throw new OrnoError(message, error.details, { cause });
      if (exit.code === 0 && this.#engine.diagnostic() === undefined && this.#stopReason === undefined) {
        throw protocolError(this.#handshake === undefined ? "Orno closed without a ready frame"
          : "Orno closed without a finished frame");
      }
      throw error;
    }
    if (this.#handshake === undefined || this.#returned === undefined) {
      throw protocolError("Orno finished before the run callback returned");
    }
    if (this.#runUsage === undefined) throw new OrnoError("Orno finished without a run_finished event", PROTOCOL);
    // The callback runs locally. Orno's protected copy is available through onEvent.
    return { runId: this.#handshake.runId, output: this.#returned.output, usage: this.#runUsage };
  }
}
