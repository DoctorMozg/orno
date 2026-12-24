import { addAbortListener } from "node:events";
import { resolve } from "node:path";
import { isNativeError } from "node:util/types";
import { compatible, version } from "./binary.js";
import {
  createRunContext, type CallControls, type PlanContext, type RunContext, type StreamDelta,
} from "./context.js";
import { OrnoError, protocolError, type OrnoErrorDetails, type WorkerTimeoutDetails } from "./errors.js";
import { EngineProcess } from "./process.js";
import type { RunUsage } from "./events.js";
import { hookAbortReason, hookInvocation, registerHooks, type HookInvocation, type HookKind, type LoopHooks } from "./hooks.js";
import {
  errorDetails, isRecord, isRunUsage, readFrame, stringMap, type CallFrame, type DeltaFrame, type EngineFrame, type EventEnvelope,
  type FailFrame, type HookFrame, type JsonValue, type StartFrame, type ToolCallFrame,
} from "./protocol.js";
import type { PlanSpec, SecretRef } from "./pipeline-types.js";

export { OrnoError } from "./errors.js";
export type {
  OrnoErrorDetails, ProtocolErrorDetails, RefusalErrorDetails, RefusalKind,
  UnknownErrorDetails, WorkerErrorDetails, WorkerTimeoutDetails,
} from "./errors.js";
export { version, workerInfo, type WorkerInfo, type WorkerSource } from "./binary.js";

export type * from "./pipeline-types.js";
export type * from "./events.js";
// Both modules declare these with the same members; the pipeline copies win.
export type { BudgetKind, Effort, EffortResolution, MergeStatus, ToolDenialCode } from "./pipeline-types.js";
export { EVENT_TYPES, isEvent } from "./events.js";
export { isReportedUsage, type EventEnvelope, type JsonValue } from "./protocol.js";
export type { PlanContext, RunContext, SdkAgentCallOptions, StreamDelta } from "./context.js";
export { HookAbort, type AssistantTurn, type HookContext, type LlmCallKind, type LoopHooks, type ToolResultMessage } from "./hooks.js";

export type Plan<P extends PlanSpec = PlanSpec> = (ctx: PlanContext) => P;
export type RunCallback<P extends PlanSpec, Result> =
  (ctx: RunContext<P>) => Result | Promise<Result>;

type JsonData<T> =
  T extends null | boolean | number | string ? T
    : T extends (...args: never[]) => unknown ? never
      : T extends readonly unknown[] ? { [Key in keyof T]: JsonData<T[Key]> }
        : T extends object ? {
          [Key in keyof T]: Key extends string | number
            ? JsonData<T[Key]> | Extract<T[Key], undefined>
            : never;
        } : never;

type ValidReturn<T> = [Awaited<T>] extends [JsonData<Awaited<T>> | void] ? unknown : never;

/** Identifies the agent node that called the tool. */
export interface CallbackToolContext {
  readonly agentNodeId: string;
}

/** Serves the plan's matching `callback_tools` entry. */
export type CallbackToolFn = (args: Record<string, JsonValue>, context: CallbackToolContext) => JsonValue | Promise<JsonValue>;

export interface RunSignal {
  readonly aborted: boolean;
  addEventListener(type: "abort", listener: () => void, options: { once: true }): void;
  removeEventListener(type: "abort", listener: () => void): void;
}

export interface RunOptions {
  cwd?: string | undefined;
  env?: Readonly<Record<string, string>> | undefined;
  workerEnv?: Readonly<Record<string, string>> | undefined;
  /** Declared secret names mapped to their values; values never appear in events. */
  secrets?: Readonly<Record<string, string>> | undefined;
  signal?: RunSignal | undefined;
  /** Called synchronously for each event; an `async` function is rejected. */
  onEvent?: ((event: EventEnvelope) => void) | undefined;
  /** `"log"` (default) reports an `onEvent` exception as a warning; `"raise"` aborts the run. */
  onEventError?: "log" | "raise" | undefined;
  /** Bounds a hung worker. Defaults to the plan's `budget.timeout_secs` plus 60 seconds. */
  timeoutSecs?: number | undefined;
  /** `orno run --max-parallel`. */
  maxParallel?: number | undefined;
  /** `orno run --stderr-tail-bytes`: the cap on diagnostic and event excerpts. */
  excerptBytes?: number | undefined;
  /** `orno run --max-node-output-bytes`. */
  maxNodeOutputBytes?: number | undefined;
  /** One function per entry of the plan's `callback_tools`; the keys must match exactly. */
  tools?: Readonly<Record<string, CallbackToolFn>> | undefined;
  /** A handler allows the agent loop to continue by returning, or aborts it by throwing. */
  hooks?: LoopHooks | undefined;
  /** Path to record a portable NDJSON execution tape. */
  record?: string | undefined;
  /** Path to an existing NDJSON execution tape for strict offline replay. */
  replay?: string | undefined;
  /** Path to an existing NDJSON execution tape to resume from. */
  resume?: string | undefined;
}

export interface RunResult<Result> {
  readonly runId: string;
  readonly output: Result;
  /** What the whole run spent, as `run_finished.usage` reports it. */
  readonly usage: RunUsage;
}

export function secret(name: string, options: { prefix?: string } = {}): SecretRef {
  if (typeof name !== "string" || name.length === 0) {
    throw new TypeError("secret() needs a non-empty name");
  }
  const { prefix } = options;
  if (prefix !== undefined && typeof prefix !== "string") {
    throw new TypeError("secret() prefix must be a string");
  }
  return Object.freeze(prefix === undefined ? { $secret: name } : { $secret: name, prefix });
}

// Details of an error raised because the worker broke the SDK protocol.
const PROTOCOL: OrnoErrorDetails = Object.freeze({ kind: "protocol" });

const SHUTDOWN_GRACE_MS = 10_000;
const HANDSHAKE_TIMEOUT_MS = 30_000;
// The worker enforces the budget itself; this margin covers MCP setup and drain.
const TIMEOUT_MARGIN_MS = 60_000;
// Node's timers fire immediately for delays above a signed 32-bit integer.
const MAX_TIMER_MS = 2 ** 31 - 1;

interface PendingCall {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
  onDelta?: (delta: StreamDelta) => void;
  signal?: RunSignal;
  nodeId?: string;
}

function missingCapability(capability: string, feature: string, workerVersion: string): OrnoError {
  return new OrnoError(
    `Orno worker ${workerVersion} does not support ${feature}; upgrade orno to match the SDK`,
    { kind: "protocol", capability, worker_version: workerVersion },
  );
}

function abortError(message = "Orno run aborted", cause?: unknown): Error {
  const error = new Error(message, cause === undefined ? undefined : { cause });
  error.name = "AbortError";
  return error;
}

// The worker keeps a stack's last eight lines; Node lists the innermost frames first.
const STACK_LINES = 8;

function handshakeTimeout(elapsedSecs: number): OrnoError {
  const details: WorkerTimeoutDetails = {
    kind: "worker_timeout", phase: "handshake", timeout_secs: HANDSHAKE_TIMEOUT_MS / 1000, elapsed_secs: elapsedSecs,
  };
  return new OrnoError(`The Orno worker did not open the SDK session within ${details.timeout_secs} seconds`, details);
}

/** The run-phase timer, armed once the start frame is sent. */
interface RunDeadline {
  readonly ms: number;
  readonly budgetSecs: number | undefined;
  readonly armedAtSecs: number;
}

function runDeadline(plan: Record<string, unknown>, requestedSecs: number | undefined, armedAtSecs: number): RunDeadline {
  const budget = plan.budget;
  const seconds = isRecord(budget) ? budget.timeout_secs : undefined;
  // The worker rejects an invalid budget before the run starts.
  const budgetSecs = typeof seconds === "number" && seconds > 0 ? seconds : undefined;
  const ms = requestedSecs !== undefined ? requestedSecs * 1000
    : Math.min((budgetSecs ?? 0) * 1000 + TIMEOUT_MARGIN_MS, MAX_TIMER_MS);
  return { ms, budgetSecs, armedAtSecs };
}

function runTimeout(deadline: RunDeadline, elapsedSecs: number): OrnoError {
  const timeoutSecs = deadline.ms / 1000;
  const details: WorkerTimeoutDetails = {
    kind: "worker_timeout", phase: "run", timeout_secs: timeoutSecs, elapsed_secs: elapsedSecs,
    ...(deadline.budgetSecs === undefined ? {} : { budget_secs: deadline.budgetSecs }),
    margin_secs: TIMEOUT_MARGIN_MS / 1000,
  };
  const total = (deadline.armedAtSecs + timeoutSecs).toFixed(1);
  return new OrnoError(
    `The Orno worker did not finish the run within ${total} seconds of starting `
      + `(${timeoutSecs} s run timeout after a ${deadline.armedAtSecs.toFixed(1)} s handshake)`,
    details,
  );
}

function secretMap(secrets: unknown): Readonly<Record<string, string>> {
  if (secrets === undefined) return Object.freeze({});
  if (!isRecord(secrets) || ![Object.prototype, null].includes(Object.getPrototypeOf(secrets))) {
    throw new TypeError("secrets must be a plain object mapping secret names to values");
  }
  // Messages name a bad secret, never its value.
  for (const [name, value] of Object.entries(secrets)) {
    if (name === "") throw new TypeError("a secret name is empty");
    if (name.includes("=")) throw new TypeError(`secret name ${JSON.stringify(name)} contains "="`);
    if (typeof value !== "string") {
      throw new TypeError(`secret ${JSON.stringify(name)} must have a string value, got ${typeof value}`);
    }
  }
  return Object.freeze({ ...secrets } as Record<string, string>);
}

function toolMap(tools: unknown): Readonly<Record<string, CallbackToolFn>> {
  if (tools === undefined) return Object.freeze({});
  if (!isRecord(tools) || ![Object.prototype, null].includes(Object.getPrototypeOf(tools))) {
    throw new TypeError("tools must be a plain object mapping callback tool names to functions");
  }
  for (const [name, handler] of Object.entries(tools)) {
    if (typeof handler !== "function") throw new TypeError(`tool ${JSON.stringify(name)} must be a function`);
  }
  return Object.freeze({ ...tools } as Record<string, CallbackToolFn>);
}

function tapePath(name: "record" | "replay" | "resume", value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") throw new TypeError(`${name} must be a string`);
  if (value.trim() === "") {
    throw new OrnoError(`${name} path must not be empty`, { kind: "invalid_options" });
  }
  if (value.includes("\0")) {
    throw new OrnoError(`${name} path must not contain a NUL byte`, { kind: "invalid_options" });
  }
  return value;
}

function tapeArgs(options: RunOptions, cwd: string | undefined): { args: readonly string[]; isReplay: boolean } {
  const record = tapePath("record", options.record);
  const replay = tapePath("replay", options.replay);
  const resume = tapePath("resume", options.resume);
  if (record === undefined && replay === undefined && resume === undefined) {
    return { args: [], isReplay: false };
  }
  if (replay !== undefined && record !== undefined) {
    throw new OrnoError("replay cannot be combined with record", { kind: "invalid_options" });
  }
  if (replay !== undefined && resume !== undefined) {
    throw new OrnoError("replay cannot be combined with resume", { kind: "invalid_options" });
  }
  if (record !== undefined && resume !== undefined) {
    const base = cwd !== undefined ? resolve(cwd) : process.cwd();
    if (resolve(base, record) === resolve(base, resume)) {
      throw new OrnoError("record and resume paths must be different files", { kind: "invalid_options" });
    }
  }
  const args = ["--host", "node"];
  if (record !== undefined) args.push(`--record=${record}`);
  if (replay !== undefined) args.push(`--replay=${replay}`);
  if (resume !== undefined) args.push(`--resume=${resume}`);
  return { args, isReplay: replay !== undefined };
}

/** Every declared callback tool needs a handler, and every handler a declaration. */
function checkTools(plan: Record<string, unknown>, tools: Readonly<Record<string, CallbackToolFn>>): void {
  const declared = isRecord(plan.callback_tools) ? Object.keys(plan.callback_tools) : [];
  const given = Object.keys(tools);
  const missing = declared.filter((name) => !Object.hasOwn(tools, name)).sort();
  const extra = given.filter((name) => !declared.includes(name)).sort();
  const problems: string[] = [];
  if (missing.length > 0) problems.push(`no handler in tools for callback_tools ${missing.join(", ")}`);
  if (extra.length > 0) problems.push(`tools handlers ${extra.join(", ")} have no callback_tools declaration`);
  if (problems.length > 0) throw new Error(`The tools do not match the plan: ${problems.join("; ")}`);
}

function checkOnEvent(onEvent: unknown, policy: unknown): void {
  if (policy !== undefined && policy !== "log" && policy !== "raise") {
    throw new TypeError(`onEventError must be "log" or "raise", got ${String(policy)}`);
  }
  if (onEvent === undefined) return;
  if (typeof onEvent !== "function") throw new TypeError("onEvent must be a function");
  // Events are delivered inline from the read loop, which cannot await them.
  if (Object.prototype.toString.call(onEvent) === "[object AsyncFunction]") {
    throw new TypeError("onEvent must be a synchronous function, not an async function");
  }
}

function deliverEvent(options: RunOptions, envelope: EventEnvelope): void {
  try {
    const result: unknown = options.onEvent?.(envelope);
    if (isRecord(result) && typeof result.then === "function") {
      throw new TypeError("onEvent must be synchronous; it returned a promise");
    }
  } catch (error) {
    if (options.onEventError === "raise") throw error;
    const reason = error instanceof Error ? error.message : String(error);
    process.emitWarning(`onEvent threw for a ${envelope.event.type} event; the run continues: ${reason}`, {
      type: "OrnoWarning", code: "ORNO_ON_EVENT_ERROR",
    });
  }
}

function errorCategory(error: unknown): string {
  // Native branding avoids reading properties or invoking proxy traps on the thrown value.
  return isNativeError(error) ? "Error" : typeof error;
}

function warnDeltaError(nodeId: string, diagnostic: string): void {
  process.emitWarning(`onDelta failed for ${nodeId} (${diagnostic}). The call continues.`, {
    type: "OrnoWarning", code: "ORNO_ON_DELTA_ERROR",
  });
}

function deliverDelta(onDelta: (delta: StreamDelta) => void, frame: DeltaFrame): void {
  try {
    const result: unknown = onDelta(Object.freeze({ kind: frame.kind, text: frame.text, nodeId: frame.nodeId }));
    if (result === null || (typeof result !== "object" && typeof result !== "function")) return;
    const then: unknown = Reflect.get(result, "then");
    // Ignore ordinary generator objects returned by synchronous wrappers, like other non-thenables.
    if (typeof then !== "function") return;

    // Keep native settlement while dropping fulfillment values to avoid recursive then lookups.
    void Promise.resolve({
      then(resolve: (value: unknown) => void, reject: (reason: unknown) => void): void {
        Reflect.apply(then, result, [(): void => resolve(undefined), reject]);
      },
    }).catch((error: unknown) => {
      warnDeltaError(frame.nodeId, errorCategory(error));
    });
    warnDeltaError(frame.nodeId, "Error: onDelta returned a promise");
  } catch (error) {
    warnDeltaError(frame.nodeId, errorCategory(error));
  }
}

function warnOnVersionMismatch(workerVersion: string): void {
  if (!compatible(workerVersion)) {
    process.emitWarning(
      `Orno worker version ${workerVersion} does not match the SDK version ${version}; `
        + "their major.minor should be equal",
      { type: "OrnoWarning", code: "ORNO_VERSION_MISMATCH" },
    );
  }
}

function failFrame(error: unknown): FailFrame {
  if (!(error instanceof Error)) return { type: "fail", message: String(error), error_type: typeof error, stack: "" };
  const header = Error.prototype.toString.call(error);
  const stack = typeof error.stack === "string" && error.stack.startsWith(header + "\n")
    ? error.stack.slice(header.length + 1).split("\n").slice(0, STACK_LINES).join("\n") : "";
  return { type: "fail", message: error.message, error_type: error.name, stack };
}

function startFrame(plan: PlanSpec, env: Readonly<Record<string, string>>, secrets: Readonly<Record<string, string>>,
  options: RunOptions, hooks: readonly HookKind[]): StartFrame {
  // The worker checks the ranges, exactly as for the matching `orno run` flags.
  const { maxParallel, excerptBytes, maxNodeOutputBytes } = options;
  return {
    type: "start", plan, env, secrets,
    ...(maxParallel === undefined ? {} : { max_parallel: maxParallel }),
    ...(excerptBytes === undefined ? {} : { excerpt_bytes: excerptBytes }),
    ...(maxNodeOutputBytes === undefined ? {} : { max_node_output_bytes: maxNodeOutputBytes }),
    ...(hooks.length === 0 ? {} : { hooks }),
  };
}

function callError(detail: unknown): OrnoError {
  const details = errorDetails(detail, "node");
  if (details === undefined || !isRecord(detail) || typeof detail.message !== "string") {
    throw protocolError("Orno emitted a malformed call error");
  }
  return new OrnoError(detail.message, details);
}

// `source` names what produced the value, `run()` or a callback tool, in the error messages.
function jsonOutput(value: unknown, source: string, seen: Set<object>): JsonValue {
  if (value === null || typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError(`${source} must return finite numbers`);
    return value;
  }
  if (typeof value === "bigint") throw new TypeError(`${source} cannot return a BigInt`);
  if (typeof value !== "object") throw new TypeError(`${source} must return JSON values`);
  if (seen.has(value)) throw new TypeError(`${source} cannot return a cyclic value`);
  seen.add(value);
  try {
    if (Array.isArray(value)) return Array.from(value, (item: unknown) => jsonOutput(item, source, seen));
    if (!isRecord(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
      throw new TypeError(`${source} must return plain JSON objects`);
    }
    const entries = [];
    for (const [key, item] of Object.entries(value)) {
      if (item !== undefined) entries.push([key, jsonOutput(item, source, seen)] as const);
    }
    return Object.fromEntries(entries);
  } finally {
    seen.delete(value);
  }
}

/** Run regular Node.js callbacks against the Orno engine. */
export function run<P extends PlanSpec, Result>(
  plan: Plan<P>,
  callback: (ctx: RunContext<NoInfer<P>>) => Result & ValidReturn<NoInfer<Result>>,
  options?: RunOptions,
): Promise<RunResult<Awaited<Result>>>;
export async function run<P extends PlanSpec>(
  plan: Plan<P>, callback: RunCallback<NoInfer<P>, unknown>, options: RunOptions = {},
): Promise<RunResult<unknown>> {
  const { signal, timeoutSecs } = options;
  if (signal?.aborted) throw abortError();
  if (typeof plan !== "function" || typeof callback !== "function") {
    throw new TypeError("orno.run() requires plan and run callbacks");
  }
  if (timeoutSecs !== undefined
    && (typeof timeoutSecs !== "number" || !(timeoutSecs > 0) || timeoutSecs * 1000 > MAX_TIMER_MS)) {
    throw new RangeError(
      `timeoutSecs must be a positive number up to ${MAX_TIMER_MS / 1000}, got ${String(timeoutSecs)}`,
    );
  }
  const secrets = secretMap(options.secrets);
  const rawTools = options.tools;
  const hasExplicitTools = rawTools !== undefined;
  const tools = toolMap(rawTools);
  const hooks = registerHooks(options.hooks);
  checkOnEvent(options.onEvent, options.onEventError);
  const env = stringMap(options.env, "env") ?? Object.freeze({});
  const workerEnv = stringMap(options.workerEnv, "workerEnv");
  const cwd = options.cwd;
  if (cwd !== undefined && typeof cwd !== "string") throw new TypeError("cwd must be a string");
  const { args: extraArgs, isReplay } = tapeArgs(options, cwd);
  const spawnedAt = performance.now();
  const elapsedSecs = (): number => (performance.now() - spawnedAt) / 1000;
  const engine = new EngineProcess(cwd, workerEnv, extraArgs);
  const pending = new Map<number, PendingCall>();
  const tasks = new Set<Promise<void>>();
  const callbacks = new Map<number, string>();
  const pendingHooks = new Map<number, string>();
  const ordinals = new Map<string, number>();
  const cancelledNodes = new Set<string>();
  const retireNode = (nodeId: string): void => {
    for (const [id, node] of pendingHooks) if (node === nodeId) pendingHooks.delete(id);
    for (const [id, node] of callbacks) if (node === nodeId) callbacks.delete(id);
  };
  let id = 0;
  let stopped = false;
  let handshake: { ctx: RunContext<P>; runId: string; version: string; capabilities: readonly string[] } | undefined;
  let started = false;
  let refusal: Extract<EngineFrame, { type: "refused" }> | undefined;
  let terminal: Extract<EngineFrame, { type: "finished" }> | undefined;
  let runFailure: OrnoErrorDetails | undefined;
  let runUsage: RunUsage | undefined;
  let returned: { output: unknown } | undefined;
  let taskFailure: { error: unknown } | undefined;
  let thrownByCallback: { error: unknown } | undefined;
  let timedOut: OrnoError | undefined;
  let deadline: ReturnType<typeof setTimeout> | undefined;
  let stopReason: unknown;

  // Pending callbacks get an AbortError so they unwind like a cancelled fetch.
  const endedError = (): Error =>
    signal?.aborted ? abortError() : abortError("Orno run already ended", stopReason);
  const stop = (cause?: unknown): void => {
    if (stopped) return;
    stopped = true;
    stopReason = cause;
    engine.closeInput();
    callbacks.clear();
    pendingHooks.clear();
    const error = endedError();
    for (const request of pending.values()) request.reject(error);
    pending.clear();
  };
  // A hung worker never closes stdout, so the line loop must be ended from here.
  const abandon = (cause?: unknown): void => {
    stop(cause);
    engine.lines.close();
  };
  const track = (task: Promise<void>): void => {
    tasks.add(task);
    void task.then(() => { tasks.delete(task); }, (error: unknown) => {
      tasks.delete(task);
      if (stopped) return;
      if (engine.isTransportFailure(error)) stop(error);
      else {
        taskFailure = { error };
        abandon(error);
      }
    });
  };
  const arm = (ms: number, expired: () => OrnoError): void => {
    clearTimeout(deadline);
    deadline = setTimeout(() => {
      timedOut = expired();
      abandon(timedOut);
    }, ms);
  };
  const onAbort = (): void => { abandon(); };
  signal?.addEventListener("abort", onAbort, { once: true });
  arm(HANDSHAKE_TIMEOUT_MS, () => handshakeTimeout(elapsedSecs()));

  const dispatch = <Reply>(call: Omit<CallFrame, "type" | "id">, controls: CallControls = {}): Promise<Reply> => {
    if (stopped) return Promise.reject(endedError());
    const callSignal = controls.signal;
    // Nothing has reached the worker yet, so an aborted call needs no capability.
    if (callSignal?.aborted) {
      return Promise.reject(new OrnoError("Orno call was cancelled before it started", { kind: "cancelled", reason: "cancelled before the call started" }));
    }
    if (callSignal !== undefined && handshake?.capabilities.includes("cancel") !== true) {
      return Promise.reject(missingCapability("cancel", "per-call cancel", handshake?.version ?? "unknown"));
    }
    const { onDelta } = controls;
    if (onDelta !== undefined && handshake?.capabilities.includes("deltas") !== true) {
      return Promise.reject(missingCapability("deltas", "streamed text deltas", handshake?.version ?? "unknown"));
    }
    const callId = ++id;
    return new Promise((resolve, reject) => {
      let callSent = false;
      let cancelRequested = false;
      let cancelSent = false;
      const sendCancel = (): void => {
        if (cancelSent || stopped) return;
        cancelSent = true;
        const nodeId = pending.get(callId)?.nodeId;
        if (nodeId !== undefined) {
          cancelledNodes.add(nodeId);
          retireNode(nodeId);
        }
        try {
          engine.send({ type: "cancel", id: callId });
        } catch {
          // A disconnected worker is reported by the run itself.
        }
      };
      // Serializing the payload can run user code that aborts; the cancel must follow the call frame.
      const onCallAbort = (): void => {
        // The reply entry stays so the cancelled reply is consumed; only the delta reader retires.
        const entry = pending.get(callId);
        if (entry !== undefined) delete entry.onDelta;
        if (callSent) sendCancel();
        else cancelRequested = true;
      };
      const nativeSignal = callSignal instanceof AbortSignal ? callSignal : undefined;
      let subscription: Disposable | undefined;
      const release = (): void => {
        if (nativeSignal !== undefined) subscription?.[Symbol.dispose]();
        else callSignal?.removeEventListener("abort", onCallAbort);
      };
      // The pinned Rust engine sends the result shape of the matching host operation.
      pending.set(callId, {
        resolve: (value) => { release(); resolve(value as Reply); },
        reject: (error) => { release(); reject(error); },
        ...(onDelta === undefined ? {} : { onDelta }),
        ...(callSignal === undefined ? {} : { signal: callSignal }),
      });
      try {
        if (nativeSignal !== undefined) subscription = addAbortListener(nativeSignal, onCallAbort);
        else callSignal?.addEventListener("abort", onCallAbort, { once: true });
        engine.send({ ...call, type: "call", id: callId, ...(onDelta === undefined ? {} : { stream: true }) });
        // The worker allocates its per-name ordinal in wire order.
        const ordinal = (ordinals.get(call.name) ?? 0) + 1;
        ordinals.set(call.name, ordinal);
        const request = pending.get(callId);
        if (request !== undefined) request.nodeId = `${call.name}#${ordinal}`;
      } catch (error) {
        pending.delete(callId);
        release();
        reject(error);
        return;
      }
      callSent = true;
      if (cancelRequested || callSignal?.aborted) sendCancel();
    });
  };

  // A handler failure goes to the model as a tool error; the run carries on.
  const callTool = async (call: ToolCallFrame): Promise<void> => {
    let reply: { ok: boolean; content: JsonValue };
    try {
      const handler = tools[call.tool];
      if (handler === undefined) throw new Error(`no handler for callback tool ${call.tool}`);
      const result = (await handler(call.args, Object.freeze({ agentNodeId: call.agentNodeId }))) ?? null;
      if (!callbacks.has(call.id)) return;
      reply = { ok: true, content: jsonOutput(result, `callback tool ${call.tool}`, new Set()) };
    } catch (error) {
      if (!callbacks.has(call.id)) return;
      console.error(`Orno callback tool ${call.tool} threw; the model receives the error:`, error);
      const reason = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
      reply = { ok: false, content: reason };
    }
    if (callbacks.delete(call.id)) engine.send({ type: "tool_result", id: call.id, ...reply });
  };

  const runHook = async (frame: HookFrame, handler: HookInvocation): Promise<void> => {
    const abort = await hookAbortReason(handler, frame.hook);
    if (pendingHooks.delete(frame.id)) {
      engine.send({ type: "hook_result", id: frame.id, ...(abort === undefined ? {} : { abort }) });
    }
  };

  const invoke = async (context: RunContext<P>): Promise<void> => {
    let value: unknown;
    let frame: { type: "finish"; output?: JsonValue };
    try {
      value = await callback(context);
      if (stopped) return;
      frame = value === undefined ? { type: "finish" }
        : { type: "finish", output: jsonOutput(value, "run()", new Set()) };
    } catch (error) {
      if (stopped) return;
      if (engine.isTransportFailure(error)) throw error;
      thrownByCallback = { error };
      engine.send(failFrame(error));
      return;
    }
    engine.send(frame);
    returned = { output: value };
  };

  try {
    try {
      frames: for await (const line of engine.lines) {
        if (signal?.aborted) throw abortError();
        const frame = readFrame(line);
        if (handshake === undefined && frame.type !== "ready" && frame.type !== "refused") {
          throw protocolError("Orno sent an SDK frame before ready");
        }
        switch (frame.type) {
          case "refused":
            if (started) throw protocolError("Orno refused an already-started SDK run");
            refusal = frame;
            stop();
            break frames;
          case "ready": {
            if (handshake !== undefined) throw protocolError("Orno sent a repeated ready frame");
            warnOnVersionMismatch(frame.version);
            if (hooks.kinds.length > 0 && !frame.capabilities.includes("hooks")) {
              throw missingCapability("hooks", "loop hooks", frame.version);
            }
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
            handshake = {
              ctx: createRunContext<P>(base, value, dispatch), runId: frame.runId,
              version: frame.version, capabilities: frame.capabilities,
            };
            engine.send(startFrame(value, effectiveEnv, secrets, options, hooks.kinds));
            const runPhase = runDeadline(value, timeoutSecs, elapsedSecs());
            arm(runPhase.ms, () => runTimeout(runPhase, elapsedSecs()));
            break;
          }
          case "started":
            if (handshake === undefined || started) throw protocolError("Orno started out of sequence");
            started = true;
            track(invoke(handshake.ctx));
            break;
          case "event": {
            const { event } = frame.event;
            const finished = event.type === "run_finished";
            if (finished && event.ok === false) runFailure = errorDetails(event.error, "run");
            const usage = finished && isRunUsage(event.usage) ? { ...event.usage } : undefined;
            deliverEvent(options, frame.event);
            if (finished) {
              // A failed run's own failure is the more useful error; the bad usage only adds context.
              if (usage === undefined) {
                throw new OrnoError("Orno emitted a run_finished event without valid usage", runFailure ?? PROTOCOL);
              }
              runUsage = usage;
            }
            break;
          }
          case "reply": {
            const request = pending.get(frame.id);
            if (request === undefined) {
              if (stopped) break;
              throw protocolError(`Orno replied to unknown SDK call ${frame.id}`);
            }
            const error = frame.ok ? undefined : callError(frame.value);
            pending.delete(frame.id);
            if (request.nodeId !== undefined) retireNode(request.nodeId);
            if (error === undefined) request.resolve(frame.value);
            else request.reject(error);
            break;
          }
          case "finished":
            if (!started && frame.ok) throw protocolError("Orno finished before the run started");
            terminal = frame;
            stop();
            break frames;
          case "tool_call":
            if (!started) throw protocolError("Orno sent a tool call before the run started");
            if (stopped || cancelledNodes.has(frame.agentNodeId)) break;
            if (callbacks.has(frame.id)) throw protocolError("Orno repeated an active callback tool id");
            callbacks.set(frame.id, frame.agentNodeId);
            track(callTool(frame));
            break;
          case "hook": {
            if (!started) throw protocolError("Orno sent a hook before the run started");
            if (stopped || cancelledNodes.has(frame.nodeId)) break;
            if (pendingHooks.has(frame.id)) throw protocolError("Orno repeated an active hook id");
            const handler = hookInvocation(hooks.handlers, frame);
            if (handler === undefined) throw protocolError(`Orno sent an unregistered hook ${frame.hook}`);
            pendingHooks.set(frame.id, frame.nodeId);
            track(runHook(frame, handler));
            break;
          }
          case "delta": {
            const request = pending.get(frame.id);
            if (request?.onDelta !== undefined) {
              // A structural signal can report abort before it notifies the listener.
              if (request.signal?.aborted === true) delete request.onDelta;
              else deliverDelta(request.onDelta, frame);
            }
            break;
          }
        }
      }
    } catch (error) {
      if (!engine.isTransportFailure(error)) throw error;
      stop(error);
    }

    if (signal?.aborted) throw abortError();
    if (timedOut !== undefined) throw timedOut;
    clearTimeout(deadline);
    stop();
    const exit = await engine.terminate(SHUTDOWN_GRACE_MS);
    if (signal?.aborted) throw abortError();
    if (taskFailure !== undefined) throw taskFailure.error;
    if (refusal !== undefined) throw new OrnoError(refusal.message, refusal.details);
    if (terminal?.ok !== true || exit.code !== 0) {
      const error = engine.failure(exit);
      const message = terminal?.ok === false ? terminal.error : error.message;
      const cause = thrownByCallback === undefined ? error.cause : thrownByCallback.error;
      if (runFailure !== undefined) {
        const details = runUsage === undefined ? runFailure : { ...runFailure, spend: runUsage };
        throw new OrnoError(message, details, { cause });
      }
      if (terminal?.ok === false) throw new OrnoError(message, error.details, { cause });
      if (exit.code === 0 && engine.diagnostic() === undefined && stopReason === undefined) {
        throw protocolError(handshake === undefined ? "Orno closed without a ready frame"
          : "Orno closed without a finished frame");
      }
      throw error;
    }
    if (handshake === undefined || returned === undefined) {
      throw protocolError("Orno finished before the run callback returned");
    }
    if (runUsage === undefined) throw new OrnoError("Orno finished without a run_finished event", PROTOCOL);
    // The callback runs locally. Orno's protected copy is available through onEvent.
    return { runId: handshake.runId, output: returned.output, usage: runUsage };
  } finally {
    clearTimeout(deadline);
    signal?.removeEventListener("abort", onAbort);
    stop();
    await engine.terminate(SHUTDOWN_GRACE_MS);
    // Arbitrary user promises can outlive shutdown; their rejection handlers stay attached.
    tasks.clear();
  }
}
