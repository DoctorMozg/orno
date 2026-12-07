import { createRunContext, type PlanContext, type RunContext } from "./context.js";
import { EngineProcess } from "./process.js";
import { isRecord, readFrame, type CallFrame, type EngineFrame, type EventEnvelope, type JsonValue } from "./protocol.js";
import type { OrnoError as PipelineCallError, PlanSpec, SecretRef } from "./pipeline-types.js";

export type * from "./pipeline-types.js";
export type * from "./events.js";
// Both modules declare these with the same members; the pipeline copies win.
export type { BudgetKind, MergeStatus, ToolDenialCode } from "./pipeline-types.js";
export { EVENT_TYPES, isEvent } from "./events.js";
export { isReportedUsage, type EventEnvelope, type JsonValue } from "./protocol.js";
export type { PlanContext, RunContext } from "./context.js";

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

export interface RunSignal {
  readonly aborted: boolean;
  addEventListener(type: "abort", listener: () => void, options: { once: true }): void;
  removeEventListener(type: "abort", listener: () => void): void;
}

export interface RunOptions {
  cwd?: string;
  env?: Readonly<Record<string, string>>;
  workerEnv?: Readonly<Record<string, string>>;
  secrets?: readonly string[];
  signal?: RunSignal;
  onEvent?: (event: EventEnvelope) => void;
  /** Bounds a hung worker. Defaults to the plan's `budget.timeout_secs` plus 60 seconds. */
  timeoutSecs?: number;
}

export interface RunResult<Result> {
  readonly runId: string;
  readonly output: Result;
}

export interface OrnoErrorDetails {
  readonly kind: string;
  readonly [key: string]: unknown;
}

// The worker's call-error fields remain available directly on the exception.
export interface OrnoError extends Omit<PipelineCallError, keyof Error | "kind"> {}

export class OrnoError extends Error {
  override readonly name = "OrnoError";
  readonly kind: string;
  readonly details: OrnoErrorDetails;

  constructor(message: string, details: OrnoErrorDetails, options?: ErrorOptions) {
    super(message, options);
    this.kind = details.kind;
    this.details = Object.freeze({ ...details });
    for (const [key, value] of Object.entries(this.details)) {
      if (!(key in this)) {
        Object.defineProperty(this, key, { value, enumerable: true, configurable: true, writable: true });
      }
    }
  }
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

const SHUTDOWN_GRACE_MS = 10_000;
const HANDSHAKE_TIMEOUT_MS = 30_000;
// The worker enforces the budget itself; this margin covers MCP setup and drain.
const TIMEOUT_MARGIN_MS = 60_000;
// Node's timers fire immediately for delays above a signed 32-bit integer.
const MAX_TIMER_MS = 2 ** 31 - 1;

interface PendingCall {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
}

function abortError(message = "Orno run aborted", cause?: unknown): Error {
  const error = new Error(message, cause === undefined ? undefined : { cause });
  error.name = "AbortError";
  return error;
}

function workerTimeout(ms: number, stage: string): OrnoError {
  const seconds = ms / 1000;
  return new OrnoError(`The Orno worker did not ${stage} within ${seconds} seconds`, {
    kind: "worker_timeout",
    timeout_secs: seconds,
  });
}

function runTimeoutMs(plan: Record<string, unknown>, requestedSecs: number | undefined): number {
  if (requestedSecs !== undefined) return requestedSecs * 1000;
  const budget = plan.budget;
  const seconds = isRecord(budget) ? budget.timeout_secs : undefined;
  // The worker rejects an invalid budget before the run starts.
  if (typeof seconds !== "number" || !(seconds > 0)) return TIMEOUT_MARGIN_MS;
  return Math.min(seconds * 1000 + TIMEOUT_MARGIN_MS, MAX_TIMER_MS);
}

function isErrorDetails(value: unknown): value is OrnoErrorDetails {
  return isRecord(value) && typeof value.kind === "string";
}

function callError(detail: unknown): Error {
  if (!isErrorDetails(detail) || typeof detail.message !== "string") {
    return new Error("Orno emitted a malformed call error");
  }
  return new OrnoError(detail.message, detail);
}

function jsonOutput(value: unknown, seen: Set<object>): JsonValue {
  if (value === null || typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("run() must return finite numbers");
    return value;
  }
  if (typeof value !== "object") throw new TypeError("run() must return JSON values");
  if (seen.has(value)) throw new TypeError("run() cannot return a cyclic value");
  seen.add(value);
  try {
    if (Array.isArray(value)) return Array.from(value, (item: unknown) => jsonOutput(item, seen));
    if (!isRecord(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
      throw new TypeError("run() must return plain JSON objects");
    }
    const entries = [];
    for (const [key, item] of Object.entries(value)) {
      if (item !== undefined) entries.push([key, jsonOutput(item, seen)] as const);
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
  const env = Object.freeze({ ...options.env });
  const secrets = [...(options.secrets ?? [])];
  const engine = new EngineProcess(options.cwd, options.workerEnv);
  const pending = new Map<number, PendingCall>();
  let id = 0;
  let stopped = false;
  let handshake: { ctx: RunContext<P>; runId: string } | undefined;
  let started = false;
  let terminal: Extract<EngineFrame, { type: "finished" }> | undefined;
  let runFailure: OrnoErrorDetails | undefined;
  let returned: { output: unknown } | undefined;
  let callbackError: unknown;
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
    const error = endedError();
    for (const request of pending.values()) request.reject(error);
    pending.clear();
  };
  // A hung worker never closes stdout, so the line loop must be ended from here.
  const abandon = (cause?: unknown): void => {
    stop(cause);
    engine.lines.close();
  };
  const arm = (ms: number, stage: string): void => {
    clearTimeout(deadline);
    deadline = setTimeout(() => {
      timedOut = workerTimeout(ms, stage);
      abandon(timedOut);
    }, ms);
  };
  const onAbort = (): void => { abandon(); };
  signal?.addEventListener("abort", onAbort, { once: true });
  arm(HANDSHAKE_TIMEOUT_MS, "open the SDK session");

  const dispatch = <Reply>(call: Omit<CallFrame, "type" | "id">): Promise<Reply> => {
    if (stopped) return Promise.reject(endedError());
    const callId = ++id;
    return new Promise((resolve, reject) => {
      // The pinned Rust engine sends the result shape of the matching host operation.
      pending.set(callId, { resolve: (value) => resolve(value as Reply), reject });
      try {
        engine.send({ ...call, type: "call", id: callId });
      } catch (error) {
        pending.delete(callId);
        reject(error);
      }
    });
  };

  const invoke = async (context: RunContext<P>): Promise<void> => {
    try {
      const value = await callback(context);
      if (!stopped) {
        engine.send(value === undefined ? { type: "finish" }
          : { type: "finish", output: jsonOutput(value, new Set()) });
        returned = { output: value };
      }
    } catch (error) {
      if (stopped) return;
      const message = error instanceof Error ? error.message : String(error);
      engine.send({ type: "fail", message });
    }
  };

  try {
    for await (const line of engine.lines) {
      if (signal?.aborted) throw abortError();
      const frame = readFrame(line);
      switch (frame.type) {
        case "ready": {
          if (handshake !== undefined) throw new Error("Orno sent a repeated ready frame");
          const base = Object.freeze({ env, run: Object.freeze({ id: frame.runId }) });
          const value = plan(base);
          if (!isRecord(value) || typeof value.then === "function") {
            const error = new TypeError("plan() must return a plan object synchronously");
            if (isRecord(value)) {
              // The invalid asynchronous plan may still reject after this run stops.
              void Promise.resolve(value).catch((cause: unknown) => { error.cause = cause; });
            }
            throw error;
          }
          handshake = { ctx: createRunContext<P>(base, value, dispatch), runId: frame.runId };
          engine.send({ type: "start", plan: value, env, secrets });
          arm(runTimeoutMs(value, timeoutSecs), "finish the run");
          break;
        }
        case "started":
          if (handshake === undefined || started) throw new Error("Orno started out of sequence");
          started = true;
          void invoke(handshake.ctx).catch((error: unknown) => {
            callbackError = error;
            stop(new Error("Orno could not send the callback result", { cause: error }));
          });
          break;
        case "event": {
          const { event } = frame.event;
          if (event.type === "run_finished" && event.ok === false && isErrorDetails(event.error)) {
            runFailure = { ...event.error };
          }
          options.onEvent?.(frame.event);
          break;
        }
        case "reply": {
          const request = pending.get(frame.id);
          if (request === undefined) throw new Error(`Orno replied to unknown SDK call ${frame.id}`);
          pending.delete(frame.id);
          if (frame.ok) request.resolve(frame.value);
          else request.reject(callError(frame.value));
          break;
        }
        case "finished":
          terminal = frame;
          stop();
          break;
      }
    }

    if (signal?.aborted) throw abortError();
    if (timedOut !== undefined) throw timedOut;
    const exit = await engine.terminate(SHUTDOWN_GRACE_MS);
    if (callbackError !== undefined) throw callbackError;
    if (!terminal || !terminal.ok || exit.code !== 0 || !handshake || !returned) {
      const error = terminal?.ok === false ? new Error(terminal.error) : engine.failure(exit);
      throw runFailure ? new OrnoError(error.message, runFailure, { cause: error.cause }) : error;
    }
    // The callback runs locally. Orno's protected copy is available through onEvent.
    return { runId: handshake.runId, output: returned.output };
  } finally {
    clearTimeout(deadline);
    signal?.removeEventListener("abort", onAbort);
    stop();
    await engine.terminate(SHUTDOWN_GRACE_MS);
  }
}
