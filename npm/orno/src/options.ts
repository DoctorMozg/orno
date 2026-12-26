import { resolve } from "node:path";
import { compatible, version } from "./binary.js";
import type { PlanContext, RunContext } from "./context.js";
import { MAX_TIMER_MS } from "./deadline.js";
import { OrnoError } from "./errors.js";
import type { RunUsage } from "./events.js";
import { registerHooks, type HookKind, type LoopHooks } from "./hooks.js";
import type { PlanSpec } from "./pipeline-types.js";
import { isRecord, stringMap, type EventEnvelope, type JsonValue } from "./protocol.js";

export type Plan<P extends PlanSpec = PlanSpec> = (ctx: PlanContext) => P;
export type RunCallback<P extends PlanSpec, Result> =
  (ctx: RunContext<P>) => Result | Promise<Result>;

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

export interface ParsedRunOptions {
  readonly options: RunOptions;
  readonly signal: RunSignal | undefined;
  readonly timeoutSecs: number | undefined;
  readonly cwd: string | undefined;
  readonly env: Readonly<Record<string, string>>;
  readonly workerEnv: Readonly<Record<string, string>> | undefined;
  readonly secrets: Readonly<Record<string, string>>;
  readonly hasExplicitTools: boolean;
  readonly tools: Readonly<Record<string, CallbackToolFn>>;
  readonly hooks: { readonly handlers: Readonly<LoopHooks>; readonly kinds: readonly HookKind[] };
  readonly extraArgs: readonly string[];
  readonly isReplay: boolean;
}

export function missingCapability(capability: string, feature: string, workerVersion: string): OrnoError {
  return new OrnoError(
    `Orno worker ${workerVersion} does not support ${feature}; upgrade orno to match the SDK`,
    { kind: "protocol", capability, worker_version: workerVersion },
  );
}

export function abortError(message = "Orno run aborted", cause?: unknown): Error {
  const error = new Error(message, cause === undefined ? undefined : { cause });
  error.name = "AbortError";
  return error;
}

export function secretMap(secrets: unknown): Readonly<Record<string, string>> {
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

export function toolMap(tools: unknown): Readonly<Record<string, CallbackToolFn>> {
  if (tools === undefined) return Object.freeze({});
  if (!isRecord(tools) || ![Object.prototype, null].includes(Object.getPrototypeOf(tools))) {
    throw new TypeError("tools must be a plain object mapping callback tool names to functions");
  }
  for (const [name, handler] of Object.entries(tools)) {
    if (typeof handler !== "function") throw new TypeError(`tool ${JSON.stringify(name)} must be a function`);
  }
  return Object.freeze({ ...tools } as Record<string, CallbackToolFn>);
}

export function tapePath(name: "record" | "replay" | "resume", value: unknown): string | undefined {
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

export function tapeArgs(options: RunOptions, cwd: string | undefined): { args: readonly string[]; isReplay: boolean } {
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
export function checkTools(plan: Record<string, unknown>, tools: Readonly<Record<string, CallbackToolFn>>): void {
  const declared = isRecord(plan.callback_tools) ? Object.keys(plan.callback_tools) : [];
  const given = Object.keys(tools);
  const missing = declared.filter((name) => !Object.hasOwn(tools, name)).sort();
  const extra = given.filter((name) => !declared.includes(name)).sort();
  const problems: string[] = [];
  if (missing.length > 0) problems.push(`no handler in tools for callback_tools ${missing.join(", ")}`);
  if (extra.length > 0) problems.push(`tools handlers ${extra.join(", ")} have no callback_tools declaration`);
  if (problems.length > 0) throw new Error(`The tools do not match the plan: ${problems.join("; ")}`);
}

export function checkOnEvent(onEvent: unknown, policy: unknown): void {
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

export function parseRunOptions(
  options: RunOptions,
  signal: RunSignal | undefined,
  timeoutSecs: number | undefined,
): ParsedRunOptions {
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
  return {
    options, signal, timeoutSecs, cwd, env, workerEnv, secrets,
    hasExplicitTools, tools, hooks, extraArgs, isReplay,
  };
}

export function deliverEvent(options: RunOptions, envelope: EventEnvelope): void {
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

export function warnOnVersionMismatch(workerVersion: string): void {
  if (!compatible(workerVersion)) {
    process.emitWarning(
      `Orno worker version ${workerVersion} does not match the SDK version ${version}; `
        + "their major.minor should be equal",
      { type: "OrnoWarning", code: "ORNO_VERSION_MISMATCH" },
    );
  }
}
