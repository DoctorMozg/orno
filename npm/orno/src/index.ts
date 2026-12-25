import type { RunContext } from "./context.js";
import {
  abortError, parseRunOptions,
  type Plan, type RunCallback, type RunOptions, type RunResult,
} from "./options.js";
import type { PlanSpec, SecretRef } from "./pipeline-types.js";
import { RunSession } from "./session.js";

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
export type {
  CallbackToolContext, CallbackToolFn, Plan, RunCallback, RunOptions, RunResult, RunSignal,
} from "./options.js";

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
  const parsed = parseRunOptions(options, signal, timeoutSecs);
  return new RunSession<P>(parsed).run(plan, callback);
}
