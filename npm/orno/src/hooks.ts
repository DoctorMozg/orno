import { isNativeError } from "node:util/types";
import type { ChatMessage, ChatToolCall, RawBlock } from "./pipeline-types.js";
import { isRecord, type HookFrame } from "./protocol.js";

export class HookAbort extends Error {
  override readonly name = "HookAbort";

  constructor(readonly reason: string) {
    super(reason);
  }
}

export interface HookContext {
  readonly nodeId: string;
  readonly agentName: string;
  readonly depth: number;
  readonly iteration: number;
}

export type LlmCallKind = "turn" | "summary" | "other";

export interface AssistantTurn {
  readonly content: string;
  readonly calls: readonly ChatToolCall[];
  readonly reasoning: readonly unknown[];
  readonly raw: readonly RawBlock[];
}

export type ToolResultMessage = Extract<ChatMessage, { role: "tool_result" }>;

export interface LoopHooks {
  beforeLlmCall?: ((ctx: HookContext, kind: LlmCallKind) => void | Promise<void>) | undefined;
  beforeDispatch?: ((ctx: HookContext, turn: AssistantTurn) => void | Promise<void>) | undefined;
  afterResult?: ((ctx: HookContext, call: ChatToolCall, result: ToolResultMessage) => void | Promise<void>) | undefined;
}

const hookKinds = {
  beforeLlmCall: "before_llm_call",
  beforeDispatch: "before_dispatch",
  afterResult: "after_result",
} as const satisfies Record<keyof LoopHooks, string>;

export type HookKind = typeof hookKinds[keyof LoopHooks];

interface HookRegistry {
  readonly handlers: Readonly<LoopHooks>;
  readonly kinds: readonly HookKind[];
}

function isHookName(key: string | symbol): key is keyof LoopHooks {
  return Object.hasOwn(hookKinds, key);
}

export function registerHooks(hooks: unknown): HookRegistry {
  if (hooks === undefined) hooks = {};
  if (!isRecord(hooks)) {
    throw new TypeError("hooks must be an object with hook methods");
  }
  const prototype: unknown = Object.getPrototypeOf(hooks);
  const keys = prototype === Object.prototype || prototype === null
    ? Reflect.ownKeys(hooks)
    : Object.keys(hookKinds).filter((key) => key in hooks);
  const handlers: Record<string, unknown> = Object.create(null);
  const kinds: HookKind[] = [];
  for (const key of keys) {
    if (!isHookName(key)) throw new TypeError(`unknown hooks key ${String(key)}`);
    const handler = hooks[key];
    if (handler === undefined) continue;
    if (typeof handler !== "function") throw new TypeError(`hooks.${key} must be a function`);
    handlers[key] = Function.prototype.bind.call(handler, hooks);
    kinds.push(hookKinds[key]);
  }
  return { handlers: handlers as LoopHooks, kinds };
}

export type HookInvocation = () => void | Promise<void>;

export function hookInvocation(hooks: Readonly<LoopHooks>, frame: HookFrame): HookInvocation | undefined {
  const { nodeId, agentName, depth, iteration } = frame;
  const context: HookContext = { nodeId, agentName, depth, iteration };
  switch (frame.hook) {
    case "before_llm_call": {
      const handler = hooks.beforeLlmCall;
      return handler === undefined ? undefined : () => handler(context, frame.llmCall);
    }
    case "before_dispatch": {
      const handler = hooks.beforeDispatch;
      return handler === undefined ? undefined : () => handler(context, frame.turn);
    }
    case "after_result": {
      const handler = hooks.afterResult;
      return handler === undefined ? undefined : () => handler(context, frame.call, frame.result);
    }
  }
}

function escapeUnpairedSurrogates(reason: string): string {
  // Unicode matching treats pairs as single code points; the worker requires valid UTF-8.
  return reason.replace(/[\ud800-\udfff]/gu, (unit) => `\\u${unit.charCodeAt(0).toString(16).padStart(4, "0")}`);
}

export async function hookAbortReason(invoke: HookInvocation, kind: HookKind): Promise<string | undefined> {
  try {
    await invoke();
    return undefined;
  } catch (error) {
    let reason: string;
    try {
      if (error instanceof HookAbort) {
        const message = error.reason;
        if (typeof message === "string") return escapeUnpairedSurrogates(message);
      }
      reason = isNativeError(error) || error instanceof Error
        ? `${error.name}: ${error.message}` : `${typeof error}: ${String(error)}`;
    } catch {
      // Reading an error property or coercing a thrown value can itself throw.
      reason = "Error: hook threw a value that could not be described";
    }
    try {
      console.error(`Orno hook ${kind} threw. The agent call is aborted.`);
    } catch {
      // Logging must not prevent the abort reply.
    }
    return escapeUnpairedSurrogates(reason);
  }
}
