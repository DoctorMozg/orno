import { OrnoError, protocolError } from "./errors.js";
import type { HookKind } from "./hooks.js";
import type { RunOptions } from "./options.js";
import type { PlanSpec } from "./pipeline-types.js";
import { errorDetails, isRecord, type FailFrame, type JsonValue, type StartFrame } from "./protocol.js";

// The worker keeps a stack's last eight lines; Node lists the innermost frames first.
const STACK_LINES = 8;

export function failFrame(error: unknown): FailFrame {
  if (!(error instanceof Error)) return { type: "fail", message: String(error), error_type: typeof error, stack: "" };
  const header = Error.prototype.toString.call(error);
  const stack = typeof error.stack === "string" && error.stack.startsWith(header + "\n")
    ? error.stack.slice(header.length + 1).split("\n").slice(0, STACK_LINES).join("\n") : "";
  return { type: "fail", message: error.message, error_type: error.name, stack };
}

export function startFrame(
  plan: PlanSpec,
  env: Readonly<Record<string, string>>,
  secrets: Readonly<Record<string, string>>,
  options: RunOptions,
  hooks: readonly HookKind[],
): StartFrame {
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

export function callError(detail: unknown): OrnoError {
  const details = errorDetails(detail, "node");
  if (details === undefined || !isRecord(detail) || typeof detail.message !== "string") {
    throw protocolError("Orno emitted a malformed call error");
  }
  return new OrnoError(detail.message, details);
}

// `source` names what produced the value, `run()` or a callback tool, in the error messages.
export function jsonOutput(value: unknown, source: string, seen: Set<object>): JsonValue {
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
