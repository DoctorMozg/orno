import {
  protocolError, type OrnoErrorDetails, type RefusalErrorDetails, type RefusalKind, type UnknownErrorDetails,
} from "./errors.js";
import type { ReportedUsage, RunUsage } from "./events.js";
import type { AssistantTurn, HookContext, HookKind, LlmCallKind, ToolResultMessage } from "./hooks.js";
import type { BudgetKind, ToolDenialCode, ChatToolCall, ImagePart, PlanSpec, RawBlock } from "./pipeline-types.js";

const SDK_PROTOCOL = 1;

export type JsonValue =
  | null | boolean | number | string
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue | undefined };

export interface EventEnvelope {
  readonly schema_version: number;
  readonly seq: number;
  readonly timestamp: string;
  readonly event: { readonly type: string; readonly [key: string]: unknown };
}

/** Narrow `llm_response_received.reported_usage` without changing the event. */
export function isReportedUsage(value: unknown): value is ReportedUsage {
  return isRecord(value) && [
    value.input_tokens, value.output_tokens, value.cache_read_tokens, value.cache_write_tokens,
  ].every((count) => count === null
    || (typeof count === "number" && Number.isSafeInteger(count) && count >= 0));
}

const isCount = (value: unknown): boolean =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0;

/** Check `run_finished.usage`: counts are non-negative integers and the cost a non-negative number. */
export function isRunUsage(value: unknown): value is RunUsage {
  if (!isRecord(value)) return false;
  const { cost_usd: cost } = value;
  return [value.input_tokens, value.output_tokens, value.total_tokens].every(isCount)
    && [value.cache_read_tokens, value.cache_write_tokens].every((count) => count == null || isCount(count))
    && (cost == null || (typeof cost === "number" && Number.isFinite(cost) && cost >= 0));
}

type HostKind = "agent" | "cmd" | "worktree" | "merge";

export interface CallFrame {
  type: "call";
  id: number;
  kind: HostKind;
  name: string;
  payload: unknown;
  phase?: string;
  label?: string;
  /** Asks the worker for this agent call's text deltas; omitted otherwise. */
  stream?: true;
}

export interface StartFrame {
  type: "start";
  plan: PlanSpec;
  env: Readonly<Record<string, string>>;
  secrets: Readonly<Record<string, string>>;
  max_parallel?: number;
  excerpt_bytes?: number;
  max_node_output_bytes?: number;
  hooks?: readonly HookKind[];
}

export interface FailFrame {
  type: "fail";
  message: string;
  error_type: string;
  stack: string;
}

export interface ToolResultFrame {
  type: "tool_result";
  id: number;
  ok: boolean;
  content: JsonValue;
}

export type ClientFrame =
  | StartFrame
  | CallFrame
  | { type: "finish"; output?: JsonValue }
  | FailFrame
  | ToolResultFrame
  | { type: "hook_result"; id: number; abort?: string }
  | { type: "cancel"; id: number };

export interface ToolCallFrame {
  type: "tool_call";
  id: number;
  tool: string;
  args: Record<string, JsonValue>;
  agentNodeId: string;
}

export interface DeltaFrame {
  type: "delta";
  id: number;
  nodeId: string;
  kind: "text";
  text: string;
}

interface HookFrameBase extends HookContext {
  type: "hook";
  id: number;
}

export type HookFrame = HookFrameBase & (
  | { hook: "before_llm_call"; llmCall: LlmCallKind }
  | { hook: "before_dispatch"; turn: AssistantTurn }
  | { hook: "after_result"; call: ChatToolCall; result: ToolResultMessage }
);

export type EngineFrame =
  | {
    type: "ready";
    runId: string;
    version: string;
    capabilities: readonly string[];
    env?: Readonly<Record<string, string>>;
  }
  | { type: "refused"; details: RefusalErrorDetails | UnknownErrorDetails; message: string }
  | { type: "started" }
  | { type: "event"; event: EventEnvelope }
  | { type: "reply"; id: number; ok: boolean; value: unknown }
  | { type: "finished"; ok: true }
  | { type: "finished"; ok: false; error: string }
  | ToolCallFrame
  | DeltaFrame
  | HookFrame;

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function stringMap(value: unknown, option: string): Readonly<Record<string, string>> | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw new TypeError(`${option} must be a plain object mapping environment names to strings`);
  }
  if (Object.getOwnPropertySymbols(value).some((key) => Object.prototype.propertyIsEnumerable.call(value, key))) {
    throw new TypeError(`${option} contains an invalid environment name`);
  }
  const entries = Object.entries(value);
  for (const [name, item] of entries) {
    if (name === "" || /[=\0]/.test(name)) {
      throw new TypeError(`${option} contains an invalid environment name`);
    }
    if (typeof item !== "string") throw new TypeError(`${option} entry ${JSON.stringify(name)} must be a string`);
  }
  return Object.freeze(Object.fromEntries(entries) as Record<string, string>);
}

function isEvent(value: unknown): value is EventEnvelope {
  return isRecord(value) && Number.isSafeInteger(value.schema_version)
    && Number.isSafeInteger(value.seq) && typeof value.timestamp === "string"
    && isRecord(value.event) && typeof value.event.type === "string";
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every((item) => typeof item === "string");
}

function isU32(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 0xffff_ffff;
}

function isChatToolCall(value: unknown): value is ChatToolCall {
  return isRecord(value) && typeof value.call_id === "string" && typeof value.fn_name === "string"
    && Object.hasOwn(value, "fn_arguments");
}

function isRawBlock(value: unknown): value is RawBlock {
  return isRecord(value) && typeof value.provider === "string" && typeof value.model === "string"
    && Object.hasOwn(value, "data");
}

function isAssistantTurn(value: unknown): value is AssistantTurn {
  return isRecord(value) && typeof value.content === "string"
    && Array.isArray(value.calls) && value.calls.every(isChatToolCall)
    && Array.isArray(value.reasoning) && Array.isArray(value.raw) && value.raw.every(isRawBlock);
}

function isImagePart(value: unknown): value is ImagePart {
  return isRecord(value) && typeof value.media_type === "string" && typeof value.data === "string";
}

function isToolResultMessage(value: unknown): value is ToolResultMessage {
  return isRecord(value) && value.role === "tool_result"
    && typeof value.call_id === "string" && typeof value.content === "string"
    && (value.images === undefined || (Array.isArray(value.images) && value.images.every(isImagePart)));
}

function readHookFrame(data: Record<string, unknown>): HookFrame | undefined {
  const { id, hook, node_id: nodeId, agent_name: agentName, depth, iteration } = data;
  if (typeof id !== "number" || !Number.isSafeInteger(id) || id <= 0
      || typeof nodeId !== "string" || typeof agentName !== "string" || !isU32(depth) || !isU32(iteration)) {
    return undefined;
  }
  const base: HookFrameBase = { type: "hook", id, nodeId, agentName, depth, iteration };
  switch (hook) {
    case "before_llm_call": {
      const llmCall = data.llm_call;
      if (llmCall === "turn" || llmCall === "summary" || llmCall === "other") return { ...base, hook, llmCall };
      break;
    }
    case "before_dispatch":
      if (isAssistantTurn(data.turn)) return { ...base, hook, turn: data.turn };
      break;
    case "after_result":
      if (isChatToolCall(data.call) && isToolResultMessage(data.result)) {
        return { ...base, hook, call: data.call, result: data.result };
      }
      break;
  }
  return undefined;
}

const refusalKinds = new Set<string>([
  "invalid_options", "tape_io", "tape_format", "tape_identity",
  "tape_privacy", "plan_invalid", "preflight_failed",
] satisfies readonly RefusalKind[]);

function isRefusalKind(value: string): value is RefusalKind {
  return refusalKinds.has(value);
}

function readReadyEnv(value: unknown): Readonly<Record<string, string>> | undefined {
  if (value === undefined) return undefined;
  if (!isRecord(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    throw protocolError("Orno emitted a ready frame with an invalid env");
  }
  const entries = Object.entries(value);
  for (const [, item] of entries) {
    if (typeof item !== "string") {
      throw protocolError("Orno emitted a ready frame with an invalid env");
    }
  }
  return Object.freeze(Object.fromEntries(entries) as Record<string, string>);
}

export function readFrame(line: string): EngineFrame {
  let data: unknown;
  try {
    data = JSON.parse(line);
  } catch {
    throw protocolError("Orno emitted invalid SDK JSON");
  }
  if (!isRecord(data)) throw protocolError("Orno emitted a malformed SDK frame");
  switch (data.type) {
    case "ready":
      if (typeof data.protocol !== "number" || !Number.isSafeInteger(data.protocol)) {
        throw protocolError("Orno emitted a ready frame without a valid SDK protocol");
      }
      if (data.protocol !== SDK_PROTOCOL) {
        throw protocolError(`Orno SDK protocol ${data.protocol} is unsupported (expected ${SDK_PROTOCOL})`);
      }
      if (typeof data.run_id === "string" && data.run_id.length > 0
          && typeof data.version === "string" && data.version.length > 0
          && (data.capabilities === undefined || isStringArray(data.capabilities))) {
        const env = readReadyEnv(data.env);
        return {
          type: "ready", runId: data.run_id, version: data.version, capabilities: data.capabilities ?? [],
          ...(env === undefined ? {} : { env }),
        };
      }
      break;
    case "refused":
      if (typeof data.kind === "string" && data.kind.length > 0
          && typeof data.message === "string" && data.message.length > 0) {
        const details: RefusalErrorDetails | UnknownErrorDetails = isRefusalKind(data.kind)
          ? { kind: data.kind }
          : { kind: "unknown", worker_kind: data.kind };
        return { type: "refused", details, message: data.message };
      }
      break;
    case "started":
      return { type: "started" };
    case "event":
      if (isEvent(data.event)) return { type: "event", event: data.event };
      break;
    case "reply":
      if (typeof data.id === "number" && Number.isSafeInteger(data.id) && data.id > 0
          && typeof data.ok === "boolean" && Object.hasOwn(data, "value")) {
        return { type: "reply", id: data.id, ok: data.ok, value: data.value };
      }
      break;
    case "tool_call":
      if (typeof data.id === "number" && Number.isSafeInteger(data.id) && data.id > 0
          && typeof data.tool === "string" && isRecord(data.args) && typeof data.agent_node_id === "string") {
        return {
          type: "tool_call", id: data.id, tool: data.tool,
          args: data.args as Record<string, JsonValue>, agentNodeId: data.agent_node_id,
        };
      }
      break;
    case "delta":
      if (typeof data.id === "number" && Number.isSafeInteger(data.id) && data.id > 0
          && typeof data.node_id === "string" && data.kind === "text" && typeof data.text === "string") {
        return { type: "delta", id: data.id, nodeId: data.node_id, kind: "text", text: data.text };
      }
      break;
    case "hook": {
      const frame = readHookFrame(data);
      if (frame !== undefined) return frame;
      break;
    }
    case "finished":
      if (data.ok === true) return { type: "finished", ok: true };
      if (data.ok === false && typeof data.error === "string") {
        return { type: "finished", ok: false, error: data.error };
      }
      break;
  }
  throw protocolError("Orno emitted a malformed SDK frame");
}

type FieldCheck = (value: unknown) => boolean;

const string: FieldCheck = (value) => typeof value === "string";
const nullableNumber: FieldCheck = (value) => value === null || Number.isSafeInteger(value);
const nullableString: FieldCheck = (value) => value === null || string(value);
const budgetKinds = new Set<unknown>([
  "agent_calls", "cmd_calls", "tokens", "tool_calls", "wall_clock", "cost", "worktrees",
] satisfies readonly BudgetKind[]);
const denialCodes = new Set<unknown>([
  "not_listed", "effect_disallowed", "domain_blocked", "domain_not_allowed", "scheme_not_permitted",
  "blocked_address", "dns_failed", "outside_roots", "read_only_root", "invalid_path", "symlink",
  "no_roots", "sandbox_unavailable", "subagent_root_escape",
] satisfies readonly ToolDenialCode[]);
const budgetKind: FieldCheck = (value) => budgetKinds.has(value);

const nodeFields: Readonly<Record<string, Readonly<Record<string, FieldCheck>>>> = {
  no_executor_registered: { node_kind: string },
  executor_error: { error: string },
  node_payload_failure: { exit_code: nullableNumber, signal: nullableNumber, stderr_tail: nullableString },
  iteration_limit_exceeded: { max_iterations: isCount },
  budget_exceeded: { budget_kind: budgetKind },
  tool_denied: { tool_name: string, reason: string, reason_code: (value) => denialCodes.has(value) },
  output_schema_violation: { errors: isStringArray },
  privacy_blocked: {},
  context_overflow: { reason: string },
  timed_out: { limit_secs: isCount, stderr_tail: (value) => value === undefined || nullableString(value) },
  cancelled: { reason: string },
};

const runFields: Readonly<Record<string, Readonly<Record<string, FieldCheck>>>> = {
  exception: { message: string, stack_tail: string },
  budget_exceeded: { budget_kind: budgetKind },
  invalid_output: { reason: string },
  memory_limit: { limit_bytes: isCount },
  internal: { message: string },
  replay_miss: { node_id: string, reason: string },
  mcp_server_failed: { server: string, reason: string },
};

export function errorDetails(value: unknown, source: "node" | "run"): OrnoErrorDetails | undefined {
  if (!isRecord(value) || typeof value.kind !== "string") return undefined;
  if (value.node_id !== undefined && typeof value.node_id !== "string") return undefined;
  const fields = source === "node" ? nodeFields : runFields;
  const schema = Object.hasOwn(fields, value.kind) ? fields[value.kind] : undefined;
  if (schema === undefined || !Object.entries(schema).every(([key, check]) => check(value[key]))) {
    return { ...value, kind: "unknown", worker_kind: value.kind };
  }
  // The selected protocol variant's fields passed their wire checks.
  return { ...value } as OrnoErrorDetails;
}
