import type { ReportedUsage, RunUsage } from "./events.js";
import type { PlanSpec } from "./pipeline-types.js";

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

export type EngineFrame =
  | { type: "ready"; runId: string; version: string; capabilities: readonly string[] }
  | { type: "started" }
  | { type: "event"; event: EventEnvelope }
  | { type: "reply"; id: number; ok: boolean; value: unknown }
  | { type: "finished"; ok: true }
  | { type: "finished"; ok: false; error: string }
  | ToolCallFrame
  | DeltaFrame;

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isEvent(value: unknown): value is EventEnvelope {
  return isRecord(value) && Number.isSafeInteger(value.schema_version)
    && Number.isSafeInteger(value.seq) && typeof value.timestamp === "string"
    && isRecord(value.event) && typeof value.event.type === "string";
}

function isStringArray(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every((item) => typeof item === "string");
}

export function readFrame(line: string): EngineFrame {
  let data: unknown;
  try {
    data = JSON.parse(line);
  } catch (error) {
    throw new Error("Orno emitted invalid SDK JSON", { cause: error });
  }
  if (!isRecord(data)) throw new Error("Orno emitted a malformed SDK frame");
  switch (data.type) {
    case "ready":
      // A worker older than capability negotiation omits the key.
      if (typeof data.run_id === "string" && typeof data.version === "string"
          && (data.capabilities === undefined || isStringArray(data.capabilities))) {
        return { type: "ready", runId: data.run_id, version: data.version, capabilities: data.capabilities ?? [] };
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
    case "finished":
      if (data.ok === true) return { type: "finished", ok: true };
      if (data.ok === false && typeof data.error === "string") {
        return { type: "finished", ok: false, error: data.error };
      }
      break;
  }
  throw new Error("Orno emitted a malformed SDK frame");
}
