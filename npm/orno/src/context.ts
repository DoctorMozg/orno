import { isAsyncFunction, isGeneratorFunction } from "node:util/types";
import type { RunSignal } from "./options.js";
import type {
  AgentCallOptions, AgentResult, CallMetadata, CmdCallOptions, GitSpec, MergeOptions, PlanSpec,
  RunContext as PipelineRunContext, Worktree, WorktreeCreateOptions,
} from "./pipeline-types.js";
import { stringMap, type CallFrame } from "./protocol.js";

type CommandNames<P> = P extends { commands: infer Commands }
  ? Extract<keyof Commands, string> : "commands" extends keyof P ? string : never;
type AgentNames<P> = P extends { agents: infer Agents }
  ? Extract<keyof Agents, string> : "agents" extends keyof P ? string : never;
type GitContext = Pick<PipelineRunContext, "worktree" | "merge">;
type Calls<Names extends string, Call> = Readonly<Record<
  Names, string extends Names ? Call | undefined : Call
>>;

/** A piece of an agent call's redacted model text, delivered while the model is still answering. */
export interface StreamDelta {
  readonly kind: "text";
  readonly text: string;
  /** The call's node id, `<agent>#<n>`. */
  readonly nodeId: string;
}

/** Agent call options of the SDK: the pipeline's options plus a per-call abort signal and delta handler. */
export interface SdkAgentCallOptions extends AgentCallOptions {
  /**
   * Aborting it cancels this call in the worker, and the call rejects with an `OrnoError` of kind `cancelled`.
   * A privacy field rule that blocks `/reason` makes the kind `privacy_blocked`, and a reply already on its way can still settle the call first.
   */
  signal?: RunSignal | undefined;
  /** Receives the call's text deltas synchronously. Async and generator callbacks are rejected. */
  onDelta?: ((delta: StreamDelta) => void) | undefined;
}

export interface PlanContext {
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly run: PipelineRunContext["run"];
}

export type RunContext<P extends PlanSpec = PlanSpec> = PlanContext & {
  readonly agent: Calls<AgentNames<P>, (prompt: string, options?: SdkAgentCallOptions) => Promise<AgentResult>>;
  readonly cmd: Calls<CommandNames<P>, PipelineRunContext["cmd"][string]>;
} & (P extends { git: GitSpec } ? Required<GitContext>
  : "git" extends keyof P ? GitContext
    : { readonly worktree?: never; readonly merge?: never });

/** Per-call controls that stay on the host and never enter the call frame. */
export interface CallControls {
  signal?: RunSignal | undefined;
  onDelta?: ((delta: StreamDelta) => void) | undefined;
}

const UNSUPPORTED_DELTA_HANDLERS: ReadonlyMap<string, string> = new Map([
  ["AsyncFunction", "an async function"],
  ["GeneratorFunction", "a generator function"],
  ["AsyncGeneratorFunction", "an async generator function"],
]);

function deltaHandlerKind(handler: object): string | undefined {
  const isAsync = isAsyncFunction(handler);
  if (isGeneratorFunction(handler)) return isAsync ? "AsyncGeneratorFunction" : "GeneratorFunction";
  if (isAsync) return "AsyncFunction";

  // Bound functions keep their target's prototype, including across realms.
  const prototype = Reflect.getPrototypeOf(handler);
  if (prototype === null) return undefined;
  const tag: unknown = Object.getOwnPropertyDescriptor(prototype, Symbol.toStringTag)?.value;
  return typeof tag === "string" ? tag : undefined;
}

function checkDeltaHandler(onDelta: unknown): asserts onDelta is (delta: StreamDelta) => void {
  if (typeof onDelta !== "function") throw new TypeError(`onDelta must be a function, got ${typeof onDelta}`);
  // Deltas are delivered inline from the read loop, which cannot await them or drive a generator.
  const kind = deltaHandlerKind(onDelta);
  const refused = kind === undefined ? undefined : UNSUPPORTED_DELTA_HANDLERS.get(kind);
  if (refused !== undefined) throw new TypeError(`onDelta must be a synchronous function, not ${refused}`);
}

function agentControls(options: SdkAgentCallOptions): CallControls | undefined {
  const { signal, onDelta } = options;
  if (onDelta !== undefined) checkDeltaHandler(onDelta);
  if (signal === undefined && onDelta === undefined) return undefined;
  return {
    ...(signal === undefined ? {} : { signal }),
    ...(onDelta === undefined ? {} : { onDelta }),
  };
}

type Dispatch = <Result>(call: Omit<CallFrame, "type" | "id">, controls?: CallControls) => Promise<Result>;

type ExecutionOptions = Pick<CallFrame, "phase" | "label">;

function metadata(options: CallMetadata): ExecutionOptions {
  const { phase, label } = options;
  return {
    ...(phase === undefined ? {} : { phase }),
    ...(label === undefined ? {} : { label }),
  };
}

function callTimeout(value: number | undefined): number | undefined {
  if (value !== undefined && (!Number.isSafeInteger(value) || value <= 0)) {
    throw new RangeError("timeout_secs must be a positive safe integer");
  }
  return value;
}

function workspace(tree: Worktree | undefined): Pick<Worktree, "name" | "path"> | undefined {
  if (tree === undefined) return undefined;
  return { name: tree.name, path: tree.path };
}

// Promise resolution and JSON.stringify probe these on any object they meet.
const PROTOCOL_PROBES: ReadonlySet<string> = new Set(["then", "toJSON"]);

/** A frozen call table whose unknown names fail with the declared ones, in plan order. */
function callTable<Call>(kind: string, calls: Record<string, Call>): Readonly<Record<string, Call>> {
  const table = Object.freeze(calls);
  const declared = Object.keys(table).join(", ") || "none";
  return new Proxy(table, {
    get(target, name, receiver): unknown {
      if (typeof name === "string" && !(name in target) && !PROTOCOL_PROBES.has(name)) {
        throw new TypeError(`unknown ${kind} '${name}'; declared: ${declared}`);
      }
      return Reflect.get(target, name, receiver);
    },
  });
}

export function createRunContext<P extends PlanSpec>(
  base: PlanContext, plan: P, dispatch: Dispatch,
): RunContext<P> {
  const agent = callTable("agent", Object.fromEntries(
    Object.keys(plan.agents ?? {}).map((name) => [
      name,
      async (prompt: string, options: SdkAgentCallOptions = {}) => {
        const controls = agentControls(options);
        return dispatch({
          kind: "agent", name, ...metadata(options),
          payload: {
            prompt, input: options.input, timeout_secs: callTimeout(options.timeout_secs),
            workspace: workspace(options.workspace), history: options.history,
          },
        }, controls);
      },
    ]),
  ));

  const cmd = callTable("command", Object.fromEntries(
    Object.keys(plan.commands ?? {}).map((name) => [
      name,
      async (args: string[] = [], options: CmdCallOptions = {}) => dispatch({
        kind: "cmd", name, ...metadata(options),
        payload: { args, stdin: options.stdin, env: stringMap(options.env, "env"), timeout_secs: callTimeout(options.timeout_secs), workspace: workspace(options.workspace) },
      }),
    ]),
  ));

  const git = plan.git ? {
    worktree: Object.freeze({
      create: async (options: WorktreeCreateOptions) => dispatch({
        kind: "worktree", name: "worktree", ...metadata(options),
        payload: { name: options.name, base: options.base ?? "HEAD" },
      }),
    }),
    merge: async (options: MergeOptions) => dispatch({
      kind: "merge", name: "merge", ...metadata(options),
      payload: {
        into: options.into,
        branches: options.branches.map(({ name, path, base_sha }) => ({ name, path, base_sha })),
        verify: options.verify,
        message: options.message,
      },
    }),
  } : {};

  // The tables are built from this plan's own keys. TypeScript only sees the
  // broad record that Object.fromEntries returns.
  return Object.freeze({ ...base, agent, cmd, ...git }) as RunContext<P>;
}
