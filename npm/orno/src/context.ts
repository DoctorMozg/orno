import type { RunSignal } from "./index.js";
import type {
  AgentCallOptions, AgentResult, CmdCallOptions, GitSpec, MergeOptions, PlanSpec,
  RunContext as PipelineRunContext, Worktree, WorktreeCreateOptions,
} from "./pipeline-types.js";
import type { CallFrame } from "./protocol.js";

type CommandNames<P> = P extends { commands: infer Commands }
  ? Extract<keyof Commands, string> : "commands" extends keyof P ? string : never;
type AgentNames<P> = P extends { agents: infer Agents }
  ? Extract<keyof Agents, string> : "agents" extends keyof P ? string : never;
type GitContext = Pick<PipelineRunContext, "worktree" | "merge">;
type Calls<Names extends string, Call> = Readonly<Record<
  Names, string extends Names ? Call | undefined : Call
>>;

/** Agent call options of the SDK: the pipeline's options plus a per-call abort signal. */
export interface SdkAgentCallOptions extends AgentCallOptions {
  /**
   * Aborting it cancels this call in the worker, and the call rejects with an `OrnoError` of kind `cancelled`.
   * A privacy field rule that blocks `/reason` makes the kind `privacy_blocked`, and a reply already on its way can still settle the call first.
   */
  signal?: RunSignal;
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
  signal?: RunSignal;
}

type Dispatch = <Result>(call: Omit<CallFrame, "type" | "id">, controls?: CallControls) => Promise<Result>;

type ExecutionOptions = { phase?: string; label?: string };

function metadata(options: ExecutionOptions): ExecutionOptions {
  const { phase, label } = options;
  return {
    ...(phase === undefined ? {} : { phase }),
    ...(label === undefined ? {} : { label }),
  };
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
      async (prompt: string, options: SdkAgentCallOptions = {}) => dispatch({
        kind: "agent", name, ...metadata(options),
        payload: {
          prompt, input: options.input, timeout_secs: options.timeout_secs,
          workspace: workspace(options.workspace), history: options.history,
        },
      }, options.signal === undefined ? undefined : { signal: options.signal }),
    ]),
  ));

  const cmd = callTable("command", Object.fromEntries(
    Object.keys(plan.commands ?? {}).map((name) => [
      name,
      async (args: string[] = [], options: CmdCallOptions = {}) => dispatch({
        kind: "cmd", name, ...metadata(options),
        payload: { args, stdin: options.stdin, env: options.env, timeout_secs: options.timeout_secs, workspace: workspace(options.workspace) },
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
