// TypeScript declarations for orno pipeline scripts. Print them with
// `orno types > orno.d.ts` and reference the file from your editor or tsconfig.
//
// A pipeline is one `.js` / `.mjs` file that exports `plan()` and `run()`, and
// optionally `env` and `secrets`:
//
//   import { file, secret } from "orno";
//   export const env = ["TICKET"];
//   export const secrets = ["API_TOKEN"];
//   /** @param {PlanContext} ctx @returns {PlanSpec} */
//   export function plan(ctx) { ... }
//   /** @param {RunContext} ctx */
//   export async function run(ctx) { ... }

declare module "orno" {
  export {};

  /** A reference to a secret declared in `export const secrets`. */
  export interface SecretRef {
    readonly $secret: string;
    readonly prefix?: string;
  }

  /**
   * Reads up to 4 MiB of UTF-8 text. The path resolves inside the entry
   * script's directory. Available at module load, in `plan()`, and in `run()`.
   */
  export const file: {
    (path: string): string;
    /** Reads and parses a JSON file under the same rules as `file()`. */
    json<T = unknown>(path: string): T;
  };

  /**
   * A handle to the secret `name`, which must be listed in
   * `export const secrets`. Only credential fields accept a handle: agent
   * `headers`, MCP server `env`, `headers` and `auth`, and command `env`. Call
   * it inside `plan()`. `prefix` is literal text put before the value, as in
   * `secret("TOKEN", { prefix: "Bearer " })`.
   */
  export function secret(name: string, options?: { prefix?: string }): SecretRef;

  /**
   * Marks untrusted text with a delimiter from the seeded random sequence.
   * `ctx.agent.<name>(prompt, { input })` serializes and fences `input`.
   */
  export function fence(text: string): string;

  type SchemaObject = Record<string, unknown>;
  type SchemaFragment = SchemaObject | boolean;
  const optionalSchemaField: unique symbol;
  interface OptionalSchemaField {
    readonly [optionalSchemaField]: SchemaFragment;
  }

  /** Builds ordinary JSON Schema for fields such as `output_schema`. */
  export const schema: {
    string(): SchemaObject;
    number(): SchemaObject;
    integer(): SchemaObject;
    boolean(): SchemaObject;
    null(): SchemaObject;
    enum(values: readonly string[]): SchemaObject;
    array(items: SchemaFragment): SchemaObject;
    /** Allows an object field to be omitted. */
    optional(field: SchemaFragment): OptionalSchemaField;
    /** Fields are required by default. Extra properties are rejected. */
    object(fields: Readonly<Record<string, SchemaFragment | OptionalSchemaField>>): SchemaObject;
  };
}

/** Literal text, or a secret handle from `secret()`. */
type SecretString = string | import("orno").SecretRef;

/** What `plan()` receives: the values of the names in `export const env`. */
interface PlanContext {
  readonly env: Readonly<Record<string, string>>;
  readonly run: { readonly id: string };
}

interface CallMetadata {
  /** Groups this call with other calls in the progress summary. */
  phase?: string;
  /** Display name for this call in progress, events, and recordings. */
  label?: string;
}

interface AgentCallOptions extends CallMetadata {
  /** JSON-serializable data, appended to the prompt inside a fence. */
  input?: unknown;
  /** Wall-clock limit for this call, in seconds. */
  timeout_secs?: number;
  /** Run in this worktree: its path becomes the agent's working root (and `Bash` directory). Needs a `git` block. */
  workspace?: Worktree;
  /** Earlier conversation this call continues, such as a previous result's `transcript`. With history, `prompt` may be `""`. */
  history?: ChatMessage[];
}

interface ChatToolCall {
  /** Pairs the call with its `tool_result`. */
  call_id: string;
  fn_name: string;
  fn_arguments: unknown;
}

/** An inline image: `image/png`, `image/jpeg`, `image/gif` or `image/webp`, as base64 `data`. */
interface ImagePart {
  media_type: string;
  data: string;
}

/** A provider block orno does not model, sent back only to the same provider. */
interface RawBlock {
  provider: string;
  model: string;
  data: unknown;
}

/** One message of an agent conversation. */
type ChatMessage =
  /** `images` are sent after the text. */
  | { role: "user"; content: string; images?: ImagePart[] }
  /** `reasoning` is the provider's, kept as for `tool_calls`. */
  | { role: "assistant"; content: string; reasoning?: unknown[]; raw?: RawBlock[] }
  /** Each call needs its `tool_result` right after; `content` is prose sent with the calls; `reasoning` is the provider's, and the parts privacy rules and secret redaction keep go back as is. */
  | { role: "tool_calls"; calls: ChatToolCall[]; content?: string; reasoning?: unknown[]; raw?: RawBlock[] }
  /** `images` are what the tool returned, sent after the text. */
  | { role: "tool_result"; call_id: string; content: string; images?: ImagePart[] };

interface CmdCallOptions extends CallMetadata {
  stdin?: string;
  /** Extra environment for the child, on top of the command's own `env`. */
  env?: Record<string, string>;
  timeout_secs?: number;
  /** Run with this worktree as the working directory. Needs a `git` block. */
  workspace?: Worktree;
}

interface WorktreeCreateOptions extends CallMetadata {
  /** One plain path component: letters, digits, `.`, `_`, `-`; no leading `-` or `.`. Unique within the run. */
  name: string;
  /** Any revision git resolves to a commit. Defaults to `"HEAD"`. */
  base?: string;
}

interface MergeOptions extends CallMetadata {
  /**
   * Branch to advance, without `refs/heads/`. Must match a `git.merge_into`
   * glob, where `*` does not cross `/`: `orno/*` covers `orno/integrate`, not
   * `orno/<run id>/<name>`. An absent target starts staging at the first
   * worktree's base and is created only after a merge and its optional
   * verification succeed. The target must stay at the expected tip or
   * remain absent until publication. A checked-out target is refused.
   */
  into: string;
  /**
   * Worktrees from `ctx.worktree.create`, merged one at a time in this order.
   * At least one. Pending changes are committed before merging if Git supports
   * the prepared reference-transaction hook. Otherwise commit them manually.
   */
  branches: Worktree[];
  /** A command declared in `plan()`, run in the merged tree after each merge. A failure undoes that merge. */
  verify?: string;
  /** Message of every merge commit. Defaults to `orno: merge <name>`. */
  message?: string;
}

type MergeStatus = "merged" | "conflict" | "verify_failed";

interface MergeBranchResult {
  /** The worktree's name. */
  name: string;
  status: MergeStatus;
  /** Head of `into` after the merge; present when `merged`. */
  sha?: string;
  /** Git's or the verify command's output; present when not `merged`. */
  stderr_tail?: string;
}

interface MergeResult {
  into: string;
  /** Head of `into` once the queue is done. */
  head_sha: string;
  /** One entry per branch, in queue order. A conflict or failed verify does not stop the queue. */
  results: MergeBranchResult[];
}

/** A checkout of the `git.repo` on its own branch, made by `ctx.worktree.create`. */
interface Worktree {
  name: string;
  /** Absolute path, inside the repository's git directory. */
  path: string;
  /** `orno/<run id>/<name>`. */
  branch: string;
  base: string;
  /** The commit `base` resolved to when the worktree was made. */
  base_sha: string;
}

interface TokenUsage {
  /** Input tokens across the call and its subagents. */
  input_tokens: number;
  /** Output tokens across the call and its subagents. */
  output_tokens: number;
  /** Tokens charged to the budgets, after the cache-read discount; absent when replaying a 2.3 recording. */
  total_tokens?: number;
  /** Part of `input_tokens` read from a provider cache; absent under `middleware.pii` or when zero or unreported. */
  cache_read_tokens?: number;
  /** Part of `input_tokens` written to a provider cache; absent like `cache_read_tokens`. */
  cache_write_tokens?: number;
  /** Spend in USD; present when the agent has a `price`. */
  cost_usd?: number;
}

/** The effort an agent asked for and the level the transport sent for it. */
interface EffortResolution {
  readonly requested: Effort;
  /** The provider's level for this model, such as `"high"`; `null` leaves the endpoint default. */
  readonly resolved: string | null;
}

/** What `ctx.agent.<name>(...)` resolves with. */
interface AgentResult {
  /** The model's final answer. */
  text: string;
  /** The validated answer, when the agent declares `output_schema`. */
  json?: unknown;
  /** What the agent wrote with the `SetState` tool; `{}` when it wrote nothing. */
  state: Record<string, unknown>;
  usage: TokenUsage;
  /** Absent when the agent sets no `effort`. */
  effort?: EffortResolution | null;
  finish_reason: string | null;
  /**
   * The messages this call added, starting with its prompt; pass it as `history` to continue.
   * Absent from custom executors and from recordings made before transcripts existed.
   */
  transcript?: ChatMessage[];
}

/**
 * What `ctx.cmd.<name>(...)` resolves with. A command that exits non-zero
 * still resolves: check `ok`.
 */
interface CmdResult {
  /** `true` when the command exited with status 0 and did not time out. */
  ok: boolean;
  /** `null` when a signal killed the process or the call timed out. */
  exit_code: number | null;
  /** The signal number that killed the process, on Unix. */
  signal: number | null;
  timed_out: boolean;
  stdout: string;
  stderr: string;
}

type BudgetKind =
  | "tokens"
  | "tool_calls"
  | "cost"
  | "agent_calls"
  | "cmd_calls"
  | "wall_clock"
  | "worktrees";

/** Why a tool call was refused: `OrnoError.reason_code` on `tool_denied`. */
type ToolDenialCode =
  | "not_listed"
  | "effect_disallowed"
  | "domain_blocked"
  | "domain_not_allowed"
  | "scheme_not_permitted"
  | "blocked_address"
  | "dns_failed"
  | "outside_roots"
  | "read_only_root"
  | "invalid_path"
  | "symlink"
  | "no_roots"
  | "sandbox_unavailable"
  | "subagent_root_escape";

/**
 * Why an agent or command call rejected, by `kind`. Its `name` is
 * `"OrnoError"`; the class itself is not exported, so test `e.kind`.
 */
interface OrnoError extends Error {
  name: "OrnoError";
  kind:
    | "no_executor_registered"
    | "executor_error"
    | "node_payload_failure"
    | "iteration_limit_exceeded"
    | "budget_exceeded"
    | "tool_denied"
    | "output_schema_violation"
    | "privacy_blocked"
    | "context_overflow"
    | "timed_out"
    | "cancelled";
  /** `executor_error`: the error chain. */
  error?: string;
  /** `node_payload_failure`: the exit status, or `null` after a signal. */
  exit_code?: number | null;
  signal?: number | null;
  /** `node_payload_failure` and `timed_out`: the end of stderr. */
  stderr_tail?: string | null;
  /** `iteration_limit_exceeded`. */
  max_iterations?: number;
  /** `budget_exceeded`. */
  budget_kind?: BudgetKind;
  /** The `<name>#<n>` id of the call that rejected. */
  node_id: string;
  /** `tool_denied`: the declared tool name. */
  tool_name?: string;
  /** `tool_denied`: the stable cause; `reason` is the human detail. */
  reason_code?: ToolDenialCode;
  /** `tool_denied` or `context_overflow`. */
  reason?: string;
  /** `output_schema_violation`: the last attempt's violations. */
  errors?: string[];
  /** `timed_out`. */
  limit_secs?: number;
}

/** What `run()` receives. */
interface RunContext {
  readonly env: Readonly<Record<string, string>>;
  readonly run: { readonly id: string };
  /** One function per agent declared in `plan()`. */
  readonly agent: Readonly<
    Record<string, (prompt: string, options?: AgentCallOptions) => Promise<AgentResult>>
  >;
  /** One function per command declared in `plan()`. */
  readonly cmd: Readonly<
    Record<string, (args?: string[], options?: CmdCallOptions) => Promise<CmdResult>>
  >;
  /**
   * Present when `plan()` declares a `git` block. Each worktree counts
   * against `git.max_worktrees`. A run that succeeds removes its worktrees,
   * except those with uncommitted changes or commits no other branch has; a
   * failed run keeps them all. `run_finished.kept_worktrees` lists what stayed.
   */
  readonly worktree?: {
    create(options: WorktreeCreateOptions): Promise<Worktree>;
  };
  /**
   * Present when `plan()` declares a `git` block. Merges worktree branches
   * into `into` in a staging worktree, never in the checkout. Uncommitted
   * changes in a worktree are committed as `orno: <name>` first. Calls into
   * one branch run one after another.
   */
  readonly merge?: (options: MergeOptions) => Promise<MergeResult>;
}

interface SandboxSpec {
  /** Share the host network instead of a loopback-only namespace. */
  network: boolean;
  /** Paths mounted read-only; relative paths resolve against the working directory. */
  ro?: string[];
  /** Paths mounted read-write. */
  rw?: string[];
}

interface Price {
  input_usd_per_mtok: number;
  output_usd_per_mtok: number;
  /** Price of prompt tokens read from the provider cache; omitted means the input price. */
  cache_read_usd_per_mtok?: number;
  /** Price of prompt tokens written to the cache with the 5-minute TTL; omitted means the input price. */
  cache_write_usd_per_mtok?: number;
  /** Price of prompt tokens written to the cache with the 1-hour TTL; omitted means the input price. */
  cache_write_1h_usd_per_mtok?: number;
}

/** Retries of a failed LLM call with exponential backoff. Default 3 / 500 / 8000. */
interface RetryPolicy {
  /** Attempts including the first, 1 to 10. */
  max_attempts: number;
  base_delay_ms: number;
  /** At least `base_delay_ms`. */
  max_delay_ms: number;
}

/** Side effects granted to tools orno cannot inspect; the default needs both gates. */
type DeclaredEffect = "read_only" | "network" | "mutations" | "mutations_and_network";

type RootMode = "ro" | "rw";

/** A path is an `rw` root; the object form sets the mode. */
type Root = string | { path: string; mode: RootMode };

/** How `Grep` and `Glob` walk the roots. */
interface SearchPolicy {
  /** Visit hidden files and directories. Default false. */
  hidden?: boolean;
  /** Skip what `.gitignore` and `.ignore` exclude. Default true. */
  respect_ignore?: boolean;
}

/** Environment for the `Bash` child beyond the safe allowlist. */
interface BashEnv {
  /** Values may be secret handles; every literal is redacted like a credential. */
  set?: Record<string, SecretString>;
  /** Variables copied from orno's environment when present. */
  pass?: string[];
}

interface AgentPolicy {
  max_iterations: number;
  max_total_tokens: number;
  /** Tokens the model may generate per response; below `window_tokens` under a context budget. */
  max_output_tokens?: number;
  max_tool_calls: number;
  max_subagent_depth: number;
  allow_mutations: boolean;
  allow_network: boolean;
  /** Malformed tool arguments fed back before the next one fails the call (0-10). */
  max_parse_retries?: number;
  /** `feedback` returns a fixable tool denial to the model instead of failing. */
  on_tool_denied?: "fail" | "feedback";
  /** `feedback` answers a call to an unlisted tool instead of failing. */
  on_unknown_tool?: "fail" | "feedback";
  /** Corrections an `output_schema` agent gets (0-10, default 2). */
  max_output_corrections?: number | null;
  /** `wrap_up` tells the model before its last turn to answer with what it has. */
  on_iteration_limit?: "fail" | "wrap_up";
  max_cost_usd?: number | null;
  max_tool_output_bytes?: number | null;
  /** Gates the `SetState` tool. */
  allow_context_writes?: boolean;
  allowed_domains?: string[];
  blocked_domains?: string[];
  /** Directories the file tools may reach; the first is the working root and must be `rw`. */
  roots?: Root[];
  search?: SearchPolicy;
  bash_env?: BashEnv;
  /** Cap on the conversation history; `null` leaves it unbounded. */
  max_message_history_bytes?: number | null;
  on_history_overflow?: "truncate" | "summarize";
  /** Accepts a `Bash` tool next to `roots` or `allowed_domains` without a sandbox. */
  unconfined_shell?: boolean;
  sandbox?: SandboxSpec | null;
}

/** Requested reasoning effort, in increasing order. */
type Effort = "NONE" | "LOW" | "MEDIUM" | "HIGH" | "XHIGH" | "MAX";

type PrivacyAction = "redact" | "block";
type PiiRecognizer =
  | { id: string; action: PrivacyAction; kind: "email" | "luhn" }
  | { id: string; action: PrivacyAction; kind: "regex"; pattern: string };

interface MiddlewareConfig {
  command_filter?: Record<string, never> | false;
  compression?: Record<string, never> | false;
  context_budget?: {
    window_tokens: number;
    /** Positive and smaller than window_tokens. */
    completion_reserve: number;
    /** Subset of allowed_tools whose schemas the model sees. Omitted: all of allowed_tools; []: none. */
    tools?: string[];
  } | false;
  pii?: {
    fields?: { id: string; action: PrivacyAction; pointer: string }[];
    recognizers?: PiiRecognizer[];
  } | false;
  cache_telemetry?: Record<string, never> | false;
  /** Asks Anthropic models to cache each request's prefix; other providers cache on their own. */
  prompt_cache?: { ttl?: "5m" | "1h" } | false;
}

interface AgentConfig {
  model: string;
  provider: string;
  /** Requested reasoning effort. Use an unsuffixed model ID when setting this field. */
  effort?: Effort | null;
  policy: AgentPolicy;
  system?: string | null;
  /**
   * `Bash`, `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SetState`,
   * `mcp.<server>.<tool>`, `mcp.<server>.*`, `subagent.<agent>` and `cmd.<command>`.
   * Omitted equals `[]`: the model gets no tools, and any tool call ends the call.
   */
  allowed_tools?: string[];
  /** A JSON Schema object the final answer must satisfy. */
  output_schema?: Record<string, unknown>;
  /** Replaces the provider's default endpoint. */
  base_url?: string | null;
  headers?: Record<string, SecretString>;
  price?: Price | null;
  /** Overrides the plan's `retry` for this agent. */
  retry?: RetryPolicy;
  /** An object replaces that plugin's settings, false disables it, and omission inherits. */
  middleware?: MiddlewareConfig;
}

interface CommandSpec {
  /** Program and fixed leading arguments; never passed through a shell. */
  argv: string[];
  env?: Record<string, SecretString>;
  timeout_secs?: number | null;
  sandbox?: SandboxSpec | null;
  /** Offers the command to agents as the tool `cmd.<name>`. */
  tool?: CommandTool;
}

/** How a command is offered to agents as a tool. */
interface CommandTool {
  /** What the model reads; must not be blank. */
  description: string;
  /** Default `mutations_and_network`; `read_only` needs a closed sandbox with no `rw` paths. */
  effect?: DeclaredEffect;
  /** Whether the model may append arguments to `argv`. Default false. */
  allow_args?: boolean;
}

/** A tool an SDK host serves with its own function; agents call it as `callback.<name>`. */
interface CallbackTool {
  /** What the model reads; must not be blank. */
  description: string;
  /** JSON Schema object of the arguments, shown to the model as is. */
  input_schema: Record<string, unknown>;
  /** Side effects of the host function, checked against the calling agent's gates. */
  effect: DeclaredEffect;
  /** Seconds the host may take to answer; the calling agent's deadline caps it. */
  timeout_secs?: number | null;
}

type JwtAlgorithm = "RS256" | "RS384" | "RS512" | "ES256" | "ES384";

type McpAuthConfig =
  | { kind: "bearer"; token: SecretString }
  | { kind: "basic"; user: string; password: SecretString }
  | {
      /** OAuth client credentials with a shared secret; the token endpoint is discovered. */
      kind: "oauth_client_secret";
      client_id: string;
      client_secret: SecretString;
      scopes?: string[];
      /** Token audience; defaults to the server url. */
      resource?: string | null;
    }
  | {
      /** OAuth client credentials proven by a signed JWT (RFC 7523). */
      kind: "oauth_private_key_jwt";
      client_id: string;
      /** PEM, RSA or EC; the key type must match `algorithm`. */
      private_key: SecretString;
      algorithm: JwtAlgorithm;
      /** JWT `aud`; defaults to the issuer from the server's metadata. */
      audience?: string | null;
      scopes?: string[];
      resource?: string | null;
    }
  | { kind: "none" };

type McpServerConfig =
  | {
      transport: "stdio";
      command: string[];
      env?: Record<string, SecretString>;
      /** Seconds one `tools/call` may take; a timeout returns to the model as a recoverable tool error. Default `mcp_defaults.call_timeout_secs`, else 30. */
      call_timeout_secs?: number | null;
      /** Seconds the whole startup (spawn, then `tools/list`) may take. Default 30. */
      startup_timeout_secs?: number | null;
      /** Side effects of the server's tools; tool annotations are not read. */
      effect?: DeclaredEffect;
    }
  | {
      transport: "http";
      url: string;
      headers?: Record<string, SecretString>;
      auth?: McpAuthConfig | null;
      /** Seconds one `tools/call` may take; a timeout returns to the model as a recoverable tool error. Default `mcp_defaults.call_timeout_secs`, else 30. */
      call_timeout_secs?: number | null;
      /** Seconds the whole startup (connect, then `tools/list`) may take. Default 30. */
      startup_timeout_secs?: number | null;
      /** Side effects of the server's tools; tool annotations are not read. */
      effect?: DeclaredEffect;
    };

interface SpecBudget {
  /** Most agent calls the run may start. */
  max_agent_calls: number;
  /** Wall-clock limit for the whole run, in seconds. */
  timeout_secs: number;
  max_cmd_calls?: number | null;
  max_total_tokens?: number | null;
  /** Needs a `price` on every agent. */
  max_cost_usd?: number | null;
}

/** Plan-wide MCP server defaults. */
interface McpDefaults {
  /** `tools/call` timeout for servers that set none; a server's value wins, then this, then 30. */
  call_timeout_secs?: number | null;
}

/** Opt-in git access; without it the script has no worktrees or merges. */
interface GitSpec {
  /** Repository path, relative to the working directory. */
  repo: string;
  /** Most worktrees the run may create. */
  max_worktrees: number;
  /** Ref globs a merge may move, such as `orno/*`. Empty allows no merge. */
  merge_into?: string[];
}

/** What `plan()` returns. */
interface PlanSpec {
  budget: SpecBudget;
  agents?: Record<string, AgentConfig>;
  commands?: Record<string, CommandSpec>;
  /** Served only by the SDKs (`tools` run option); keys use letters, digits, `_` and `-`. */
  callback_tools?: Record<string, CallbackTool>;
  mcp_servers?: Record<string, McpServerConfig>;
  git?: GitSpec | null;
  /** Middleware defaults for agents and run-level processing. */
  middleware?: MiddlewareConfig;
  /** Retry policy for every agent's LLM calls. */
  retry?: RetryPolicy;
  mcp_defaults?: McpDefaults;
}
