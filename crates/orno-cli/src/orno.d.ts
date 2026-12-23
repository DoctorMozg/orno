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

  // BEGIN GENERATED SecretRef
  /** A reference to a secret declared in `export const secrets`. */
  export interface SecretRef {
    /** Name declared in `export const secrets`. */
    readonly $secret: string;
    /** Literal text put before the value, as in `Bearer <token>`. */
    readonly prefix?: string | null;
  }
  // END GENERATED SecretRef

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

// Runtime types for pipeline contexts, calls, results, and transcripts.

/** What `plan()` receives: the values of the names in `export const env`. */
interface PlanContext {
  readonly env: Readonly<Record<string, string>>;
  readonly run: { readonly id: string };
}

interface CallMetadata {
  /** Groups this call with other calls in the progress summary. */
  phase?: string | undefined;
  /** Display name for this call in progress, events, and recordings. */
  label?: string | undefined;
}

interface AgentCallOptions extends CallMetadata {
  /** JSON-serializable data, appended to the prompt inside a fence. */
  input?: unknown | undefined;
  /** Wall-clock limit for this call, in seconds. */
  timeout_secs?: number | undefined;
  /** Run in this worktree: its path becomes the agent's working root (and `Bash` directory). Needs a `git` block. */
  workspace?: Worktree | undefined;
  /** Earlier conversation this call continues, such as a previous result's `transcript`. With history, `prompt` may be `""`. */
  history?: ChatMessage[] | undefined;
}

interface ChatToolCall {
  /** Pairs the call with its `tool_result`. */
  call_id: string;
  fn_name: string;
  fn_arguments: unknown;
}

type ImageMediaType = "image/png" | "image/jpeg" | "image/gif" | "image/webp";

/** An inline image: `image/png`, `image/jpeg`, `image/gif` or `image/webp`, as base64 `data`. */
interface ImagePart {
  media_type: ImageMediaType;
  data: string;
}

/** A provider block orno does not model, sent back only to the same provider. */
interface RawBlock {
  provider: string;
  model: string;
  data: unknown;
}

/** Reasoning parts the transport preserves for the next turn. */
type ReasoningPart =
  | { type: "text"; text: string }
  | { type: "signature"; signature: string }
  | { type: "block"; data: unknown };

/** One message of an agent conversation. */
type ChatMessage =
  /** `images` are sent after the text. */
  | { role: "user"; content: string; images?: ImagePart[] }
  /** `reasoning` is the provider's, kept as for `tool_calls`. */
  | { role: "assistant"; content: string; reasoning?: ReasoningPart[]; raw?: RawBlock[] }
  /** Each call needs its `tool_result` right after; `content` is prose sent with the calls; `reasoning` is the provider's, and the parts privacy rules and secret redaction keep go back as is. */
  | { role: "tool_calls"; calls: ChatToolCall[]; content?: string; reasoning?: ReasoningPart[]; raw?: RawBlock[] }
  /** `images` are what the tool returned, sent after the text. */
  | { role: "tool_result"; call_id: string; content: string; images?: ImagePart[] };

interface CmdCallOptions extends CallMetadata {
  stdin?: string | undefined;
  /** Extra environment for the child, on top of the command's own `env`. */
  env?: Record<string, string> | undefined;
  timeout_secs?: number | undefined;
  /** Run with this worktree as the working directory. Needs a `git` block. */
  workspace?: Worktree | undefined;
}

interface WorktreeCreateOptions extends CallMetadata {
  /** One plain path component: letters, digits, `.`, `_`, `-`; no leading `-` or `.`. Unique within the run. */
  name: string;
  /** Any revision git resolves to a commit. Defaults to `"HEAD"`. */
  base?: string | undefined;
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
  verify?: string | undefined;
  /** Message of every merge commit. Defaults to `orno: merge <name>`. */
  message?: string | undefined;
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

// BEGIN GENERATED call errors
/**
 * Which budget dimension the agent exhausted. Carried on
 * `NodeFailure::BudgetExceeded` so downstream alerting can distinguish
 * a token-count breach from a tool-call-count breach.
 */
type BudgetKind = "tokens" | "tool_calls" | "cost" | "agent_calls" | "cmd_calls" | "wall_clock" | "worktrees";

/**
 * Why a tool call was refused, serialized as the `reason_code` string on
 * `Event::ToolDenied` and `NodeFailure::ToolDenied`. Unlike the human
 * `reason`, these names are a stable API. For `EffectDisallowed` the
 * `reason` names the flag exactly: `allow_mutations=false`,
 * `allow_network=false` or `allow_context_writes=false`.
 */
type ToolDenialCode = "not_listed" | "effect_disallowed" | "domain_blocked" | "domain_not_allowed" | "scheme_not_permitted" | "blocked_address" | "dns_failed" | "outside_roots" | "read_only_root" | "invalid_path" | "symlink" | "no_roots" | "sandbox_unavailable" | "subagent_root_escape";

/** Details of a rejected node call, discriminated by `kind`. */
type NodeFailureDetails = { readonly node_id?: string | undefined } & (
  | {
      readonly kind: "no_executor_registered";
      readonly node_kind: string;
    }
  | {
      readonly kind: "executor_error";
      readonly error: string;
    }
  | {
      readonly kind: "node_payload_failure";
      readonly exit_code: number | null;
      readonly signal: number | null;
      readonly stderr_tail: string | null;
    }
  | {
      readonly kind: "iteration_limit_exceeded";
      readonly max_iterations: number;
    }
  | {
      readonly kind: "budget_exceeded";
      readonly budget_kind: BudgetKind;
    }
  | {
      readonly kind: "tool_denied";
      readonly reason: string;
      readonly reason_code: ToolDenialCode;
      readonly tool_name: string;
    }
  | {
      readonly kind: "output_schema_violation";
      readonly errors: string[];
    }
  | {
      readonly kind: "privacy_blocked";
    }
  | {
      readonly kind: "context_overflow";
      readonly reason: string;
    }
  | {
      readonly kind: "timed_out";
      readonly limit_secs: number;
      readonly stderr_tail?: string | null;
    }
  | {
      readonly kind: "cancelled";
      readonly reason: string;
    }
);

/** Error thrown by `run()` host calls. Use `kind` to identify the failure. */
interface OrnoError extends Error {
  name: "OrnoError";
  kind: NodeFailureDetails["kind"];
  /** The call's id, when available and permitted by privacy rules. */
  node_id?: string | undefined;
  budget_kind?: BudgetKind;
  error?: string;
  errors?: string[];
  exit_code?: number | null;
  limit_secs?: number;
  max_iterations?: number;
  node_kind?: string;
  reason?: string;
  reason_code?: ToolDenialCode;
  signal?: number | null;
  stderr_tail?: string | null;
  tool_name?: string;
}
// END GENERATED call errors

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

// BEGIN GENERATED pipeline types
/**
 * Requested reasoning effort, in increasing order. Each provider maps it
 * onto the settings the configured model supports.
 */
type Effort = "NONE" | "LOW" | "MEDIUM" | "HIGH" | "XHIGH" | "MAX";

/**
 * Model prices in USD per million tokens. Without a cache-read price,
 * cached prompt tokens are charged at the input price.
 */
interface Price {
  /** Price of prompt tokens served from the provider cache. */
  cache_read_usd_per_mtok?: number | null;
  /**
   * Price of prompt tokens written to the provider cache with the 1-hour
   * TTL; unset means the input price. Anthropic charges 2x input.
   */
  cache_write_1h_usd_per_mtok?: number | null;
  /**
   * Price of prompt tokens written to the provider cache with the 5-minute
   * TTL; unset means the input price. Anthropic charges 1.25x input.
   */
  cache_write_usd_per_mtok?: number | null;
  input_usd_per_mtok: number;
  output_usd_per_mtok: number;
}

/**
 * Retries of a failed LLM call: up to `max_attempts` attempts in all, with
 * exponential backoff from `base_delay_ms` capped at `max_delay_ms`. Which
 * failures are retried is fixed, not configurable.
 */
interface RetryPolicy {
  /** Delay before the first retry, in milliseconds. */
  base_delay_ms: number;
  /** Attempts including the first, 1 to 10. */
  max_attempts: number;
  /** Upper bound on any single delay, in milliseconds. */
  max_delay_ms: number;
}

/** Whether a refused tool call ends the agent call or goes back to the model. */
type DenialRecovery = "fail" | "feedback";

/**
 * What the loop does with the turns it removes to keep the history
 * under `max_message_history_bytes`.
 */
type OnHistoryOverflow = "truncate" | "summarize";

/** What the loop does when it reaches `max_iterations`. */
type OnIterationLimit = "fail" | "wrap_up";

/**
 * What a sandboxed child can reach. The system directories (`/usr`, `/etc`,
 * `/bin`, `/lib*`) are always mounted read-only; everything else on the host
 * is invisible unless listed here.
 */
interface SandboxSpec {
  /**
   * Whether the child shares the host network. `false` leaves it with a
   * loopback-only network namespace.
   */
  network: boolean;
  /**
   * Paths mounted read-only. A relative path resolves against the working
   * directory, like `policy.roots`.
   */
  ro?: string[];
  /** Paths mounted writable. Defaults to none. Resolved like `ro`. */
  rw?: string[];
}

/** How `Grep` and `Glob` walk the roots. */
interface SearchPolicy {
  /** Visit hidden files and directories. */
  hidden?: boolean;
  /** Skip what `.gitignore` and `.ignore` files exclude. */
  respect_ignore?: boolean;
}

/** Opt in to separate reporting of provider cache observations. */
type CacheTelemetrySettings = Record<string, never>;

type DisabledMiddleware = false;

/** Lifetime of a cached prefix. Writing a `1h` entry costs more than a `5m` one. */
type CacheTtl = "5m" | "1h";

/** The side effects a pipeline author grants a tool orno cannot inspect. */
type DeclaredEffect = "read_only" | "network" | "mutations" | "mutations_and_network";

/** Opt in to projection for supported commands. */
type CommandFilterSettings = Record<string, never>;

/** Opt in to deterministic compression of eligible tool results. */
type CompressionSettings = Record<string, never>;

/** A per-request context window and the capacity reserved for completion. */
interface ContextBudgetSettings {
  completion_reserve: number;
  /**
   * Declaration-form names intersected with the authorized tool catalog.
   * Omission keeps every authorized tool. An empty list selects none.
   */
  tools?: string[];
  window_tokens: number;
}

/** How a matching privacy rule handles the protected value. */
type PrivacyAction = "redact" | "block";

/**
 * Opt-in git access for a run. Without this block the script gets no
 * worktree or merge calls.
 */
interface GitSpec {
  /** Most worktrees the run may create. */
  max_worktrees: number;
  /** Ref globs a merge may move, such as `orno/*`. Empty allows no merge. */
  merge_into?: string[];
  /** Repository path, relative to the working directory. */
  repo: string;
}

/** Signing algorithms for `oauth_private_key_jwt`: the set the MCP client supports. */
type JwtAlgorithm = "RS256" | "RS384" | "RS512" | "ES256" | "ES384";

/** Plan-wide defaults for MCP servers. */
interface McpDefaults {
  /**
   * Per-call `tools/call` timeout in seconds for servers that do not set
   * their own; a server's value wins, then this, then 30.
   */
  call_timeout_secs?: number | null;
}

/** Run-level limits. The two required fields bound every run. */
interface SpecBudget {
  /** Most agent calls the run may start. */
  max_agent_calls: number;
  /** Most command calls the run may start. `None` leaves them unbounded. */
  max_cmd_calls?: number | null;
  /** Spend in USD across every agent call. Needs a `price` on every agent. */
  max_cost_usd?: number | null;
  /** Tokens across every agent call. `None` leaves them unbounded. */
  max_total_tokens?: number | null;
  /** Wall-clock limit for the whole run, in seconds. */
  timeout_secs: number;
}

/** Whether an agent may write under a root or only read it. */
type RootMode = "ro" | "rw";

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type CacheTelemetrySettingsDeclaration = CacheTelemetrySettings | DisabledMiddleware;

/** Ask providers whose prompt cache is opt-in to cache each request's prefix. */
interface PromptCacheSettings {
  /** How long a cached prefix lives after its last use. Omission is `5m`. */
  ttl?: CacheTtl;
}

/** A tool backed by a function of the SDK host that runs the pipeline. */
interface CallbackTool {
  /** What the model reads about the tool; must not be blank. */
  description: string;
  /** Side effects the host function has, checked against the calling agent's gates. */
  effect: DeclaredEffect;
  /** JSON Schema object of the arguments, shown to the model as is. */
  input_schema: Record<string, unknown>;
  /** Seconds the host may take to answer; the calling agent's deadline caps it. */
  timeout_secs?: number | null;
}

/** How a command is offered to agents as a tool. */
interface CommandTool {
  /** Whether the model may append arguments to `argv`. */
  allow_args?: boolean;
  /** What the model reads about the tool; must not be blank. */
  description: string;
  /**
   * Side effects the command has, checked against the calling agent's
   * gates. `read_only` needs a closed `sandbox` that writes nowhere.
   */
  effect?: DeclaredEffect;
}

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type CommandFilterSettingsDeclaration = CommandFilterSettings | DisabledMiddleware;

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type CompressionSettingsDeclaration = CompressionSettings | DisabledMiddleware;

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type ContextBudgetSettingsDeclaration = ContextBudgetSettings | DisabledMiddleware;

/** A rule for the value at an RFC 6901 JSON Pointer in a structured payload. */
interface PiiFieldRule {
  action: PrivacyAction;
  id: string;
  /** RFC 6901 JSON Pointer. Runtime validation limits it to 1024 UTF-8 bytes. */
  pointer: string;
}

interface EmailPiiRecognizer {
  kind: "email";
  action: PrivacyAction;
  id: string;
}

interface LuhnPiiRecognizer {
  kind: "luhn";
  action: PrivacyAction;
  id: string;
}

interface RegexPiiRecognizer {
  kind: "regex";
  action: PrivacyAction;
  id: string;
  /** Rust regex. Runtime validation limits it to 512 UTF-8 bytes. */
  pattern: string;
}

type BuiltinPiiRecognizer = EmailPiiRecognizer | LuhnPiiRecognizer;

/** Bounded, local text recognizers. */
type PiiRecognizer = BuiltinPiiRecognizer | RegexPiiRecognizer;

/** A root with an explicit mode. */
interface RootEntry {
  mode: RootMode;
  path: string;
}

/**
 * Literal text, or the name of a secret whose value is supplied at run
 * start.
 */
type SecretString = import("orno").SecretRef | string;

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type PromptCacheSettingsDeclaration = PromptCacheSettings | DisabledMiddleware;

/** Privacy rules for structured fields and text. */
interface PiiSettings {
  fields?: PiiFieldRule[];
  recognizers?: PiiRecognizer[];
}

/**
 * One filesystem root of an agent. JSON takes a path (read-write) or
 * `{ path, mode }`; an `rw` root prints as a plain path.
 */
type Root = string | RootEntry;

/** Environment for the `Bash` child beyond the safe allowlist. */
interface BashEnv {
  /** Variables copied from orno's own environment when present. */
  pass?: string[];
  /**
   * Variables set to these values. A value may be a secret handle, which is
   * always redacted; a literal only when its name or value looks like a credential.
   */
  set?: Record<string, SecretString>;
}

/**
 * An external program the script may run. `argv` is never passed through
 * a shell.
 */
interface CommandSpec {
  /** Program and fixed leading arguments. */
  argv: string[];
  /**
   * Environment overrides for the child, on top of the safe allowlist.
   * A value may be a secret handle.
   */
  env?: Record<string, SecretString>;
  /**
   * Runs the command inside bubblewrap (Linux only). It starts in the
   * working directory of the orno process, which must lie inside a `ro`
   * or `rw` path. The run refuses to start when `bwrap` is missing.
   */
  sandbox?: SandboxSpec | null;
  /** Per-call wall-clock limit in seconds. */
  timeout_secs?: number | null;
  /** Offers the command to agents as the tool `cmd.<name>`. */
  tool?: CommandTool;
}

interface McpBearerAuth {
  kind: "bearer";
  token: SecretString;
}

interface McpBasicAuth {
  kind: "basic";
  password: SecretString;
  user: string;
}

/**
 * `OAuth` 2.0 client credentials with a shared secret. Orno discovers the
 * token endpoint, fetches a token at startup and renews it on expiry.
 */
interface McpOAuthClientSecretAuth {
  kind: "oauth_client_secret";
  client_id: string;
  client_secret: SecretString;
  /** Token audience; defaults to the server url. */
  resource?: string | null;
  scopes?: string[];
}

/** `OAuth` 2.0 client credentials proven by a signed JWT (RFC 7523). */
interface McpOAuthPrivateKeyJwtAuth {
  kind: "oauth_private_key_jwt";
  algorithm: JwtAlgorithm;
  /** JWT `aud`; defaults to the issuer from the server's metadata. */
  audience?: string | null;
  client_id: string;
  /** PEM, RSA or EC; the key type must match `algorithm`. */
  private_key: SecretString;
  resource?: string | null;
  scopes?: string[];
}

interface McpNoAuth {
  kind: "none";
}

/**
 * MCP HTTP authentication. `bearer` takes a single token; `basic`
 * takes `user`/`password`; the `oauth_*` kinds fetch their own token;
 * `none` is the absence-of-auth sentinel and equals omitting `auth`.
 */
type McpAuthConfig = McpBearerAuth | McpBasicAuth | McpOAuthClientSecretAuth | McpOAuthPrivateKeyJwtAuth | McpNoAuth;

/** A plugin declaration. Absence is represented by the registry's optional fields. */
type PiiSettingsDeclaration = PiiSettings | DisabledMiddleware;

/**
 * Agent-loop strictness knobs. Every field is required in Rust
 * construction; defaults belong in docs and examples, not silently
 * in code. Wall-clock is **not** here: the run-level `budget.timeout_secs`
 * and the per-call `timeout_secs` option bound it.
 */
interface AgentPolicy {
  /**
   * Gates `ToolEffect::ContextSelf` (the `SetState` builtin).
   * Defaults to `false` so a pipeline that never references the
   * tool sees no shape change. When `false`, any `SetState` call
   * returns a tool-result denial string exactly like
   * `allow_mutations=false` denies filesystem tools.
   */
  allow_context_writes?: boolean;
  allow_mutations: boolean;
  allow_network: boolean;
  allowed_domains?: string[];
  /** Environment the `Bash` child gets on top of the safe allowlist. */
  bash_env?: BashEnv;
  blocked_domains?: string[];
  /**
   * Spend cap in USD across the whole subagent tree, like
   * `max_total_tokens`. Needs a `price` on this agent and on every
   * subagent reachable from it. `None` leaves cost unbounded.
   */
  max_cost_usd?: number | null;
  max_iterations: number;
  /**
   * Soft cap on the approximate byte size of the conversation history
   * (content lengths of every message; the prompt and system prompt are
   * not counted). Checked once per turn, after all of the turn's tool
   * results are in. When the history is over the cap, the loop removes
   * the oldest whole turns, never separating a tool call from its
   * results and always keeping the newest turn, so a single turn larger
   * than the cap stays. `on_history_overflow` decides whether the
   * removed turns are dropped or summarized.
   *
   * `None` disables the cap (not recommended for long-running agents).
   * The default (4 MiB) is generous enough for normal tool-call loops
   * and tight enough to prevent multi-gigabyte prompt payloads.
   */
  max_message_history_bytes?: number | null;
  /**
   * Corrective turns an `output_schema` agent gets for an invalid or
   * missing `Respond` before the call fails with `OutputSchemaViolation`.
   * `None` means [`DEFAULT_OUTPUT_CORRECTIONS`]; needs an `output_schema`.
   */
  max_output_corrections?: number | null;
  /**
   * Cap on the tokens the model may generate in one response. Must be
   * below `window_tokens` when a context budget applies.
   */
  max_output_tokens?: number | null;
  /**
   * Malformed tool-argument payloads fed back to the model before the
   * next one fails the call with `ParseFailed`. Counted per agent loop.
   */
  max_parse_retries?: number;
  max_subagent_depth: number;
  max_tool_calls: number;
  /**
   * Cap on per-call tool output (in bytes) appended to the
   * conversation history that the next LLM turn sees. A handler may
   * legally return any size; the loop truncates the head bytes that
   * fit and appends an ellipsis marker before pushing the
   * `ToolResult` message. `None` keeps the built-in default (256 KiB)
   * — large enough for typical Read / `WebFetch` results, small enough
   * to bound conversation growth on a runaway tool. Set to a small
   * value in tests to make the truncation observable.
   */
  max_tool_output_bytes?: number | null;
  max_total_tokens: number;
  /**
   * What happens to the turns removed by `max_message_history_bytes`.
   * Defaults to `truncate`.
   */
  on_history_overflow?: OnHistoryOverflow;
  /** What happens when the last iteration is reached without an answer. */
  on_iteration_limit?: OnIterationLimit;
  /**
   * What a handler-raised denial (a path outside `roots`, a blocked
   * address) does. Config-level denials the model cannot fix always fail.
   */
  on_tool_denied?: DenialRecovery;
  /** What a call to a tool missing from `allowed_tools` does. */
  on_unknown_tool?: DenialRecovery;
  /**
   * Filesystem roots the `Read` / `Write` / `Edit` / `Grep` / `Glob`
   * builtins are jailed to. When the agent's `allowed_tools` list
   * contains any of those names, this list must be non-empty —
   * `LoopAgent` rejects with `AgentError::InvalidPolicy` at run start.
   * An absolute path must sit inside some root; a relative path
   * resolves against `roots[0]`, which is also the default search
   * directory for `Grep` / `Glob` and the base for Bash `cwd`.
   * An entry is a path (`rw`) or `{ path, mode }`; `roots[0]` must be `rw`.
   */
  roots?: Root[];
  /**
   * Runs `Bash` inside bubblewrap (Linux only): system directories
   * read-only, `ro` / `rw` paths mounted as listed, no network unless
   * `network` is true. With every `rw` path inside `roots` and no network
   * next to `allowed_domains`, `Bash` no longer needs `unconfined_shell`.
   * The run refuses to start when `bwrap` is missing.
   */
  sandbox?: SandboxSpec | null;
  /**
   * How `Grep` / `Glob` walk the roots. Set by the pipeline author, never
   * by model arguments.
   */
  search?: SearchPolicy;
  /**
   * Acknowledges that `Bash` escapes `allowed_domains` and `roots`:
   * a shell can open any connection and touch any path orno cannot
   * see. Pipeline validation rejects an agent that lists `Bash`
   * next to either confinement unless this is `true`.
   */
  unconfined_shell?: boolean;
}

interface McpStdioConfig {
  transport: "stdio";
  /** Per-call `tools/call` timeout in seconds. Defaults to 30 when omitted. */
  call_timeout_secs?: number | null;
  /** argv vector. Not passed through a shell. */
  command: string[];
  /**
   * Side effects of this server's tools. MCP tool annotations are not
   * read: this is the only grant, and the default assumes both.
   */
  effect?: DeclaredEffect;
  env?: Record<string, SecretString>;
  /**
   * Seconds the whole startup (spawn or connect, then `tools/list`) may
   * take. Defaults to 30 when omitted.
   */
  startup_timeout_secs?: number | null;
}

interface McpHttpConfig {
  transport: "http";
  auth?: McpAuthConfig | null;
  /** Per-call `tools/call` timeout in seconds. Defaults to 30 when omitted. */
  call_timeout_secs?: number | null;
  /**
   * Side effects of this server's tools. MCP tool annotations are not
   * read: this is the only grant, and the default assumes both.
   */
  effect?: DeclaredEffect;
  headers?: Record<string, SecretString>;
  /**
   * Seconds the whole startup (spawn or connect, then `tools/list`) may
   * take. Defaults to 30 when omitted.
   */
  startup_timeout_secs?: number | null;
  url: string;
}

/**
 * MCP server declaration. Two transports in v0.1: stdio subprocess and
 * HTTP.
 */
type McpServerConfig = McpStdioConfig | McpHttpConfig;

/** Registry of the built-in plugins accepted by pipeline and agent declarations. */
interface MiddlewareConfig {
  cache_telemetry?: CacheTelemetrySettingsDeclaration;
  command_filter?: CommandFilterSettingsDeclaration;
  compression?: CompressionSettingsDeclaration;
  context_budget?: ContextBudgetSettingsDeclaration;
  pii?: PiiSettingsDeclaration;
  prompt_cache?: PromptCacheSettingsDeclaration;
}

/**
 * Named agent configuration. Called from `run()` as `ctx.agent.<name>` and
 * delegated to through `subagent.<name>` entries in another agent's
 * `allowed_tools`.
 */
interface AgentConfig {
  /**
   * Tool allowlist. Builtin names (`Bash`, `Read`, `Edit`, `Write`,
   * `Grep`, `Glob`, `WebFetch`, `SetState`), `mcp.<server>.<tool>` / `mcp.<server>.*`, and
   * `subagent.<agent-name>`. Empty list means the agent has no tools.
   */
  allowed_tools?: string[];
  /**
   * Endpoint that replaces the provider's default (`openai`,
   * `anthropic`, `openrouter`), or `OLLAMA_HOST` for `ollama`. Same
   * rule as an MCP http url: `https`, or `http` to a loopback host; a
   * literal blocked IP is rejected. With it set, the
   * vendor API-key variable is optional, so auth can come from `headers`.
   */
  base_url?: string | null;
  /** Optional reasoning effort for the configured model. */
  effort?: Effort | null;
  /**
   * Extra request headers. A value may be a secret handle; every value is
   * redacted from logs, events and recordings like a secret. A
   * header named like the provider's auth header (`Authorization`,
   * `x-api-key`) replaces the one built from the API key.
   */
  headers?: Record<string, SecretString>;
  /** Whole-plugin overrides of the pipeline's middleware defaults. */
  middleware?: MiddlewareConfig;
  /**
   * Provider-side model identifier. For `OpenRouter` this is the
   * slash-prefixed route (`openai/gpt-5`); for direct-vendor
   * providers this is the vendor's own model name.
   */
  model: string;
  /**
   * JSON Schema (an object schema) the agent's final answer must
   * satisfy. When set, the agent finishes by calling the synthetic
   * `Respond` tool, whose parameters are this schema; the validated
   * value is returned as `AgentResult.json`. Remote `$ref`s are not
   * resolved.
   */
  output_schema?: Record<string, unknown> | null;
  policy: AgentPolicy;
  /**
   * What the model costs; required to meter this agent's spend against
   * `policy.max_cost_usd`. There is no built-in price table, because
   * prices go stale.
   */
  price?: Price | null;
  /** `LlmTransport` provider key. Default in v0.1 is `openrouter`. */
  provider: string;
  /** Retry policy for this agent's LLM calls; overrides the plan's `retry`. */
  retry?: RetryPolicy | null;
  /** Optional system prompt. */
  system?: string | null;
}

/** A validated `plan()` result. */
interface PlanSpec {
  /** Named agent configurations, called from `run()` as `ctx.agent.<name>`. */
  agents?: Record<string, AgentConfig>;
  budget: SpecBudget;
  /** Tools an SDK host serves with its own functions; agents call them as `callback.<name>`. */
  callback_tools?: Record<string, CallbackTool>;
  /** Named external commands, called from `run()` as `ctx.cmd.<name>`. */
  commands?: Record<string, CommandSpec>;
  /** Opt-in git access: worktrees and merges. Absent means neither. */
  git?: GitSpec | null;
  /** Defaults for MCP servers that do not set their own. */
  mcp_defaults?: McpDefaults | null;
  /**
   * MCP servers; those an agent references are spawned at run start and
   * torn down at run end.
   */
  mcp_servers?: Record<string, McpServerConfig>;
  /** Defaults for agents and run-level middleware. */
  middleware?: MiddlewareConfig;
  /** Retry policy for every agent's LLM calls; an agent's `retry` overrides it. */
  retry?: RetryPolicy | null;
  /**
   * Name that lets a recording replay on another host: 1-128 characters of
   * `A-Z a-z 0-9 . _ : / -`.
   */
  workflow?: string | null;
}
// END GENERATED pipeline types
