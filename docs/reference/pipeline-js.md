# Pipeline JS

A pipeline has a JavaScript entry module. `plan(ctx)` returns the spec, including the budget and the agents, MCP servers, and commands the pipeline can use. `run(ctx)` orchestrates those calls. For a runnable example that needs no API key, start with [Write a JavaScript pipeline](../tutorials/first-js-script.md).

[File format](#file-format) · [Plan spec](#plan) · [Run context](#runctx) · [Concurrency](#concurrency-and-call-ids) · [Runtime helpers](#orno-module) · [Replay](#recording-replay-and-resume) · [Editor support](#editor-support)

```js
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: {
      greeter: {
        model: "openai/gpt-5",
        provider: "openrouter",
        effort: "NONE",
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
        },
      },
    },
  };
}

export async function run(ctx) {
  const reply = await ctx.agent.greeter("Say hello.");
  return { greeting: reply.text };
}
```

`orno validate` and `orno plan` require both exports and call `plan()` only. `orno run` also calls `run()`.

## File format

A pipeline is an ES module evaluated in a sandboxed QuickJS VM. The file must end in `.js` or `.mjs`, and any other path, a YAML pipeline included, is refused with `NotAScript` before it is read.

| Export   | Required | Type                    | Purpose                                            |
| -------- | -------- | ----------------------- | -------------------------------------------------- |
| `plan`   | yes      | `(ctx: PlanContext) => PlanSpec` | Synchronous. Returns the spec.                |
| `run`    | yes      | `(ctx: RunContext) => unknown` | Drives host calls. Orno awaits the result and serializes it to JSON. |
| `env`    | no       | `string[]`              | Environment names the script may read.             |
| `secrets`| no       | `string[]`              | Credential names the script may reference.         |

The runtime is embedded in orno. Import from `"orno"` or use a relative specifier such as `./lib/prompts.js`. Relative imports resolve from the importing module, must end in `.js` or `.mjs`, and must stay under the entry script's directory after symlink resolution. Use [`file.json()`](#orno-module) to read adjacent JSON data. Package imports, `node:` builtins, URLs, absolute paths and other file extensions cause a module load error.

### env

```js
export const env = ["TICKET"];
```

Names must match `[A-Za-z_][A-Za-z0-9_]*`, appear once, and not also appear in `secrets`. Violations cause a module load error.

`ctx.env` holds exactly these names, in both `plan()` and `run()`. Reading any other property throws `ReferenceError: env var `X` is not declared in `export const env``. A declared name with no value stops the run before `plan()` is called.

Values come from, lowest to highest precedence:

1. The process environment.
2. `--env-file` files, later files over earlier ones.
3. `-e KEY=VAL` flags, last flag wins.

A `-e` flag for an undeclared name is an error. An env-file key that is not declared is ignored with a warning on stderr. Use `secrets` for credentials. Recordings store admitted declared environment values, as described in [Recording, replay and resume](#recording-replay-and-resume). See [CLI](cli.md#orno-run) for the flags.

Commands do not inherit `ctx.env`. A child sees only `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM` from orno's environment, plus the command's own `env`. Pass a value on explicitly with `env: { TICKET: ctx.env.TICKET }`.

### secrets

```js
import { secret } from "orno";

export const secrets = ["GATEWAY_TOKEN"];
// in plan():
//   auth: { kind: "bearer", token: secret("GATEWAY_TOKEN") }
```

Same name rules as `env`. Secret values come from the process environment, then `--secrets-file` (later files win). Any `--env-file` entry whose name is declared here is routed to secrets. `-e` refuses a secret name, because argv leaks into shell history. If a referenced secret has no value, the run fails to start: `secret `X` has no value; set it in the process environment or pass it with `--secrets-file``.

`secret(name)` returns the frozen handle `{ "$secret": name }`. JS never sees the value. Orno resolves handles after `plan()` and redacts known secret values in protected output. See [Privacy limits](middleware.md#privacy-limits) for coverage.

A handle is accepted only in these fields. A handle elsewhere causes plan validation to fail.

| Field                          | Example                                   |
| ------------------------------ | ----------------------------------------- |
| `agents.<name>.headers.<h>`    | `{ Authorization: secret("T") }`          |
| `agents.<name>.policy.bash_env.set.<k>` | `Bash` environment |
| `mcp_servers.<name>.env.<k>`   | stdio server environment                  |
| `mcp_servers.<name>.headers.<h>` | http server header                      |
| `mcp_servers.<name>.auth.token` / `auth.password` | bearer or basic auth   |
| `mcp_servers.<name>.auth.client_secret` / `auth.private_key` | OAuth client credentials |
| `commands.<name>.env.<k>`      | command environment                       |

`secret(name, { prefix })` puts literal text before the value, so `secret("T", { prefix: "Bearer " })` builds a `Bearer <token>` header. Its handle is `{ "$secret": name, "prefix": "Bearer " }`. Passing any other option throws. Calling `secret()` while the module loads (outside `plan()`) throws, and so does a name that is not in `export const secrets`.

Provider API keys (`OPENAI_API_KEY` and so on) are separate: see [environment variables](env-vars.md#provider-credentials).

## plan()

`plan(ctx)` runs once, synchronously. It must return a JSON-serializable object. A promise, `undefined`, or a non-JSON value is an error. Orno checks the spec schema, secret handles, and semantic constraints. The CLI reports the failure category for module load and plan evaluation errors. For invalid specs, it prints a generic validation error and points to `orno schema`.

### PlanCtx

The generated TypeScript declarations name this type `PlanContext`.

| Field    | Type                       | Value                                     |
| -------- | -------------------------- | ----------------------------------------- |
| `ctx.env` | `Record<string, string>`  | The declared `env` values.                |
| `ctx.run.id` | `string`               | The constant `"plan"`.                    |

`ctx` is frozen. There is no `ctx.agent` or `ctx.cmd` in `plan()`.

### Spec shape

| Key           | Required | Type                            | Section                    |
| ------------- | -------- | ------------------------------- | -------------------------- |
| `budget`      | yes      | object                          | [budget](#budget)          |
| `agents`      | no       | map of name to agent            | [agents](#agents)          |
| `mcp_servers` | no       | map of name to server           | [mcp_servers](#mcp_servers) |
| `commands`    | no       | map of name to command          | [commands](#commands)      |
| `callback_tools` | no    | map of name to callback tool    | [callback.\<name\>](tools.md#callbackname) (SDK only) |
| `git`         | no       | object                          | [git](#git)                |
| `middleware`  | no       | object                          | [Middleware defaults](middleware.md) |
| `retry`       | no       | object                          | [retry](#retry)            |
| `mcp_defaults` | no      | object                          | [mcp_defaults](#mcp_defaults) |
| `workflow`    | no       | string                          | [Recording, replay and resume](#recording-replay-and-resume) |

Spec objects reject unknown fields. `orno plan x.js` prints a [masked inspection](cli.md#orno-plan) with defaults filled in and secret handles kept as references. `orno schema` prints the spec's JSON Schema and `orno types` its TypeScript declarations (see [Editor support](#editor-support)).

### budget

Run-level limits. A breach ends the run: see [Run budget](#run-budget).

| Field              | Required | Type    | Constraint                  | Meaning                                              |
| ------------------ | -------- | ------- | --------------------------- | ---------------------------------------------------- |
| `max_agent_calls`  | yes      | integer | greater than 0              | Most `ctx.agent` calls the run may start.            |
| `timeout_secs`     | yes      | integer | greater than 0              | Wall clock for the whole run, MCP server startup included, and the `run()` deadline. |
| `max_cmd_calls`    | no       | integer | greater than 0 when set     | Most `ctx.cmd` calls. Unbounded when omitted.        |
| `max_total_tokens` | no       | integer | greater than 0 when set     | Tokens across every agent call.                      |
| `max_cost_usd`     | no       | number  | finite, greater than 0      | USD across every agent call. Every agent needs a `price`. |

### retry

Retries of a failed LLM call. The plan-level `retry` applies to every agent; an agent's own `retry` replaces it. Which failures are retried is fixed.

| Field           | Required | Type                     | Default | Meaning                                        |
| --------------- | -------- | ------------------------ | ------- | ---------------------------------------------- |
| `max_attempts`  | yes      | integer, 1 to 10         | 3       | Attempts, the first included.                  |
| `base_delay_ms` | yes      | integer, at least 1      | 500     | Delay before the first retry; each later delay doubles, with jitter. |
| `max_delay_ms`  | yes      | integer, at least `base_delay_ms` | 8000 | Upper bound on one delay, a `retry-after` wait included. |

The defaults apply when no `retry` is declared. A `retry-after` response header, in seconds or as an HTTP date, replaces the backoff for that wait. Statuses, the deadline rule and streaming are in [LLM retries](errors.md#llm-retries); the implementation is `crates/orno-core/src/llm/genai/mod.rs` (`retry_delay`).

### agents

`agents.<name>` configures one agent, called as `ctx.agent.<name>(...)` and delegated to as `subagent.<name>`. `policy` is required, and so are `model` and `provider`.

| Field           | Required | Type                         | Default | Meaning                                                                 |
| --------------- | -------- | ---------------------------- | ------- | ----------------------------------------------------------------------- |
| `model`         | yes      | string                       |         | Provider-side model id. For `openrouter` it is the route (`openai/gpt-5`). |
| `provider`      | yes      | string                       |         | `openai`, `anthropic`, `ollama` or `openrouter`. Validated with the spec. |
| `effort`        | no       | [Reasoning effort](#effort) or `null` | omitted | Requested reasoning effort for this agent.                        |
| `system`        | no       | string                       | none    | System prompt.                                                          |
| `allowed_tools` | no       | string[]                     | `[]`    | The tool allowlist, below. Empty means no tools.                        |
| `output_schema` | no       | JSON Schema object           | none    | [Structured final answer](#output_schema).                              |
| `base_url`      | no       | string                       | none    | [Endpoint override](#base_url-and-headers).                             |
| `headers`       | no       | map of name to string or secret | `{}` | Extra request headers.                                                  |
| `price`         | no       | `{ input_usd_per_mtok, output_usd_per_mtok, cache_read_usd_per_mtok?, cache_write_usd_per_mtok?, cache_write_1h_usd_per_mtok? }` | none | USD per million tokens, each a finite number, 0 or more. No built-in table exists, so prices cannot go stale. Cache reads are charged at `cache_read_usd_per_mtok` when it is set, otherwise at the input price. With it set, a cached prompt token also counts toward `max_total_tokens` at the ratio of the cache price to the input price, so a long cached conversation does not use up the token cap at full weight. `cache_write_usd_per_mtok` (5-minute TTL) and `cache_write_1h_usd_per_mtok` (1-hour TTL) are cache-write prices; unset means the input price. Anthropic charges 1.25x and 2x input. |
| `retry`         | no       | [retry](#retry)              | the plan's `retry` | Retry policy for this agent's LLM calls. |
| `middleware`    | no       | object                       | inherits | [Per-agent overrides](middleware.md#policy-resolution). |
| `policy`        | yes      | object                       |         | [policy](#policy).                                                      |

#### effort

Set `effort` to `"NONE"`, `"LOW"`, `"MEDIUM"`, `"HIGH"`, `"XHIGH"`, or `"MAX"`. Orno normalizes values to uppercase. Omitting the field or setting it to `null` keeps the existing behavior, including model names with legacy effort suffixes. Setting an effort level and an effort suffix together is a validation error for providers that recognize those suffixes.

- `NONE` turns reasoning off when the model allows it. Otherwise it picks the lowest supported level.
- `LOW`, `MEDIUM`, `HIGH`, and `XHIGH` use the exact level when available. If the level is missing, Orno selects the highest enabled level below it, or the lowest enabled level above it when there is no lower level. For example, `XHIGH` becomes `HIGH` on a model that tops out at `HIGH`.
- `MAX` picks the configured model's highest supported level.

When a model returns reasoning with its tool calls, orno sends that reasoning back with those calls on the next turn, in the form the provider asks for: `reasoning_content` for DeepSeek and Kimi, signed `thinking` blocks for Anthropic, `reasoning_details` for OpenRouter and thought signatures for Gemini. Providers that refuse the field never receive it. The returned reasoning counts as input tokens and toward [`context_budget`](middleware.md#context-fitting).

Orno uses provider capability metadata where available and falls back to documented model capabilities. With a custom `base_url`, the configured `provider` still selects the request format. When Orno cannot determine a supported setting, it logs a warning with a link to [open an issue](https://github.com/DoctorMozg/orno/issues/new) and uses the endpoint's default behavior.

The [hello example](../../examples/hello/) requests `NONE` for a short reply. The [PR review example](../../examples/pr-review/) requests `HIGH` for the reviewer and `MEDIUM` for each lens.

##### Capability probe

An agent with `effort` set and provider `anthropic`, `openrouter` or `ollama` makes one metadata request per model before its first completion. Orno reads the model's supported effort levels from the response (`crates/orno-core/src/llm/genai/effort/probe.rs`, `MetadataProbe::plan`).

| Provider     | Request                                  | Auth headers                                   |
| ------------ | ---------------------------------------- | ---------------------------------------------- |
| `anthropic`  | `GET {base_url}models/{model}`           | `x-api-key` and `anthropic-version: 2026-10-21` |
| `openrouter` | `GET {base_url}models`, entry matched by id | `Authorization: Bearer`                     |
| `ollama`     | `POST {base_url}api/show` with `{"model": ...}` | none                                    |

The agent's `headers` are added to the request. A header named like a default one replaces it, so an `anthropic-version` or auth header you declare wins. The request has a 3 second timeout, follows no redirects, and reads at most 16 MiB of body (`METADATA_TIMEOUT`, `MAX_METADATA_BYTES`).

Any failure (bad status, timeout, oversize or unparsable body) falls back to the built-in table of documented capabilities. When that has nothing either, orno logs "Reasoning effort is unknown or unsupported" and sends the request without an effort field, so the endpoint default applies. The result is cached for the transport's life, per provider, model and endpoint.

The probe URL goes through the same [privacy and network checks](middleware.md#privacy-limits) as the completion URL, before any send (`crates/orno-core/src/llm/genai/routes.rs`, `prepare_routes`).

Completions send `anthropic-version: 2023-06-01` because `2026-10-21` removes `temperature`, `top_p` and `top_k` and answers a request that sends them with 400 ([API versions](https://platform.claude.com/docs/en/api/versioning)). The two values are `ANTHROPIC_API_VERSION` (`routes.rs`) and `ANTHROPIC_MODELS_API_VERSION` (`effort/probe.rs`). The probe sends the newer version because the [Models API reference](https://platform.claude.com/docs/en/api/models/retrieve) documents `capabilities.effort` and `capabilities.thinking.types` under it, and the probe sends no completion parameters. An `anthropic-version` header in the agent's `headers` overrides both.

#### allowed_tools

Entries are exact strings:

| Entry                     | Meaning                                                   |
| ------------------------- | --------------------------------------------------------- |
| `Bash`, `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SetState` | A builtin. See [tools](tools.md). |
| `mcp.<server>.<tool>`     | One tool of a declared MCP server.                        |
| `mcp.<server>.*`          | Every tool the server advertises at handshake. Only a whole `*` segment is a wildcard. |
| `subagent.<agent>`        | Delegate to another declared agent.                       |
| `cmd.<command>`           | A declared command with a [`tool`](#command-tool) block. See [`cmd.<name>`](tools.md#cmdname). |

Checks at validation:

- An unknown name, an undeclared agent, server or command, a `cmd.<name>` whose command has no `tool` block, or a malformed `mcp.` reference (`mcp.srv.`, `mcp.a.b..c`) is an error.
- Two entries that share a wire name (`a.b` and `a_b`) are an error.
- Each tool needs its effect enabled in the policy: `Write` and `Edit` need `allow_mutations`, `WebFetch` needs `allow_network`, `SetState` needs `allow_context_writes`, and `Bash` needs both `allow_mutations` and `allow_network`. An `mcp.*` tool needs the gates its server's `effect` names, both by default, and a `cmd.*` tool the gates its declared `effect` names.
- `max_tool_calls` must be above 0 when `allowed_tools` is not empty.
- A `subagent.<child>` must not be more permissive than its parent: no `allow_*` flag the parent lacks, every child `rw` root inside a parent `rw` root and clear of every parent `ro` root (neither equal to, under, nor containing one), every child `ro` root inside any parent root (when the parent has roots), and `child.max_subagent_depth + 1 <= parent.max_subagent_depth`. A child that copies its parent's roots, such as `[rw repo, ro repo/vendor]`, is refused, because its `rw repo` contains the parent's `ro` root; list `rw` roots beside the `ro` one instead.
- When the parent has an `ro` root, a child that lists `Bash` needs its own `roots`, a `sandbox` and no `unconfined_shell`; otherwise its shell could write into that root. A child without `Bash`, such as a web-only one with no `roots`, is fine.
- The root and `Bash` rules above also hold against every ancestor that declares `roots`, not only the direct parent, each ancestor checked on its own. A middle agent with no roots, or with only `rw` roots, does not lift a grandparent's `ro` root: in `parent` (`roots: ["/w", {path: "/w/vendor", mode: "ro"}]`) -> `mid` (no roots) -> `leaf`, a `leaf` with an `rw` root on `/w/vendor` or an unconfined `Bash` is an error naming both agents, as in ``agent `parent` cannot delegate (through `mid`) to `leaf`: ...``.

`Read`, `Write`, `Edit`, `Grep` and `Glob` also need non-empty `policy.roots`. That check happens when the call starts, not in `validate`: the call fails with `executor_error` and `invalid agent policy: policy.roots must be non-empty ...`.

#### policy

Required fields have no default. Defaults below are what `orno plan` prints.

| Field                       | Required | Type / values               | Default      | Meaning                                                                 |
| --------------------------- | -------- | --------------------------- | ------------ | ----------------------------------------------------------------------- |
| `max_iterations`            | yes      | integer, at least 1         |              | Loop turns for this agent. Per loop, not shared with subagents.         |
| `max_total_tokens`          | yes      | integer, at least 1         |              | Tokens for this agent and its subagent tree. Sent to the provider as the completion cap (`max_tokens`) only while 16,384 or fewer remain; above that the provider's default output limit applies and the budget is enforced on each response. |
| `max_output_tokens`         | no       | integer, at least 1         | none         | Tokens the model may generate in one response. Below `window_tokens` when a [`context_budget`](middleware.md#context-fitting) applies. |
| `max_tool_calls`            | yes      | integer                     |              | Tool calls across the tree. Must be at least 1 with tools or `output_schema` (`Respond` counts). |
| `max_subagent_depth`        | yes      | integer                     |              | Delegation levels left below this agent. A `subagent.*` call is allowed while it is at least 1. |
| `allow_mutations`           | yes      | boolean                     |              | Permits tools with the mutation effect.                                 |
| `allow_network`             | yes      | boolean                     |              | Permits tools with the network effect.                                  |
| `max_parse_retries`         | no       | integer, 0 to 10            | `0`          | Malformed tool arguments fed back to the model in one agent run. The next one fails the call. A subagent has its own allowance. |
| `on_tool_denied`            | no       | `"fail"` or `"feedback"`    | `"fail"`     | A tool refusing a call (path outside `roots`, symlink, invalid path, blocked address or domain). `feedback` returns the denial as the tool result and the loop goes on; the `tool_denied` event has `terminal: false`. `no_roots`, `sandbox_unavailable` and `subagent_root_escape` always fail. |
| `on_unknown_tool`           | no       | `"fail"` or `"feedback"`    | `"fail"`     | A call to a tool missing from `allowed_tools`. `feedback` answers it with a denial and the loop goes on. Either way the call counts toward `max_tool_calls`. |
| `max_output_corrections`    | no       | integer, 0 to 10, or `null` | `null` (2)   | Corrective turns for an invalid or missing `Respond`. Needs `output_schema`. |
| `on_iteration_limit`        | no       | `"fail"` or `"wrap_up"`     | `"fail"`     | `wrap_up` adds a note to the tool result before the last turn telling the model to answer now. A tool call on the last turn still fails with `iteration_limit_exceeded`. Needs `max_iterations` of 2 or more and no `output_schema`. |
| `max_cost_usd`              | no       | number or `null`            | `null`       | USD cap across the subagent tree. This agent and every agent reachable through `subagent.*` need a `price`. |
| `max_tool_output_bytes`     | no       | integer or `null`           | `null` (256 KiB) | Cap on one tool result entering the conversation, head-truncated with an ellipsis. |
| `allow_context_writes`      | no       | boolean                     | `false`      | Permits `SetState`.                                                     |
| `allowed_domains`           | no       | string[]                    | `[]`         | Host allowlist for `WebFetch` and URLs in the arguments of MCP tools whose server's `effect` includes network. Empty means no restriction. A domain matches itself and its subdomains. |
| `blocked_domains`           | no       | string[]                    | `[]`         | Always wins over `allowed_domains`.                                     |
| `roots`                     | no       | (string or `{ path, mode }`)[] | `[]`      | Directories the file tools are jailed to. A string is an `rw` root; `{ path, mode: "ro" \| "rw" }` sets the mode (both keys required). `roots[0]` must be `rw`. A relative root resolves against orno's working directory. A relative tool path resolves against `roots[0]`, which is also the default search directory and `Bash`'s base. No entry may contain `..`. The deepest root holding a path decides its mode: `Read`, `Grep` and `Glob` work in any root, `Write` and `Edit` need that root to be `rw` (`read_only_root` otherwise), and a sandboxed `Bash` mounts `ro` roots read-only. See [Root modes](tools.md#root-modes). |
| `search`                    | no       | `{ hidden?, respect_ignore? }` | `{ hidden: false, respect_ignore: true }` | How `Grep` and `Glob` walk the roots. `hidden` visits dot files and `respect_ignore` honors `.gitignore` / `.ignore`. Both are optional and set by the author. With ignore rules enabled, the count probes at most 1,024 raw `read_dir` entries across ignored subtrees. After `Grep` truncates its results, the remaining walk for the footer allows up to 100,000 directory opens and entry reads combined. A capped positive count adds `(N+ paths skipped by ignore rules)`. Hitting either walk budget with zero skipped matches adds `(ignored-path count incomplete)`. Exact zero omits the footer. See [`Grep`](tools.md#grep). |
| `bash_env`                  | no       | `{ set?, pass? }`           | none         | Environment for the `Bash` child: `set` maps names to a string or secret (a literal is redacted when its name or value looks like a credential, and a credential-shaped name holding a literal warns), `pass` lists names copied from orno's environment. Names must be non-empty without `=` or NUL; `LD_*` and `DYLD_*` are rejected; `PATH` in `set` needs a `sandbox`. `Bash` applies it as described in [tools](tools.md#bash); `set` wins over `pass`. |
| `max_message_history_bytes` | no       | integer or `null`           | 4194304      | Soft cap on conversation size. Oldest whole turns are removed, but the newest turn is always kept. `null` disables it. |
| `on_history_overflow`       | no       | `"truncate"` or `"summarize"` | `"truncate"` | `summarize` has the agent's model summarize removed turns (charged to the token budget). Needs a non-null `max_message_history_bytes`. |
| `unconfined_shell`          | no       | boolean                     | `false`      | Accepts `Bash` next to `roots` or `allowed_domains`, which a shell escapes. |
| `sandbox`                   | no       | [sandbox](#sandbox)         | none         | Runs `Bash` under bubblewrap. Needs `Bash` in `allowed_tools`.          |

`Bash` with `roots` or `allowed_domains` is rejected unless `unconfined_shell: true`, or a `sandbox` covers it: every `rw` path absolute and inside a root, and `network: false` when `allowed_domains` is set. With any `ro` root, `Bash` always needs a `sandbox` whose `rw` paths are absolute, inside an `rw` root and clear of every `ro` root (neither equal to, under, nor containing one); `unconfined_shell` does not waive this. Each `Bash` call also refuses an `rw` path that resolves inside an `ro` root or reaches one through a symlink, and a symlinked `rw` path that resolves outside every `rw` root.

Two warnings print to stderr and do not fail validation: domain lists with `allow_network: false`, and MCP tools next to `roots` or `allowed_domains` (MCP servers run outside those limits).

#### output_schema

A JSON Schema whose root has `"type": "object"`. The agent finishes by calling a synthetic `Respond` tool whose parameters are the schema, and the validated value comes back as `result.json`. An invalid `Respond` call or a plain-text finish gets corrective feedback, twice at most unless `max_output_corrections` says otherwise. The next failure ends the call with `output_schema_violation`. The last iteration and the last tool call are kept for `Respond`: on them any other tool call is answered with "not run" and is not charged, and the tool result before that turn tells the model so. An agent that explores too long still answers instead of failing with `budget_exceeded`. In a subagent tree every agent with an `output_schema` holds its call back on each limit it shares with its ancestors: a child's calls stop while the parent still needs its own, a subagent call whose child has a schema runs only when one more call is free for the child's `Respond`, and a child without a schema is told to reply with what it has. Orno sends no `tool_choice`. Anthropic returns 400 for a forced one (`{"type":"any"}` or `{"type":"tool"}`) under manual extended thinking, and on Claude Opus 5.5, Sonnet 5.5 and the Fable and Mythos 5.x models whatever the thinking setting ([Define tools](https://platform.claude.com/docs/en/agents-and-tools/tool-use/define-tools#forcing-tool-use)). The correction loop (`crates/orno-core/src/agent/output_schema.rs`) drives the model to `Respond`. Remote `$ref`s are not resolved. Validation rejects a schema that does not compile and `max_tool_calls: 0`.

```js
output_schema: {
  type: "object",
  properties: { verdict: { enum: ["ok", "block"] } },
  required: ["verdict"],
},
```

##### Schema helpers

Import `schema` from `orno` to build JSON Schema in JavaScript. Use its result directly as an agent's `output_schema`.

```js
import { schema as s } from "orno";

const output_schema = s.object({
  verdict: s.enum(["ok", "block"]),
  findings: s.array(s.string()),
  summary: s.optional({ type: "string", maxLength: 500 }),
});
```

| Helper | Description |
| ------ | ----------- |
| `s.object(fields)` | Builds an object schema. All fields are required by default, and extra properties are rejected. |
| `s.optional(field)` | Lets a field be omitted from an object. When the field is present, its value must match its schema. |
| `s.array(items)` | Applies the item schema to every element of an array. |
| `s.enum(values)` | Accepts one of the listed strings. Supply at least one value, with no duplicates. |
| `s.string()`, `s.number()`, `s.integer()`, `s.boolean()`, `s.null()` | Build schemas for the corresponding JSON types. |

Object fields and array items can also use raw JSON Schema fragments. `orno plan` prints the resulting schema, and `Respond` uses it for the same runtime validation as any `output_schema`. In the editor declarations, the validated `result.json` has type `unknown`.

##### JSON Schema

Orno compiles and validates `output_schema` with the `jsonschema` crate, pinned to 0.64.1 with default features off (`Cargo.toml`, `crates/orno-core/src/agent/output_schema.rs`).

- A schema without `$schema` is Draft 2020-12. A `$schema` naming Draft 4, 6, 7 or 2019-09 selects that draft.
- `format` is an annotation and is not enforced.
- `$ref` resolves inside the schema only. Orno never fetches a remote `$ref`: the crate's retrieval features are off.
- The root of an `output_schema` must have `"type": "object"`.
- Orno forwards the schema to the provider unchanged (`OutputSchema::tool` clones it into the `Respond` tool). It does not rewrite keywords for a provider's subset.

Orno does not send `strict: true`, so no provider-side schema subset applies to these tools. If you move the same schema to a strict-tools or structured-outputs setup, check it against [Anthropic's limits](https://platform.claude.com/docs/en/build-with-claude/structured-outputs#json-schema-limitations): `oneOf`, `not`, recursive or external `$ref`s and numeric or length bounds are unsupported there, and every object needs `additionalProperties: false`.

#### base_url and headers

`base_url` replaces the provider's endpoint (and `OLLAMA_HOST` for `ollama`). It follows the MCP http rule: `https`, or `http` to a loopback host, and a literal blocked IP (private, link-local, metadata) is rejected, as are credentials in the url (`user:pass@`). With it set, the vendor API key becomes optional, so auth can come from `headers`. A header named like the provider's auth header (`Authorization`, `x-api-key`) replaces the one built from the key. Header names must be valid HTTP names, values valid header text. Error messages never quote the url or a value.

### mcp_servers

`mcp_servers.<name>` is spawned (or connected) before `run()` starts and shut down after it, when some agent lists it in `allowed_tools` as `mcp.<name>.<tool>` or `mcp.<name>.*`. A server no agent lists is never started, and `orno validate` warns about it. `transport` selects the shape.

| Field               | `stdio`  | `http`   | Type                        | Meaning                                              |
| ------------------- | -------- | -------- | --------------------------- | ---------------------------------------------------- |
| `transport`         | required | required | `"stdio"` or `"http"`       |                                                      |
| `command`           | required |          | string[]                    | argv, not passed through a shell. Must be non-empty. |
| `env`               | optional |          | map of name to string or secret | Child environment. The child gets `PATH` plus this, nothing else. |
| `url`               |          | required | string                      | `https`, or `http` to loopback. A literal blocked IP and `user:pass@` are rejected. |
| `headers`           |          | optional | map of name to string or secret |                                                  |
| `auth`              |          | optional | `{ kind: "bearer", token }`, `{ kind: "basic", user, password }`, an [OAuth kind](#oauth-auth-kinds) or `{ kind: "none" }` | Can't be combined with an `Authorization` entry in `headers`. |
| `call_timeout_secs` | optional | optional | integer, at least 1         | Per `tools/call` timeout. Default `mcp_defaults.call_timeout_secs`, else 30. |
| `startup_timeout_secs` | optional | optional | integer, at least 1      | Bound on the whole startup: spawn or connect, handshake and `tools/list`. Default 30. Never longer than what is left of `budget.timeout_secs`. |
| `effect`            | optional | optional | `"read_only"`, `"network"`, `"mutations"` or `"mutations_and_network"` | Side effects of the server's tools, checked against `allow_mutations` and `allow_network`. MCP tool annotations are not read. Default `"mutations_and_network"`. |

#### OAuth auth kinds

Both kinds use the OAuth client-credentials grant. orno discovers the token endpoint from the server's metadata, fetches a token at startup and renews it before it expires. A server without OAuth metadata fails the startup.

| Field         | `oauth_client_secret` | `oauth_private_key_jwt` | Type                  | Meaning                                                   |
| ------------- | --------------------- | ----------------------- | --------------------- | --------------------------------------------------------- |
| `client_id`   | required              | required                | non-empty string      |                                                           |
| `client_secret` | required            |                         | string or secret      | Sent in the token request body.                           |
| `private_key` |                       | required                | string or secret      | PEM text, RSA or EC. Must match `algorithm`.              |
| `algorithm`   |                       | required                | `"RS256"`, `"RS384"`, `"RS512"`, `"ES256"` or `"ES384"` | Signs the assertion. |
| `audience`    |                       | optional                | non-empty string      | JWT `aud`. Default: the issuer from the server's metadata. |
| `scopes`      | optional              | optional                | string[]              | No entry may be empty or contain whitespace.              |
| `resource`    | optional              | optional                | absolute url, no fragment | Token audience. Default: the server `url`.            |

Server names may not be underscore-prefixes of each other (`a` and `a_b`): wire tool names would be ambiguous. A server that fails to start or handshake, or misses its startup limit, ends the run before `run()` with `run_finished.ok: false` and `error.kind: "mcp_server_failed"`; the `reason` of a timeout names the limit that ran out.

### mcp_defaults

| Field               | Required | Type                | Meaning                                                    |
| ------------------- | -------- | ------------------- | ---------------------------------------------------------- |
| `call_timeout_secs` | no       | integer, at least 1 | `tools/call` timeout for servers that set none; a server's value wins, then this, then 30. |

### commands

`commands.<name>` is a fixed program that `run()` calls with `ctx.cmd.<name>(args)`. It never goes through a shell.

| Field          | Required | Type                            | Meaning                                                          |
| -------------- | -------- | ------------------------------- | ---------------------------------------------------------------- |
| `argv`         | yes      | string[]                        | Program and fixed leading arguments. Non-empty, first element non-empty, no NUL bytes. |
| `env`          | no       | map of name to string or secret | Added to the safe allowlist (`PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL`, `TERM`). Names must be non-empty without `=` or NUL. |
| `timeout_secs` | no       | integer, at least 1             | Default limit per call. A call's own `timeout_secs` wins.        |
| `sandbox`      | no       | [sandbox](#sandbox)             | Runs the command under bubblewrap.                               |
| `tool`         | no       | [command tool](#command-tool)   | Offers the command to agents as `cmd.<name>`; see [`cmd.<name>`](tools.md#cmdname). |

Output is captured per stream up to `--max-node-output-bytes` (default 8 MiB), redacted first.

#### command tool

| Field         | Required | Type                         | Default                   | Meaning                                                 |
| ------------- | -------- | ---------------------------- | ------------------------- | ------------------------------------------------------- |
| `description` | yes      | non-blank string             |                           | What the model reads about the tool. `orno plan` masks credentials in it. |
| `effect`      | no       | `"read_only"`, `"network"`, `"mutations"` or `"mutations_and_network"` | `"mutations_and_network"` | Checked against the calling agent's `allow_mutations` and `allow_network`. `read_only` needs the command's `sandbox` with `network: false` and no `rw` paths. |
| `allow_args`  | no       | boolean                      | `false`                   | Whether the model may append arguments to `argv`.       |

### sandbox

```js
sandbox: { ro: ["."], rw: ["target"], network: false }
```

| Field     | Required | Type     | Meaning                                                                   |
| --------- | -------- | -------- | ------------------------------------------------------------------------- |
| `network` | yes      | boolean  | `true` shares the host network. `false` leaves a loopback-only namespace. |
| `ro`      | no       | string[] | Paths mounted read-only. Default `[]`.                                    |
| `rw`      | no       | string[] | Paths mounted writable. Default `[]`.                                     |

The sandbox is bubblewrap, so Linux only. `/usr`, `/bin`, `/sbin`, `/lib*` and `/etc` are mounted read-only, `/proc`, `/dev` and an empty `/tmp` are provided, and nothing else on the host is visible unless listed. Relative paths resolve against orno's working directory, like `roots`, and must exist. Only `file()` and imports resolve against the pipeline file's directory. Paths may not be empty, contain `..` or NUL, or be `/`.

A sandboxed command starts in orno's working directory, which must lie inside a `ro` or `rw` path (`WorkdirNotMounted` otherwise), and a sandboxed `Bash` starts in its `cwd` or `roots[0]`. Any run with a sandbox refuses to start when `bwrap` is missing or the platform is not Linux. `validate` and `plan` need neither. For an agent, every `rw` path must stay inside `roots`, and clear of every `ro` root, once symlinks are resolved. See [Security](../security.md#bubblewrap-sandbox).

### git

```js
git: { repo: ".", max_worktrees: 4, merge_into: ["orno/*"] },
```

Opt-in access to a git repository. Without the block the script has no `ctx.worktree` and no `ctx.merge`, and nothing in the run touches git. `orno plan` prints the block, so a reviewer sees which branches a run may move before it starts.

| Field           | Required | Type     | Default | Meaning                                                                                       |
| --------------- | -------- | -------- | ------- | --------------------------------------------------------------------------------------------- |
| `repo`          | yes      | string   |         | Directory inside the repository. Relative to orno's working directory, non-empty, not absolute. |
| `max_worktrees` | yes      | integer  |         | Greater than 0. Most `ctx.worktree.create` calls the run may make.                            |
| `merge_into`    | no       | string[] | `[]`    | Globs for the branch names `ctx.merge` may advance. Empty allows no merge.                    |

`*` does not cross `/`. `orno/*` matches `orno/integrate` and does not match `orno/a/b`, so it can never match a worktree's own branch, `orno/<run id>/<name>`. Each pattern must compile as a glob (`git.merge_into[1] `bad/[x` is not a valid glob: ...`).

Validation also rejects an agent or a command named `worktree` or `merge`, because `ctx.worktree` and `ctx.merge` take those names and their node ids (`worktree#1`, `merge#1`) would collide: `` `merge` names `ctx.merge` once `git` is declared; rename the agent or command``. Without a `git` block both names stay free.

`validate` and `plan` do not look at the repository, so they work anywhere. `orno run` checks that `repo` lies inside a git work tree (a `.git` entry in it or a parent) before the first event. When it does not, the run stops with `error: the run needs a git repository it cannot find: ... git.repo `.` is not inside a git work tree`, exits `1` and leaves stdout empty. The `git` binary must be on `PATH`.

## RunCtx

Orno calls `run(ctx)` once after `plan()` and waits for its result. The function can return a value directly or return a promise. The generated TypeScript declarations name the context type `RunContext`.

Orno serializes the result with `JSON.stringify()` and puts the redacted value in `run_finished.output`. Returning `undefined` or `null` omits `output`. Return plain JSON data to preserve its shape. For example, serialization drops function-valued object properties and fails on cycles or `BigInt` values. Returning a top-level function or symbol also produces `invalid_output`. A throw or a rejected promise fails the run.

| Field        | Type                | Value                                                             |
| ------------ | ------------------- | ----------------------------------------------------------------- |
| `ctx.env`    | `Record<string, string>` | The declared `env` values.                                   |
| `ctx.run.id` | `string`            | The real run id (`run_` plus a 26-character ULID), the one on every event. |
| `ctx.agent`  | object of functions | One per declared agent.                                           |
| `ctx.cmd`    | object of functions | One per declared command.                                         |
| `ctx.worktree` | `{ create }`      | [Worktrees](#worktrees). Present only when `plan()` declares [`git`](#git). |
| `ctx.merge`  | function            | [Merge queue](#merge-queue). Present only when `plan()` declares `git`. |

Calling an undeclared name rejects with a `TypeError` that lists the declared names (`unknown agent `x`; declared: a, b`). Bad arguments reject with a `TypeError` too. Neither starts a node or counts against the budget.

### Call metadata

Agent, command, worktree and merge calls accept optional `phase` and `label` strings. A phase groups related calls, including calls that run concurrently. A label identifies the work item.

```js
const reply = await ctx.agent.triage("Review this file.", {
  input: { path },
  phase: "Review",
  label: path,
});
```

Orno redacts and bounds these strings before attaching them to lifecycle events and recorded calls. `--progress` shows them on stderr. `phase` and `label` have no effect on request hashes. Offline replay uses the recorded metadata, and a resumed script uses the metadata it declares on each call.

### Agent calls

```js
const r = await ctx.agent.triage("Review this change.", { input: diff, timeout_secs: 120 });
```

`ctx.agent.<name>(prompt: string, options?)` accepts `input` (any JSON-serializable value), `timeout_secs` (positive integer), [`workspace`](#workspace), `history` (an array of chat messages, see [Multi-turn calls](#multi-turn-calls)), and [call metadata](#call-metadata). Unknown options reject with a `TypeError`.

`prompt` is the first user message, or the one after `history`. `input` is serialized and appended inside a [fence](#fence), so data you did not write is marked as data. Everything else you author reaches the model as written, and `{{ ... }}` is not a template.

An agent that is only used as a subagent can still be called directly. The `timeout_secs` limit cancels the loop and fails the call with `timed_out`.

#### AgentResult

| Field           | Type                       | Meaning                                                         |
| --------------- | -------------------------- | --------------------------------------------------------------- |
| `text`          | string                     | The final answer.                                               |
| `json`          | any, optional              | The validated answer, present when the agent has `output_schema`. |
| `state`         | `Record<string, unknown>`  | What the agent wrote with `SetState`, or `{}` when nothing.     |
| `usage`         | `{ input_tokens, output_tokens, cost_usd? }` | Across the call and its subagents. `cost_usd` appears when the agent has a `price`. |
| `finish_reason` | string or `null`           | The provider's normalized reason, such as `stop`.               |
| `transcript`    | `ChatMessage[]`, optional  | The messages this call added. Pass it as `history` to continue. Custom executors and older recordings can omit it. |

#### Multi-turn calls

```js
const first = await ctx.agent.chat("Summarize notes.txt.");
if (first.transcript === undefined) throw new Error('Missing first transcript');
const second = await ctx.agent.chat("Now list the open questions.", { history: first.transcript });
if (second.transcript === undefined) throw new Error('Missing second transcript');
const third = await ctx.agent.chat("Which one is most urgent?", {
  history: [...first.transcript, ...second.transcript],
});
```

`history` is the earlier conversation the call continues. Each message is one of:

| Message       | Shape                                                                                                          |
| ------------- | -------------------------------------------------------------------------------------------------------------- |
| user          | `{ role: "user", content: string }`                                                                            |
| assistant     | `{ role: "assistant", content: string, raw?: RawBlock[] }`                                                     |
| tool calls    | `{ role: "tool_calls", calls: [{ call_id, fn_name, fn_arguments }], reasoning?: unknown[], raw?: RawBlock[] }` |
| tool result   | `{ role: "tool_result", call_id: string, content: string }`                                                    |

`raw` holds `{ provider, model, data }` blocks Orno does not model, such as Anthropic's `server_tool_use`. Orno keeps them and sends them back unchanged, only to the same provider.

The new prompt follows the history. `prompt` may be `""` only when the history is not empty. A `history` that is not an array, or holds a message with an unknown role, rejects with a `TypeError`. Orno parses every message and fails the call with `executor_error` when one is malformed, naming `history` or `history[i]` but not the message content. An absent history is an empty one. A `null` history rejects with a `TypeError` in a pipeline script, because the script prelude accepts only `undefined` or an array. Below the script layer, a `null` payload counts as empty. When the history ends with a `tool_calls` turn whose calls have no results, Orno closes each open call with an `interrupted` tool result.

`transcript` holds what the call added, in order: those `interrupted` results first when there are any, then the prompt as a user message when it is not empty, then the assistant and tool messages of the loop. `[...history, ...r.transcript]` is therefore the whole conversation so far.

`history` is part of the call's payload, so it counts toward the [request hash](#recording-replay-and-resume): a call whose history changed no longer matches its recorded entry, so `orno replay` ends with `replay_miss` and `--resume` runs it live. Calls without `history` hash as before.

### Command calls

```js
const t = await ctx.cmd.tests(["--quiet"], { stdin: "", env: { CI: "1" }, timeout_secs: 300 });
if (!t.ok) throw new Error(t.stderr);
```

`ctx.cmd.<name>(args?: string[], options?)` runs the declared `argv` followed by `args`. Options include `stdin` (a string, with stdin connected to the null device when omitted), `env` (string values overlaid on the command's own `env`), `timeout_secs` (overrides the command timeout), [`workspace`](#workspace), and [call metadata](#call-metadata). Pass `[]` as the first argument when supplying options without extra arguments.

A command that exits non-zero, is killed, or times out still resolves. Its node ID appears in `run_finished.failed_nodes`. The script decides whether that should fail the run by checking `ok` and throwing. Host failures such as a spawn error or a sandbox that cannot start reject the promise.

#### CmdResult

| Field       | Type            | Meaning                                                             |
| ----------- | --------------- | ------------------------------------------------------------------- |
| `ok`        | boolean         | Exit status 0 and no timeout.                                       |
| `exit_code` | number or `null`| `null` after a signal or a timeout.                                 |
| `signal`    | number or `null`| The signal that killed the process, on Unix.                        |
| `timed_out` | boolean         |                                                                     |
| `stdout`    | string          | Captured, redacted, capped per stream.                              |
| `stderr`    | string          |                                                                     |

The default capture limit is 8 MiB per stream. `--max-node-output-bytes` changes it. Orno keeps the captured prefix and emits `node_output_truncated` when it discards excess bytes, so a command can have `ok: true` with incomplete output.

### Worktrees

```js
const [parser, lexer] = await Promise.all([
  ctx.worktree.create({ name: "parser" }),
  ctx.worktree.create({ name: "lexer", base: "main" }),
]);
// parser = { name: "parser", path: "/repo/.git/orno-worktrees/run_.../parser",
//            branch: "orno/run_.../parser", base: "HEAD", base_sha: "9c88ccc..." }
```

`ctx.worktree.create({ name, base? })` gives the script its own checkout of `git.repo` on a new branch, so parallel writers do not step on each other or on your checkout. It exists only with a [`git`](#git) block and accepts [call metadata](#call-metadata).

| Option | Type   | Default  | Meaning                                                                                      |
| ------ | ------ | -------- | -------------------------------------------------------------------------------------------- |
| `name` | string | required | One path component: letters, digits, `.`, `_` and `-`, not starting with `-` or `.`. Unique within the run. |
| `base` | string | `"HEAD"` | Any revision git resolves to a commit, resolved in `git.repo`. It must not start with `-`.   |

The result is a plain object, a `Worktree`:

| Field      | Type   | Meaning                                                                      |
| ---------- | ------ | ---------------------------------------------------------------------------- |
| `name`     | string | As passed.                                                                   |
| `path`     | string | Absolute: `<git directory>/orno-worktrees/<run id>/<name>`.                  |
| `branch`   | string | `orno/<run id>/<name>`, created at `base_sha`.                               |
| `base`     | string | As passed, or `HEAD`.                                                        |
| `base_sha` | string | The commit `base` resolved to at the call, so moving `base` later changes nothing. |

The worktree lives inside the git directory, so it never shows in `git status` or in tools that walk your file tree. Hand the object itself to [`workspace`](#workspace) and [`ctx.merge`](#merge-queue). orno checks it against what this run created: a copy with another `path`, or one whose directory is gone, is refused.

Every `create` call counts against `git.max_worktrees`, one that fails included. Going over the limit stops the call before it starts and ends the run with `budget_exceeded` (`worktrees`). Git takes a lock while it adds a worktree, so concurrent creates run one at a time. A bad name, a duplicate name or a `base` git cannot resolve rejects with `executor_error`, for example `` invalid worktree name `.x`: it must not start with `.` ``.

#### Cleanup

When the run succeeds (`run_finished.ok: true`), orno removes every worktree the run created, and its branch, unless removing it would lose work:

- The worktree has uncommitted changes.
- Its managed branch or actual `HEAD` has commits that no branch, tag, or remote-tracking branch outside the workspace contains. This includes work on a local branch or detached `HEAD`.

Those stay on disk with their branches. After a failed run, or one stopped by SIGINT or SIGTERM, all of its worktrees stay, merge staging included. Either way `run_finished.kept_worktrees` lists the paths that stayed. orno never prunes them later. To drop one, run `git worktree remove --force <path>` and `git branch -D <branch>` yourself. A removal that fails keeps the worktree and logs a warning.

Keeping the worktrees of a failed run lets you read what the agents did, and lets `--resume` go on in them: a resumed run reuses the run id, hence the same directories.

### workspace

```js
const r = await ctx.agent.coder("Fix the parser.", { workspace: parser });
const t = await ctx.cmd.tests([], { workspace: parser });
```

`workspace` takes a `Worktree` that `ctx.worktree.create` returned in this run and binds the call to it. Anything else is a `TypeError`, and a worktree that is not this run's rejects with `executor_error`. Several calls may share one worktree, in sequence or in parallel.

| Call            | What changes                                                                                                   |
| --------------- | -------------------------------------------------------------------------------------------------------------- |
| `ctx.agent.*`   | The worktree replaces `policy.roots[0]` for this call. Other roots stay. An agent with no roots gets the worktree as its only root. Relative file-tool paths, `Grep`, `Glob` and `Bash` all start there, and so do `cmd.<name>` tools, including those of every subagent the call delegates to. |
| `ctx.cmd.*`     | The child starts in the worktree. Without `workspace` it starts in orno's working directory.                    |

With a `sandbox`, the worktree root is mounted read-only if the sandbox has no `rw` mounts, and writable otherwise. Mounts under the directory the call would otherwise work in move to the same relative path in the worktree, so the call cannot write your checkout through them. For an agent that directory is the old `roots[0]`, and for a command it is orno's working directory. A mount the worktree lacks is dropped, because bubblewrap refuses a missing path. That is how an untracked `target/` disappears from the sandbox. Mounts outside that directory stay as they were.

`Bash` starts in `roots[0]` when the call has no `cwd`, for every agent with roots, bound or not. Before 2.1.0 an unsandboxed `Bash` started in orno's working directory, so a pipeline that ran `Bash` from a root other than that directory now starts somewhere else. With no roots it still starts there.

### Merge queue

```js
const res = await ctx.merge({
  into: "orno/integrate",
  branches: [parser, lexer],
  verify: "tests",
  message: "Land the parser and lexer fixes",
});
// { into: "orno/integrate", head_sha: "78a674d...", results: [
//   { name: "parser", status: "merged", sha: "9c88ccc..." },
//   { name: "lexer", status: "conflict", stderr_tail: "CONFLICT (content): ..." } ] }
```

`ctx.merge(options)` folds worktree commits into one named branch, one at a time, in the order given. It exists only with a [`git`](#git) block and accepts [call metadata](#call-metadata).

| Option     | Type         | Default                | Meaning                                                                                  |
| ---------- | ------------ | ---------------------- | ---------------------------------------------------------------------------------------- |
| `into`     | string       | required               | Branch to advance, without `refs/heads/`. Must match a `git.merge_into` glob and be a name git accepts. |
| `branches` | `Worktree[]` | required               | At least one, each from this run, none twice.                                            |
| `verify`   | string       | none                   | The name of a command declared under `commands`. See [verify](#verify).                  |
| `message`  | string       | `orno: merge <name>`   | Message of every merge commit.                                                           |

Unknown options and a wrong type are a `TypeError`.

#### Result

| Field      | Type     | Meaning                                                                       |
| ---------- | -------- | ----------------------------------------------------------------------------- |
| `into`     | string   | As passed.                                                                    |
| `head_sha` | string   | The last published tip. With no publication, this is the original target tip or the first worktree's `base_sha` if the target was absent. |
| `results`  | object[] | One per branch, in queue order.                                               |

Each entry is `{ name, status, sha?, stderr_tail? }`:

| `status`        | Meaning                                                                                          | Fields        |
| --------------- | ------------------------------------------------------------------------------------------------ | ------------- |
| `merged`        | The branch is in `into`. `sha` is the head of `into` after it. A branch with nothing new also reads `merged`. | `sha`         |
| `conflict`      | Git could not combine the branch with `into`. The merge is aborted and `into` is unchanged.      | `stderr_tail` |
| `verify_failed` | The verify command failed on the merge. `into` stays unchanged, including when it is absent.    | `stderr_tail` |

`stderr_tail` is git's output for a conflict and the verify command's stderr for a failed verify, redacted and bounded like a command's. A `conflict` or `verify_failed` does not stop the queue, so the next branch is tried on top of what has landed. Even then the call resolves and its node finishes `ok: true`: the script decides what a non-`merged` status means.

#### How it works

1. orno checks the target and the queue. Merges into the same branch run in order. Merges into different branches can run in parallel.
2. Each source worktree's actual `HEAD` must contain its recorded `base_sha` in its history. Git also needs `user.name` and `user.email` before it can commit. When a source has pending changes, orno checks that Git supports the prepared reference-transaction hook before creating or rewinding the staging worktree. If Git lacks the hook, commit the pending changes manually or upgrade Git. Clean source worktrees can merge without the hook.
3. orno uses a detached staging worktree at `<git directory>/orno-worktrees/<run id>/.merge-<hash>`, with a 32-digit hexadecimal suffix. It starts at the target tip or, if the target is absent, at the first worktree's `base_sha`. Later merges into the same target reuse the staging worktree.
4. orno commits pending source files as `orno: <name>` on the worktree's current branch or detached `HEAD`, using your Git identity and signing settings. It checks the source commit and checkout identity while Git holds the ref locks and checks the resulting commit and checkout again before merging.
5. orno merges each prepared commit with `git merge --no-ff` in staging, aborts conflicts, and runs the optional verify command after each merge. The first successful merge creates an absent target. Each publication checks that the target still has the expected tip or is still absent. A failed or interrupted verification leaves the target unchanged, and the next branch in a continuing queue starts at the last successful tip or the original staging base.

orno never moves your checkout, your `HEAD` or its index. It refuses an `into` that is checked out in any worktree, yours included (`` merge target `main` is checked out at `...`; orno never moves a checked-out branch ``). Land on a branch of your own, such as `orno/integrate-<run id>`, and merge or push it yourself. orno never pushes.

An agent can write anything in its worktree, so orno's own git commands disable repository hooks and fsmonitor and avoid looking inside embedded repositories (`diff.ignoreSubmodules=dirty`). An automatic source commit uses only orno's temporary guard hook. Git runs with a cleared environment, and orno names the worktree's git directory from the repository's own records. Commands you declare and tools an agent calls use their usual Git configuration.

An error ends the call. Branches already merged stay in `into`. The errors a script can catch are `OrnoError`s of kind `executor_error`, and `e.message` says which:

| Cause                                                | Message starts with                                                           |
| ---------------------------------------------------- | ----------------------------------------------------------------------------- |
| `into` matches no `merge_into` glob                  | `` merge target `x` matches no `git.merge_into` glob ``                       |
| `into` is empty, starts with `-`, or is no valid ref | `` invalid merge target `x`: ``                                               |
| `into` is checked out somewhere                      | `` merge target `x` is checked out at ``                                      |
| A worktree is queued twice                           | `` worktree `x` is queued twice ``                                            |
| A worktree is not this run's, or is gone             | `` workspace `x` ``                                                           |
| A worktree's actual HEAD lacks its recorded base     | `` `<base>` is not a commit the branch of worktree `x` was made from ``          |
| A source checkout changes during preparation        | `` source checkout for worktree `x` changed ``                                 |
| Git lacks the prepared hook for an automatic commit | `` cannot guard an automatic source commit for worktree `x` ``                |
| The source commit succeeds but Git cannot install its staged index | `` source commit `<sha>` was published for worktree `x`, but its index was not installed `` |
| `verify` names no declared command                   | `` the spec declares no command named `x` ``                                  |
| No git identity                                      | `git has no identity to commit with`                                          |
| Git itself fails                                     | `` `git <args>` failed (<status>): <stderr> ``                                |

Each of these is a failed node, so its id (`merge#1`) lands in `failed_nodes` even when the script catches it. An empty `branches` array is a `TypeError` instead.

#### verify

`verify` runs the command's declared `argv`, with no extra arguments, after each merge. Its working directory is the staging worktree, which holds the merged tree. Exit status 0 passes. A non-zero exit, a signal, a timeout or a command that cannot start fails that branch with `verify_failed`, and `into` stays where it was. Whatever verify changes in the tree, tracked files included, is reset before the next merge.

- The command's `env` and `timeout_secs` apply. With a `sandbox`, its mounts move into the staging worktree as for a bound command.
- The verify run is not a call: it gets no node id, no `node_started` or `node_finished`, takes no `--max-parallel` slot and does not count against `max_cmd_calls`. Its outcome is the `merge_step` event.
- Afterwards orno removes the untracked files it left (`git clean -fd`), so one branch's build output cannot make the next look good. Ignored files stay, which keeps incremental builds warm.

### OrnoError

When an agent call fails, or a command call fails at the orno level, it rejects with an `OrnoError`: `name === "OrnoError"`, `message` says what happened, and `kind` plus the fields of the matching [node failure](events.md#nodefailure) are copied onto it. `node_id` names the call that rejected (`triage#2`), so the results of `Promise.allSettled` map back to their nodes in the event stream. The class is not exported, so test `e.kind`.

| `kind`                     | Extra fields                                     |
| -------------------------- | ------------------------------------------------ |
| `executor_error`           | `error`: the error chain, including LLM and MCP failures |
| `iteration_limit_exceeded` | `max_iterations`                                 |
| `budget_exceeded`          | `budget_kind`: `tokens`, `tool_calls` or `cost`  |
| `tool_denied`              | `tool_name`, `reason`, `reason_code` (see [codes](events.md#tool_denied)) |
| `output_schema_violation`  | `errors`                                         |
| `timed_out`                | `limit_secs`, `stderr_tail` (commands)           |
| `no_executor_registered`   | `node_kind`                                      |
| `node_payload_failure`    | `exit_code`, `signal`, `stderr_tail`: an event kind. A command resolves instead of rejecting |
| `cancelled`                | `reason`: an event kind. A call aborted at run end is never answered |

```js
try {
  await ctx.agent.triage(prompt);
} catch (e) {
  if (e.kind !== "iteration_limit_exceeded") throw e;
}
```

`ctx.worktree.create` and `ctx.merge` reject the same way, with `executor_error`: see [Worktrees](#worktrees) and [Merge queue](#merge-queue). A bad argument to either is a `TypeError`.

A run-level breach (`agent_calls`, `cmd_calls`, `worktrees`, `wall_clock`, or a call that crosses the run's token or cost cap) is not catchable: the script is never answered.

### Concurrency and call ids

Calling `ctx.agent`, `ctx.cmd`, `ctx.worktree.create` or `ctx.merge` submits work immediately. For example, `Promise.all([ctx.agent.a(x), ctx.agent.b(y)])` submits both calls in array order and returns results in that order, even if `b` finishes first. At most `--max-parallel` host calls run at once (default 4). Remaining live calls queue in submission order. This cap is independent of the total call budget.

Each node gets an ID of the form `<name>#<n>` in submission order, starting at 1 for each name. Agents and commands with the same name share a counter. Worktree and merge calls use `worktree#<n>` and `merge#<n>`. A follow-up call issued after an `await` inside a concurrent task can receive a different ID when another task finishes first.

`Promise.all` rejects on the first rejected promise. Use `Promise.allSettled` when the script needs all outcomes before deciding how to finish. A non-zero command still appears as a fulfilled promise with `ok: false`.

### Run budget

| Limit              | What happens on a breach                                                               |
| ------------------ | -------------------------------------------------------------------------------------- |
| `max_agent_calls`  | The call that would exceed it never starts, and the run fails with `budget_exceeded` (`agent_calls`). |
| `max_cmd_calls`    | Same, `cmd_calls`. A `verify` command does not count.                                  |
| `git.max_worktrees` | Same, `worktrees`, for `ctx.worktree.create`. A call that fails still counts. `ctx.merge` has no budget of its own: `merge_into` bounds what it may move and `timeout_secs` how long. |
| `max_total_tokens` | Counted across every call, subagents included. The call that crosses it ends with `budget_exceeded` (`tokens`). The run then fails with the same kind and the script is not answered. |
| `max_cost_usd`     | Same, `cost`.                                                                          |
| `timeout_secs`     | `wall_clock`. The clock starts before MCP servers start. A script stuck in `while (true) {}` is interrupted at the deadline. |

Calls in flight are aborted and finish `ok: false` with `cancelled`. The same happens when `run()` throws or returns while calls are running.

## orno module

```js
import { file, secret, fence } from "orno";
```

| Export            | Returns  | Description                                                                                        |
| ----------------- | -------- | -------------------------------------------------------------------------------------------------- |
| `file(path)`      | string   | UTF-8 text of a file. At most 4 MiB, a regular file. The path is relative to the pipeline file's directory. |
| `file.json(path)` | any      | The file parsed as JSON. A parse error is rethrown as `file.json("path"): ...`.                    |
| `secret(name)`    | handle   | See [secrets](#secrets).                                                                           |
| `fence(text)`     | string   | See below.                                                                                         |
| `schema`          | object   | [Helpers for building JSON Schema](#schema-helpers).                                                |

Both file helpers work at module load, in `plan()` and in `run()`. They resolve relative to the entry script's directory, even when called in an imported module. Absolute paths and paths that resolve outside that directory throw. For example, `./prompts/../settings.json` works if its canonical path stays inside the directory.

### Prompts in files

orno has no template engine. To keep a long prompt out of the script, put it in a Markdown file next to the pipeline, mark the gaps with `${name}`, and fill them in JS. `prompts/task.md`:

```markdown
Review PR #${PR_NUMBER} against ${BASE_REF}.
Collect the lenses' findings and answer through `Respond`.
```

`pipeline.js`:

```js
import { file } from "orno";

function prompt(path, vars = {}) {
  return file(path)
    .trimEnd()
    .replace(/\$\{(\w+)\}/g, (_, name) => {
      if (!(name in vars)) throw new Error(`${path}: no value for \${${name}}`);
      return String(vars[name]);
    });
}

export async function run(ctx) {
  const { PR_NUMBER, BASE_REF } = ctx.env;
  const review = await ctx.agent.pr_reviewer(prompt("prompts/task.md", { PR_NUMBER, BASE_REF }));
  // ...
}
```

The `${name}` syntax matches the template literals it replaces, so a prompt moves between the script and a file unchanged. A name with no value throws, so a typo fails the run instead of sending `undefined`. Values are inserted once and not scanned again, so a diff or rubric that contains `${...}` stays as written. Call `prompt()` in `plan()` for system prompts and in `run()` for per-call prompts. `examples/pr-review`, `flaky-test-triage`, `release-notes`, `commit-digest` and `self-review` all do it this way.

The recording hashes the entry script. Replay loads its helpers and prompt files from disk again. Keep those files at their recorded revisions to reproduce the run. If an edited prompt changes a request and no recorded entry matches it, replay ends with `replay_miss`.

### fence

`fence(text)` returns the text between `<untrusted-NONCE>` and `</untrusted-NONCE>` lines. The nonce is 16 hex digits drawn from the same seeded generator as `Math.random()`. Pair the delimiters with prompt instructions that identify the enclosed text as data. `ctx.agent.<name>(prompt, { input })` serializes and fences `input` automatically.

Delimiters from `fence()` are part of the request hash, but the fence that `input` adds is not. When concurrent tasks create prompts after an `await`, their completion order can change which nonce each prompt gets. For a recorded multi-stage fan-out, allocate fences in stable input order before starting the tasks. See the [staged review example](../../examples/staged-review/README.md) for this pattern with data that only a later stage can fill in.

## Determinism and VM limits

Script behavior depends on its declared inputs, local modules and data files, and the results of host calls. The VM supplies a fixed clock and a seeded random sequence.

| Aspect          | Behavior                                                                                         |
| --------------- | ------------------------------------------------------------------------------------------------ |
| Missing globals | No `fetch`, `setTimeout`, `setInterval`, `process`, `require` or filesystem. Use `ctx.cmd` for I/O. |
| `Date`          | `Date.now()`, `Date()` and `new Date()` return a fixed instant: the epoch in `plan()`, the run's start time in `run()`. Dates built from arguments work normally. Local-time methods (including `Date()` and `getHours()`) still use the host's time zone; use UTC methods (`toISOString()`, `getUTC*()`) for cross-timezone replay determinism. |
| `performance`   | Reads the same fixed instant: `performance.timeOrigin` is the fixed timestamp and `performance.now()` is always 0, so it can't measure elapsed time. |
| `Math.random`   | A seeded generator: a constant in `plan()`, derived from the run id in `run()`.                  |
| `console.*`     | `log`, `info`, `warn`, `error`, `debug` go to the stderr tracing stream with a `js.level` field. Never stdout. |
| Heap            | 64 MiB. Exceeding it ends the run with `memory_limit`. In `plan()` it is a load error.           |
| Stack           | 1 MiB.                                                                                           |
| Deadlines       | Module load: 5 s. `plan()`: 5 s. `run()`: `budget.timeout_secs`. A script cannot catch these.    |
| `file()`        | 4 MiB per file.                                                                                  |

## Recording, replay and resume

`orno run x.js --record run.ndjson` writes one NDJSON line per finished call, as it ends, so a killed run leaves a usable file. It creates the file with mode 0600 and fails if it exists. The Python (`orno.run(..., record=..., replay=..., resume=...)`) and Node.js (`run(..., { record, replay, resume })`) SDKs share the same format and playback rules. Header fields are the format version (`2`), the host that made the recording (`cli`, `python`, or `node`), the plan's `workflow` when it declares one, the script path and its BLAKE3 hash (for `cli` recordings), the run id, the clock `Date` read, the declared `env`, and the policy digest. Per call, a line holds the node id, a request hash, how the promise settled, the tokens and cost charged, the failure, and every event the call emitted. MCP lifecycle events go in as run-level lines.

This build reads only format 2. A recording from an earlier build is refused with `it is version 1; record the run again with this build`, so record it again.

`workflow` names the pipeline independently of the host that runs it: 1 to 128 characters of `A-Z a-z 0-9 . _ : / -`. Validation rejects any other value without echoing it. `--record` refuses before any effect when privacy rules or secret redaction would change the name: `the plan's workflow name is not safe to store in a recording`. Both replay and resume compare the recording's workflow and host with the plan, and refuse with `TapeError::Identity` when:

- both name a workflow and the names differ: `the recording's workflow differs from the plan's`.
- only one side names one: `workflow identity must match: only the recording names a workflow` (or `only the plan names a workflow`).
- neither names one and the hosts differ: `cross-host playback needs the same plan workflow on both sides`.

The refusal never shows the names. A recording made by an SDK host names no script, so `orno replay` needs `--script` for it.

The request hash covers the call's payload (an agent call's `history` included) and the agent or command entry from `plan()` (secrets as handles), including model, effort, system prompt and argv where applicable. Parent agent calls also hash the declarations of all reachable subagents.

An agent call's `input` enters the hash by value: the prompt without the fence, plus the input as parsed JSON, with whole-number floats such as `2.0` counted as integers. Normally the hash leaves out the random fence tag, so the call still matches when concurrent calls draw their fence nonces in another order. With privacy middleware on, the hash uses the admitted prompt and input. If the final privacy check changes the fenced prompt, the hash also includes the redacted prompt with the call's own intact fence delimiters normalized to a fixed tag, while materially changed text (including rules that alter the tag itself) remains in the hash. When `JSON.stringify` of the input differs from its plain data (a `toJSON` method, a replaced `JSON.stringify`), the hash uses the rendered prompt, fence included. A prompt fenced by hand with `fence()` hashes with its delimiters, so it does not match a recording of the same data passed as `input`, and the reverse. Privacy refusals of input or call identity cannot reuse the corresponding live result.

Strict offline replay uses recorded start positions when a configured tape has complete ordering data. At each start it requires the request hash of that recorded call. Resume and tapes without usable ordering data use call blocks. They first look for a reply with the same node ID and request hash. If the ID exists but the hash differs, they look for the earliest unused reply with the same hash. If the ID is missing, strict call-block replay can still use that fallback. Resume runs the missing call and all later calls live. An ID whose recorded reply another call already used is not missing; it takes the earliest unused reply with its hash. If the current ID and hash match an entry without a reply, that is a miss. A reply found under another ID has its events re-stamped with the current call ID.

Strict replay checks the recording's positions before it emits anything. Each call line lists the stream positions of its publications, and each shutdown-phase run event (one published while managed MCP servers stop, before `run_finished`) holds one. Together they must cover every position from `0` to the highest, once each. Otherwise replay fails with `TapeError::Timeline`:

- `position N is missing`: no line holds a position below the highest one.
- `position N is used twice`: two lines claim one position in a recording that holds shutdown events.
- `a shutdown event has no position`.
- `a positioned event is outside the shutdown phase`.

No recording is exempt. A torn last line from a killed run adds no positions, and calls without positions still count against the positions of shutdown events. A killed run's recording therefore replays strictly only up to a contiguous prefix. If a call that started earlier was still running when a later one finished and the run was killed, the recording has a gap: resume it or record it again.

When the positions are complete but some calls lack theirs, one is malformed, or the last line is torn, strict replay still answers every complete call and withholds the shutdown events it cannot place, with a warning on stderr. It publishes recorded shutdown events only when it reaches the recorded end without stopping early. A before-script interruption with unconsumed calls still reports the interruption but withholds shutdown events.

Strict offline replay of an `after_script` interruption that recorded undispatched queued calls requires a provable timeline before binding promises or consuming the queued FIFO:

- **Ordered recordings** must supply strictly increasing, unique, contiguous publication positions starting at `0` for every recorded call, with all call lines preceding the interruption marker, physical call-line order matching terminal publication order, no starts after an unsettled cutoff finishes, and at least one unsettled cutoff witness.
- **Orderless recordings** are accepted only when no call carries order positions, all call lines precede the interruption marker, at most one reply-bearing call physically precedes one or more `unsettled` cutoff lines, and no incompatible result types appear.
- **Ambiguous or incomplete recordings** (such as multi-reply recordings without complete order positions, mixed positions, duplicate or conflicting order data, misplaced markers, or uncorroborated queues) fail closed after `run_started` with a generic `replay_miss` (`node_id: "<run>"`) instead of guessing promise ownership or reordering queued calls. Existing orderless multi-reply recordings with queued calls are therefore refused under strict replay and require a recording with complete publication order.

In this lane, each started call and queued FIFO entry binds at most once by exact protected identity and full request (including preserved identity refusals without live secret tokens). Queued entries are consumed at the FIFO head only after all recorded starts are accounted for, and never dispatch, reply, or charge usage. Unproved or protected identities on a miss are masked with `<run>` or the matched synthetic refusal ID.

For record and resume, Orno checks declared environment values as supplied. If existing secret redaction or active privacy rules would change or block a value, admission fails before tape writes, events, or tool effects. The original environment drives `plan()`. Recorded call settlements and events have already passed their applicable privacy and secret checks.

`ctx.worktree.create` and `ctx.merge` are recorded like any call, and a bound call hashes the worktree's name, not its path, so a recording made in one checkout answers a run in another. A worktree call's hash covers `git.repo`, so raising `max_worktrees` to resume a run that ran out of worktrees is fine. A merge call's covers `repo`, `merge_into` and the verify command's entry.

`orno replay run.ndjson` evaluates `plan()` again using the recorded environment and calls `run()` with the recorded run ID and clock. All host calls are answered from the recording offline and secret values are masked. The entry script must match the recorded hash. Use `--script` if it moved, or if an SDK host made the recording and it names no script. On SDK strict replay, the worker supplies the recorded `env` in its `ready` frame and the SDK binds it into `PlanContext.env` and `RunContext.env`. If the recording cannot answer a call, the run ends with `error.kind: "replay_miss"` and exits 1.

Configured recordings carry a `policy_digest` for effective middleware and algorithm versions, including reachable child overrides. Before emitting tape events or starting live resources, replay and resume require a matching digest. A header without a digest matches only a plan with every control off. A policy mismatch also stops a resume that would otherwise go live on a changed call.

Replay preserves the clock and random sequence. Call-block replay can change the interleaving of concurrent calls and how they consume the random sequence. Ordered replay follows the recorded call starts, events, and finishes. Event timestamps can differ, and replay omits `run_finished.kept_worktrees`. The pipeline computes its output again from recorded call results and the files it loads.

`orno run x.js --resume run.ndjson` answers calls from the file while each call finds an entry, then goes live. It reuses the recorded run id and clock and checks the host and workflow like replay, but not the script hash or the positions. The first miss is decided in call order:

- The first call no entry answers runs live.
- Every call made after it runs live too, even one that still matches, because it may read what the live call changed (a test command after a rewritten fix).
- Calls before it stay replayed.

Under `Promise.all`, if a killed run left calls 1 and 3 finished but not 2, resuming runs 2 and 3 again.

A recording with a missing position resumes too: the matching prefix is reused, and the run goes live from the first miss, the gap's call included. Resume drops recorded run-level events and publishes only the lifecycle events of its own live MCP servers.

On `--resume` (in both the CLI and the SDKs), Orno defers MCP server startup until the first live agent call after a miss. An all-hit resume—or a resume whose only misses are non-agent calls when the run makes no subsequent live agent call—starts zero MCP processes and emits no MCP lifecycle events. When deferred startup runs, its MCP lifecycle events are recorded as run-level lines so a combined `--resume` + `--record` recording replays strictly offline with zero MCP spawns.

Add `--record` to a resumed run to save the replayed prefix and live tail. The combined recording holds complete positions, so it replays strictly. Resume publishes each replayed call as one block in call order. In both replay and resume, recorded tokens and cost are charged against the run budget.

## Editor support

```bash
orno types > orno.d.ts   # TypeScript declarations for the orno module and pipeline types
orno schema              # JSON Schema of the spec plan() returns
```

Place `orno.d.ts` next to the pipeline. The following `jsconfig.json` enables checks for the script and its helper modules in a TypeScript-aware editor.

```json
{
  "compilerOptions": {
    "checkJs": true,
    "noEmit": true,
    "target": "ES2022",
    "module": "ESNext"
  },
  "include": ["orno.d.ts", "**/*.js", "**/*.mjs"]
}
```

Annotate `plan()` with `/** @returns {PlanSpec} */` and `run(ctx)` with `/** @param {RunContext} ctx */`. Use `PlanContext` if `plan()` takes `ctx`. Run `orno validate` to check the returned spec and declaration rules. The editor declarations describe data shapes, while the actual allowed agent and command names come from `plan()`.

## See also

- [CLI](cli.md): `orno run`, `validate`, `plan`, `replay`.
- [Events](events.md): node ids, `run_finished.output` and `error`.
- [Tools](tools.md), [errors](errors.md), [exit codes](exit-codes.md), [environment variables](env-vars.md).
- [`examples/hello`](../../examples/hello/README.md): a runnable example.
- [Run parallel coders](../how-to/run-parallel-coders.md) and [`examples/parallel-worktrees`](../../examples/parallel-worktrees/README.md): worktrees and the merge queue in use.
