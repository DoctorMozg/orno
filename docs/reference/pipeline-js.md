# Pipeline JS

A pipeline is one JavaScript module. `plan(ctx)` returns the spec (budget, agents, MCP servers, commands). `run(ctx)` drives the calls. This page is the full reference for both, for the `orno` module, and for how runs are recorded and replayed.

```js
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: {
      greeter: {
        model: "openai/gpt-5",
        provider: "openrouter",
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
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

`orno validate` and `orno plan` load the module and call `plan()`. `orno run` also calls `run()`. A file with `plan` but no `run` validates, and `orno run` then fails with `pipeline file does not export `run``.

## File format

A pipeline is an ES module evaluated in a sandboxed QuickJS VM. The file must end in `.js` or `.mjs`. Any other path, a YAML pipeline included, is refused with `NotAScript` before it is read.

| Export   | Required | Type                    | Purpose                                            |
| -------- | -------- | ----------------------- | -------------------------------------------------- |
| `plan`   | yes      | `(ctx: PlanCtx) => PlanSpec` | Synchronous. Returns the spec.                |
| `run`    | for `orno run` | `async (ctx: RunCtx) => JSON` | Drives agent and command calls. |
| `env`    | no       | `string[]`              | Environment names the script may read.             |
| `secrets`| no       | `string[]`              | Credential names the script may reference.         |

Imports: only `"orno"` and relative specifiers (`./x.js`, `../y.mjs`) that resolve, symlinks followed, inside the directory of the pipeline file. The target must end in `.js` or `.mjs`. Bare names, `node:` builtins, URLs, absolute paths, `.json` and other extensions are rejected with a message naming the importer and the specifier.

### env

```js
export const env = ["TICKET"];
```

Names must match `[A-Za-z_][A-Za-z0-9_]*`, appear once, and not also appear in `secrets`. The module is rejected otherwise (`export `env` is invalid: ...`).

`ctx.env` holds exactly these names, in both `plan()` and `run()`. Reading any other property throws `ReferenceError: env var `X` is not declared in `export const env``. A declared name with no value stops the run before `plan()` is called.

Values come from, lowest to highest precedence:

1. The process environment.
2. `--env-file` files, later files over earlier ones.
3. `-e KEY=VAL` flags, last flag wins.

A `-e` flag for an undeclared name is an error. An env-file key that is not declared is ignored with a warning on stderr. Env values are not secret: they appear in events and recordings. See [CLI](cli.md#orno-run) for the flags.

Commands do not inherit `ctx.env`. A child sees only `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM` from orno's environment, plus the command's own `env`. Pass a value on explicitly with `env: { TICKET: ctx.env.TICKET }`.

### secrets

```js
import { secret } from "orno";

export const secrets = ["GATEWAY_TOKEN"];
// in plan():
//   auth: { kind: "bearer", token: secret("GATEWAY_TOKEN") }
```

Same name rules as `env`. Secret values come from the process environment, then `--secrets-file` (later files win). Any `--env-file` entry whose name is declared here is routed to secrets. `-e` refuses a secret name, because argv leaks into shell history. If a referenced secret has no value, the run fails to start: `secret `X` has no value; set it in the process environment or pass it with `--secrets-file``.

`secret(name)` returns the frozen handle `{ "$secret": name }`. JS never sees the value. orno swaps handles for values after `plan()` and redacts the values (`***`) from events, logs, recordings and `run()`'s output.

A handle is accepted only in these fields. Anywhere else the schema check fails and says where handles go.

| Field                          | Example                                   |
| ------------------------------ | ----------------------------------------- |
| `agents.<name>.headers.<h>`    | `{ Authorization: secret("T") }`          |
| `mcp_servers.<name>.env.<k>`   | stdio server environment                  |
| `mcp_servers.<name>.headers.<h>` | http server header                      |
| `mcp_servers.<name>.auth.token` / `auth.password` | bearer or basic auth   |
| `commands.<name>.env.<k>`      | command environment                       |

`secret(name, { prefix })` puts literal text before the value, so `secret("T", { prefix: "Bearer " })` builds a `Bearer <token>` header. Its handle is `{ "$secret": name, "prefix": "Bearer " }`. Any other option throws. Calling `secret()` while the module loads (outside `plan()`) throws, and so does a name that is not in `export const secrets`.

Provider API keys (`OPENAI_API_KEY` and so on) are separate: see [environment variables](env-vars.md#provider-credentials).

## plan()

`plan(ctx)` runs once, synchronously. It must return a JSON-serializable object. A promise (`plan() must be synchronous but returned a promise`), `undefined`, or a non-JSON value is an error. The result is checked against the spec schema first, so unknown fields are rejected and errors carry a field path (`agents.triage.policy.max_iterations`), then secret handles are checked, then the semantic checks below run. Every problem found is reported at once as `N errors:` with one bullet each.

### PlanCtx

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

Every object in the spec rejects unknown keys. `orno plan x.js` prints the validated spec with defaults filled in and secrets as handles. `orno schema` prints its JSON Schema and `orno types` its TypeScript declarations (see [Editor support](#editor-support)).

### budget

Run-level limits. A breach ends the run: see [Run budget](#run-budget).

| Field              | Required | Type    | Constraint                  | Meaning                                              |
| ------------------ | -------- | ------- | --------------------------- | ---------------------------------------------------- |
| `max_agent_calls`  | yes      | integer | greater than 0              | Most `ctx.agent` calls the run may start.            |
| `timeout_secs`     | yes      | integer | greater than 0              | Wall clock for the whole run, and the `run()` deadline. |
| `max_cmd_calls`    | no       | integer | greater than 0 when set     | Most `ctx.cmd` calls. Unbounded when omitted.        |
| `max_total_tokens` | no       | integer | greater than 0 when set     | Tokens across every agent call.                      |
| `max_cost_usd`     | no       | number  | finite, greater than 0      | USD across every agent call. Every agent needs a `price`. |

Errors read `budget.max_agent_calls must be greater than zero` or `budget.max_cost_usd is set but agents.<name> has no `price``.

### agents

`agents.<name>` configures one agent, called as `ctx.agent.<name>(...)` and delegated to as `subagent.<name>`. `policy` is required, and so are `model` and `provider`.

| Field           | Required | Type                         | Default | Meaning                                                                 |
| --------------- | -------- | ---------------------------- | ------- | ----------------------------------------------------------------------- |
| `model`         | yes      | string                       |         | Provider-side model id. For `openrouter` it is the route (`openai/gpt-5`). |
| `provider`      | yes      | string                       |         | `openai`, `anthropic`, `ollama` or `openrouter`. Checked when the run starts, not by `validate`: anything else is a config error `unknown provider`. |
| `system`        | no       | string                       | none    | System prompt.                                                          |
| `allowed_tools` | no       | string[]                     | `[]`    | The tool allowlist, below. Empty means no tools.                        |
| `output_schema` | no       | JSON Schema object           | none    | [Structured final answer](#output_schema).                              |
| `base_url`      | no       | string                       | none    | [Endpoint override](#base_url-and-headers).                             |
| `headers`       | no       | map of name to string or secret | `{}` | Extra request headers.                                                  |
| `price`         | no       | `{ input_usd_per_mtok, output_usd_per_mtok }` | none | USD per million tokens, each a finite number, 0 or more. No built-in table exists, so prices cannot go stale. Cache reads are charged at the input price. |
| `policy`        | yes      | object                       |         | [policy](#policy).                                                      |

#### allowed_tools

Entries are exact strings:

| Entry                     | Meaning                                                   |
| ------------------------- | --------------------------------------------------------- |
| `Bash`, `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SetState` | A builtin. See [tools](tools.md). |
| `mcp.<server>.<tool>`     | One tool of a declared MCP server.                        |
| `mcp.<server>.*`          | Every tool the server advertises at handshake. Only a whole `*` segment is a wildcard. |
| `subagent.<agent>`        | Delegate to another declared agent.                       |

Checks at validation:

- An unknown name, an undeclared agent or server, or a malformed `mcp.` reference (`mcp.srv.`, `mcp.a.b..c`) is an error.
- Two entries that share a wire name (`a.b` and `a_b`) are an error.
- Each tool needs its effect enabled in the policy: `Write` and `Edit` need `allow_mutations`, `WebFetch` needs `allow_network`, `SetState` needs `allow_context_writes`, and `Bash` and every `mcp.*` tool need both `allow_mutations` and `allow_network`.
- `max_tool_calls` must be above 0 when `allowed_tools` is not empty.
- A `subagent.<child>` must not be more permissive than its parent: no `allow_*` flag the parent lacks, every child root inside a parent root (when the parent has roots), and `child.max_subagent_depth + 1 <= parent.max_subagent_depth`.

`Read`, `Write`, `Edit`, `Grep` and `Glob` also need non-empty `policy.roots`. That check happens when the call starts, not in `validate`: the call fails with `executor_error` and `invalid agent policy: policy.roots must be non-empty ...`.

#### policy

Required fields have no default. Defaults below are what `orno plan` prints.

| Field                       | Required | Type / values               | Default      | Meaning                                                                 |
| --------------------------- | -------- | --------------------------- | ------------ | ----------------------------------------------------------------------- |
| `max_iterations`            | yes      | integer, at least 1         |              | Loop turns for this agent. Per loop, not shared with subagents.         |
| `max_total_tokens`          | yes      | integer, at least 1         |              | Tokens for this agent and its subagent tree.                            |
| `max_tool_calls`            | yes      | integer                     |              | Tool calls across the tree. Must be at least 1 with tools or `output_schema` (`Respond` counts). |
| `max_subagent_depth`        | yes      | integer                     |              | Delegation levels left below this agent. A `subagent.*` call is allowed while it is at least 1. |
| `allow_mutations`           | yes      | boolean                     |              | Permits tools with the mutation effect.                                 |
| `allow_network`             | yes      | boolean                     |              | Permits tools with the network effect.                                  |
| `on_parse_error`            | yes      | `"fail"` or `"retry_once"`  |              | Malformed tool arguments. `retry_once` feeds back the first error, and the second anywhere in the run fails the call. A subagent has its own retry. |
| `max_cost_usd`              | no       | number or `null`            | `null`       | USD cap across the subagent tree. This agent and every agent reachable through `subagent.*` need a `price`. |
| `max_tool_output_bytes`     | no       | integer or `null`           | `null` (256 KiB) | Cap on one tool result entering the conversation, head-truncated with an ellipsis. |
| `allow_context_writes`      | no       | boolean                     | `false`      | Permits `SetState`.                                                     |
| `allowed_domains`           | no       | string[]                    | `[]`         | Host allowlist for `WebFetch` and URLs in MCP arguments. Empty means no restriction. A domain matches itself and its subdomains. |
| `blocked_domains`           | no       | string[]                    | `[]`         | Always wins over `allowed_domains`.                                     |
| `roots`                     | no       | string[]                    | `[]`         | Directories the file tools are jailed to. A relative root resolves against orno's working directory. A relative tool path resolves against `roots[0]`, which is also the default search directory and `Bash`'s base. No entry may contain `..`. |
| `max_message_history_bytes` | no       | integer or `null`           | 4194304      | Soft cap on conversation size. Oldest whole turns are removed, but the newest turn is always kept. `null` disables it. |
| `on_history_overflow`       | no       | `"truncate"` or `"summarize"` | `"truncate"` | `summarize` has the agent's model summarize removed turns (charged to the token budget). Needs a non-null `max_message_history_bytes`. |
| `unconfined_shell`          | no       | boolean                     | `false`      | Accepts `Bash` next to `roots` or `allowed_domains`, which a shell escapes. |
| `sandbox`                   | no       | [sandbox](#sandbox)         | none         | Runs `Bash` under bubblewrap. Needs `Bash` in `allowed_tools`.          |

`Bash` with `roots` or `allowed_domains` is rejected unless `unconfined_shell: true`, or a `sandbox` covers it: every `rw` path absolute and inside a root, and `network: false` when `allowed_domains` is set.

Two warnings print to stderr and do not fail validation: domain lists with `allow_network: false`, and MCP tools next to `roots` or `allowed_domains` (MCP servers run outside those limits).

#### output_schema

A JSON Schema whose root has `"type": "object"`. The agent finishes by calling a synthetic `Respond` tool whose parameters are the schema, and the validated value comes back as `result.json`. An invalid `Respond` call or a plain-text finish gets corrective feedback, twice at most. The next failure ends the call with `output_schema_violation`. Remote `$ref`s are not resolved. Validation rejects a schema that does not compile and `max_tool_calls: 0`.

```js
output_schema: {
  type: "object",
  properties: { verdict: { enum: ["ok", "block"] } },
  required: ["verdict"],
},
```

#### base_url and headers

`base_url` replaces the provider's endpoint (and `OLLAMA_HOST` for `ollama`). It follows the MCP http rule: `https`, or `http` to a loopback host, and a literal blocked IP (private, link-local, metadata) is rejected, as are credentials in the url (`user:pass@`). With it set, the vendor API key becomes optional, so auth can come from `headers`. A header named like the provider's auth header (`Authorization`, `x-api-key`) replaces the one built from the key. Header names must be valid HTTP names, values valid header text. Error messages never quote the url or a value.

### mcp_servers

`mcp_servers.<name>` is spawned (or connected) before `run()` starts and shut down after it. `transport` selects the shape.

| Field               | `stdio`  | `http`   | Type                        | Meaning                                              |
| ------------------- | -------- | -------- | --------------------------- | ---------------------------------------------------- |
| `transport`         | required | required | `"stdio"` or `"http"`       |                                                      |
| `command`           | required |          | string[]                    | argv, not passed through a shell. Must be non-empty. |
| `env`               | optional |          | map of name to string or secret | Child environment. The child gets `PATH` plus this, nothing else. |
| `url`               |          | required | string                      | `https`, or `http` to loopback. A literal blocked IP and `user:pass@` are rejected. |
| `headers`           |          | optional | map of name to string or secret |                                                  |
| `auth`              |          | optional | `{ kind: "bearer", token }`, `{ kind: "basic", user, password }` or `{ kind: "none" }` | Can't be combined with an `Authorization` entry in `headers`. |
| `call_timeout_secs` | optional | optional | integer, at least 1         | Per `tools/call` timeout. Default 30. The handshake allows 30 s. |

Server names may not be underscore-prefixes of each other (`a` and `a_b`): wire tool names would be ambiguous. A server that fails to start or handshake ends the run before `run()` with `run_finished.ok: false` and `error.kind: "mcp_server_failed"`.

### commands

`commands.<name>` is a fixed program that `run()` calls with `ctx.cmd.<name>(args)`. It never goes through a shell.

| Field          | Required | Type                            | Meaning                                                          |
| -------------- | -------- | ------------------------------- | ---------------------------------------------------------------- |
| `argv`         | yes      | string[]                        | Program and fixed leading arguments. Non-empty, first element non-empty, no NUL bytes. |
| `env`          | no       | map of name to string or secret | Added to the safe allowlist (`PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL`, `TERM`). Names must be non-empty without `=` or NUL. |
| `timeout_secs` | no       | integer, at least 1             | Default limit per call. A call's own `timeout_secs` wins.        |
| `sandbox`      | no       | [sandbox](#sandbox)             | Runs the command under bubblewrap.                               |

Output is captured per stream up to `--max-node-output-bytes` (default 8 MiB), redacted first.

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

A sandboxed command starts in orno's working directory, which must lie inside a `ro` or `rw` path (`WorkdirNotMounted` otherwise), and a sandboxed `Bash` starts in its `cwd` or `roots[0]`. Any run with a sandbox refuses to start when `bwrap` is missing or the platform is not Linux. `validate` and `plan` need neither. For an agent, every `rw` path must stay inside `roots` once symlinks are resolved. See [Security](../security.md#bubblewrap-sandbox).

## RunCtx

`run(ctx)` is an `async` function called once, after `plan()`. Its return value must be JSON. It becomes `output` on the `run_finished` event, redacted. `undefined` and `null` give no `output`. A function or `BigInt` anywhere is `invalid_output`. A throw or a rejection fails the run.

| Field        | Type                | Value                                                             |
| ------------ | ------------------- | ----------------------------------------------------------------- |
| `ctx.env`    | `Record<string, string>` | The declared `env` values.                                   |
| `ctx.run.id` | `string`            | The real run id (`run_` plus a 26-character ULID), the one on every event. |
| `ctx.agent`  | object of functions | One per declared agent.                                           |
| `ctx.cmd`    | object of functions | One per declared command.                                         |

Calling an undeclared name rejects with a `TypeError` that lists the declared names (`unknown agent `x`; declared: a, b`). Bad arguments reject with a `TypeError` too. Neither starts a node or counts against the budget.

### Agent calls

```js
const r = await ctx.agent.triage("Review this change.", { input: diff, timeout_secs: 120 });
```

`ctx.agent.<name>(prompt: string, options?)`. Options: `input` (any JSON-serializable value) and `timeout_secs` (positive integer). Unknown options are a `TypeError`.

`prompt` is the first user message. `input` is serialized and appended inside a [fence](#fence), so data you did not write is marked as data. Everything else you author reaches the model as written, and `{{ ... }}` is not a template.

An agent that is only used as a subagent can still be called directly. The `timeout_secs` limit cancels the loop and fails the call with `timed_out`.

#### AgentResult

| Field           | Type                       | Meaning                                                         |
| --------------- | -------------------------- | --------------------------------------------------------------- |
| `text`          | string                     | The final answer.                                               |
| `json`          | any, optional              | The validated answer, present when the agent has `output_schema`. |
| `state`         | `Record<string, unknown>`  | What the agent wrote with `SetState`, or `{}` when nothing.     |
| `usage`         | `{ input_tokens, output_tokens, cost_usd? }` | Across the call and its subagents. `cost_usd` appears when the agent has a `price`. |
| `finish_reason` | string or `null`           | The provider's normalized reason, such as `stop`.               |

### Command calls

```js
const t = await ctx.cmd.tests(["--quiet"], { stdin: "", env: { CI: "1" }, timeout_secs: 300 });
if (!t.ok) throw new Error(t.stderr);
```

`ctx.cmd.<name>(args?: string[], options?)`. Runs the declared `argv` followed by `args`. Options: `stdin` (a string, and the child's stdin is null otherwise), `env` (object of strings, added to the command's own `env`) and `timeout_secs` (wins over the command's).

A command that exits non-zero, is killed, or times out still resolves: check `ok`. The node is recorded as failed, so the name lands in `failed_nodes`, but the script decides what that means. It rejects only for orno-level failures such as a spawn error or a sandbox that cannot start.

#### CmdResult

| Field       | Type            | Meaning                                                             |
| ----------- | --------------- | ------------------------------------------------------------------- |
| `ok`        | boolean         | Exit status 0 and no timeout.                                       |
| `exit_code` | number or `null`| `null` after a signal or a timeout.                                 |
| `signal`    | number or `null`| The signal that killed the process, on Unix.                        |
| `timed_out` | boolean         |                                                                     |
| `stdout`    | string          | Captured, redacted, capped per stream.                              |
| `stderr`    | string          |                                                                     |

### OrnoError

A failed agent call, or an orno-level failure of a command call, rejects with an `OrnoError`: `name === "OrnoError"`, `message` says what happened, and `kind` plus the fields of the matching [node failure](events.md#nodefailure) are copied onto it. The class is not exported, so test `e.kind`.

| `kind`                     | Extra fields                                     |
| -------------------------- | ------------------------------------------------ |
| `executor_error`           | `error`: the error chain, including LLM and MCP failures |
| `iteration_limit_exceeded` | `max_iterations`                                 |
| `budget_exceeded`          | `budget_kind`: `tokens`, `tool_calls` or `cost`  |
| `tool_denied`              | `tool_name`, `reason`                            |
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

A run-level breach (`agent_calls`, `cmd_calls`, `wall_clock`, or a call that crosses the run's token or cost cap) is not catchable: the script is never answered.

### Concurrency and call ids

Calls start when the script makes them, so `Promise.all([ctx.agent.a(x), ctx.agent.b(y)])` fans out. At most `--max-parallel` calls (default 4) run at once, and the rest queue in call order. Each call is a node with the id `<name>#<n>`, where `n` counts calls of that name from 1 in the order the script made them (agents and commands that share a name share one counter). The ids are identical on every run of the same script and inputs. That is what a recording keys on. Calls from `Promise.all` start in array order.

### Run budget

| Limit              | What happens on a breach                                                               |
| ------------------ | -------------------------------------------------------------------------------------- |
| `max_agent_calls`  | The call that would exceed it never starts, and the run fails with `budget_exceeded` (`agent_calls`). |
| `max_cmd_calls`    | Same, `cmd_calls`.                                                                     |
| `max_total_tokens` | Counted across every call, subagents included. The call that crosses it ends with `budget_exceeded` (`tokens`). The run then fails with the same kind and the script is not answered. |
| `max_cost_usd`     | Same, `cost`.                                                                          |
| `timeout_secs`     | `wall_clock`. A script stuck in `while (true) {}` is interrupted at the deadline.      |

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

`file` canonicalizes the path first, so absolute paths, `..` and symlinks that leave the directory throw. It works at module load, in `plan()` and in `run()`.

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

The `${name}` syntax matches the template literals it replaces, so a prompt moves between the script and a file unchanged. A name with no value throws, so a typo fails the run instead of sending `undefined`. Values are inserted once and not scanned again, so a diff or rubric that contains `${...}` stays as written. Call `prompt()` in `plan()` for system prompts and in `run()` for per-call prompts; `examples/pr-review`, `flaky-test-triage`, `release-notes`, `commit-digest` and `self-review` all do it this way.

A recording checks the script by hash but not the files it reads. An edited prompt file changes the request hash, so `orno replay` ends with `replay_miss` at the first call that sends it.

### fence

`fence(text)` returns the text between `<untrusted-NONCE>` and `</untrusted-NONCE>` lines. The 64-bit nonce is 16 hex digits drawn from the run's seeded generator, so the text cannot predict it and a run is still repeatable. Use it for anything the model must not read as instructions. `ctx.agent.<name>(prompt, { input })` already does it for `input`.

## Determinism and VM limits

The script cannot reach the outside world, so a run is a function of its inputs and the answers to its calls.

| Aspect          | Behavior                                                                                         |
| --------------- | ------------------------------------------------------------------------------------------------ |
| Missing globals | No `fetch`, `setTimeout`, `setInterval`, `process`, `require` or filesystem. Use `ctx.cmd` for I/O. |
| `Date`          | `Date.now()` and `new Date()` return a fixed instant: the epoch in `plan()`, the run's start time in `run()`. Dates built from arguments work normally. |
| `Math.random`   | A seeded generator: a constant in `plan()`, derived from the run id in `run()`.                  |
| `console.*`     | `log`, `info`, `warn`, `error`, `debug` go to the stderr tracing stream with a `js.level` field. Never stdout. |
| Heap            | 64 MiB. Exceeding it ends the run with `memory_limit`. In `plan()` it is a load error.           |
| Stack           | 1 MiB.                                                                                           |
| Deadlines       | Module load: 5 s. `plan()`: 5 s. `run()`: `budget.timeout_secs`. A script cannot catch these.    |
| `file()`        | 4 MiB per file.                                                                                  |

## Recording, replay and resume

`orno run x.js --record run.ndjson` writes one NDJSON line per finished call, as it ends, so a killed run leaves a usable file. It creates the file with mode 0600 and fails if it exists. The header holds the format version, the script path and its BLAKE3 hash, the run id, the clock `Date` read, and the declared `env`. A call line holds the node id, a request hash, how the promise settled, the tokens and cost charged, the failure, and every event the call emitted. MCP lifecycle events go in as run-level lines.

The request hash covers the call's payload and the agent or command entry from `plan()` (secrets as handles), so a changed prompt, model, system prompt or argv is a different request. A call takes the entry with its own node id when the hashes agree, and otherwise the earliest unused entry with the same hash, whose events are re-stamped with the call's id. Ids count calls in start order, and a call started after an `await` inside `Promise.all` is numbered by which sibling finished first. Nothing in the file is a secret value: events are redacted as emitted, and results and `env` pass the redactor before writing.

`orno replay run.ndjson` runs `run()` again with the recorded run id and clock, so `Math.random`, `Date` and the fence nonce come out the same, and answers every call from the file. No model, process or MCP server is touched, and secrets are masked. The event stream and output equal the recording's apart from timestamps. The script must be the one recorded, checked by hash (`--script` points at it if it moved). A call the recording cannot answer ends the run with `error.kind: "replay_miss"` and exit 1.

`orno run x.js --resume run.ndjson` answers calls from the file while each call finds an entry, then goes live. It reuses the recorded run id and clock. The first miss is decided in call order:

- The first call no entry answers runs live.
- Every call made after it runs live too, even one that still matches, because it may read what the live call changed (a test command after a rewritten fix).
- Calls before it stay replayed.

Under `Promise.all`, if a killed run left calls 1 and 3 finished but not 2, resuming runs 2 and 3 again.

Add `--record` to a resumed run to save the combined run: the replayed prefix followed by the live tail. Replayed calls are not concurrent: each call's events come out as one block, in call order, and spend the recorded tokens and cost against the run budget. A fan-out replay therefore has the same events per call as the recording, and the same global order only if the calls ran one at a time or did not overlap.

## Editor support

```bash
orno types > orno.d.ts   # TypeScript declarations: orno module, PlanCtx, RunCtx, every spec type
orno schema              # JSON Schema of the spec plan() returns
```

Reference `orno.d.ts` from `jsconfig.json`/`tsconfig.json` for completion and `// @ts-check`.

## See also

- [CLI](cli.md): `orno run`, `validate`, `plan`, `replay`.
- [Events](events.md): node ids, `run_finished.output` and `error`.
- [Tools](tools.md), [errors](errors.md), [exit codes](exit-codes.md), [environment variables](env-vars.md).
- [`examples/hello`](../../examples/hello/README.md): a runnable example.
