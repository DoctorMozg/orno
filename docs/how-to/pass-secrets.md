# How to pass secrets

Give a pipeline credentials (a gateway token, an MCP bearer token, a deploy key) without the script, the model, the event stream or a recording ever holding the value.

A secret is a name you declare, a value you supply at run time, and a handle you place in a credential field. orno swaps the handle for the value after `plan()` returns and redacts the value from everything it emits.

## Quick start

A complete pipeline that uses a secret in three places:

```js
import { secret } from "orno";

export const env = ["REPO"];
export const secrets = ["GATEWAY_TOKEN", "DEPLOY_TOKEN", "MCP_TOKEN"];

export function plan(ctx) {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 120 },
    agents: {
      reviewer: {
        model: "gpt-5",
        provider: "openai",
        base_url: "https://llm-gateway.example.com/v1",
        headers: { Authorization: secret("GATEWAY_TOKEN", { prefix: "Bearer " }) },
        policy: {
          max_iterations: 1,
          max_total_tokens: 4000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
    },
    mcp_servers: {
      internal: {
        transport: "http",
        url: "https://internal.example.com/mcp",
        auth: { kind: "bearer", token: secret("MCP_TOKEN") },
      },
    },
    commands: {
      deploy: {
        argv: ["./deploy.sh", ctx.env.REPO],
        env: { DEPLOY_TOKEN: secret("DEPLOY_TOKEN") },
      },
    },
  };
}

export async function run(ctx) {
  const r = await ctx.agent.reviewer("Say hello.");
  return r.text;
}
```

```bash
umask 077
cat > .env.secrets <<'EOF'
GATEWAY_TOKEN=sk-gw-...
MCP_TOKEN=tok_...
DEPLOY_TOKEN=dpl_...
EOF

orno validate pipeline.js -e REPO=acme/api
orno run pipeline.js -e REPO=acme/api --secrets-file .env.secrets
```

`orno validate` and `orno plan` need no secret values, so you can check the pipeline before any credential exists. `orno plan` prints each handle as `{"$secret": "NAME"}`, never a value.

## Step 1: declare the names

```js
import { secret } from "orno";

export const secrets = ["GATEWAY_TOKEN", "MCP_TOKEN"];
```

The list is an allowlist. Names must match `[A-Za-z_][A-Za-z0-9_]*`, appear once, and not also appear in `export const env`. `secret("X")` throws for a name that is not listed, or when called while the module loads instead of inside `plan()`.

## Step 2: supply the values

Sources, lowest to highest precedence:

1. The process environment.
2. `--secrets-file <path>`, repeatable, later files win.

A `--env-file` entry whose name is declared in `secrets` is routed to secrets too. `-e NAME=value` refuses a secret name, because argv ends up in shell history and `ps`.

A multi-line value such as a PEM key can only come from the process environment, because a dotenv line holds one line. Export it with `MCP_SIGNING_KEY="$(cat key.pem)"`.

Both dotenv flags need file mode `0600` on Unix, or the run stops before it starts:

```
error: env file `.env.secrets` has permissions 0o644 — secrets files must be 0600 (run: chmod 600 .env.secrets)
```

The dialect is `KEY=VAL` lines, `#` comments, an optional `export ` prefix, and single or double quotes. There is no escape processing and no `$VAR` expansion. A key in `--secrets-file` that the script does not declare is an error, so a stale file cannot silently carry extra credentials.

A secret that the plan references but has no value fails at run start:

```
secret `GATEWAY_TOKEN` has no value; set it in the process environment or pass it with `--secrets-file`
```

## Step 3: place the handle

`secret(name)` returns a frozen handle. The script never sees the value, so it cannot log it, concatenate it, or send it to a model. Handles are accepted in these fields only:

| Field                                             | Use                           |
| ------------------------------------------------- | ----------------------------- |
| `agents.<name>.headers.<header>`                  | Gateway or proxy auth         |
| `mcp_servers.<name>.env.<key>`                    | Credentials for a stdio server |
| `mcp_servers.<name>.headers.<header>`             | Header for an http server     |
| `mcp_servers.<name>.auth.token` and `auth.password` | Bearer or basic auth        |
| `commands.<name>.env.<key>`                       | Credentials for a command     |

Anywhere else, validation fails and says where handles go:

```
agents.a.system: {"$secret":"T"} is not of types "null", "string"; secret handles go in agent headers, MCP env, headers and auth, and command env
```

JS can't concatenate a handle with text, since it never sees the value. To put text before it, pass `prefix`:

```js
headers: { Authorization: secret("GATEWAY_TOKEN", { prefix: "Bearer " }) },
```

The header becomes `Bearer <value>`, and only the value is redacted. For MCP, `auth: { kind: "bearer", token: secret("X") }` adds the `Bearer` prefix for you.

Prompts cannot hold secrets. If a model must act with a credential, give it a tool that holds it: an MCP server with `auth` set, or a declared command with the secret in `env`. The model asks for the action and never learns the token.

## Provider API keys

`OPENROUTER_API_KEY`, `OPENAI_API_KEY` and `ANTHROPIC_API_KEY` are separate: you declare nothing, and the key for each provider the pipeline uses is read from the process environment. `ollama` needs no key. A missing key is a `config_error` naming the variable. If the name is also declared in `secrets` and supplied through `--secrets-file`, that value wins.

With a `base_url`, the vendor key becomes optional. The quick start relies on that: auth comes from the `Authorization` header. The provider key from the process environment is redacted whether or not you declare it (see [environment variables](../reference/env-vars.md#provider-credentials)).

## What redaction covers

Before an event reaches stdout, a log line reaches stderr, or a call lands in a recording, the redactor replaces known secret values with `***`. It also covers the value in these encodings: base64 (standard, unpadded, URL-safe), hex, percent-encoding and JSON-escaped, and each line of a multi-line secret on its own. Derived patterns under 8 bytes are dropped. This applies to:

- event bodies: tool arguments, tool results, error messages, command `stdout` and `stderr`.
- `console.*` output and other tracing lines.
- `run()`'s return value, which becomes `output` on `run_finished`.
- recordings written by `--record`.

So a command that echoes its `DEPLOY_TOKEN` prints `***` in `cmd.stdout`, in the events and in the recording. Literal values in an agent's `headers`, in MCP `headers` and `auth`, and in `env` entries with a credential name or a token shape are redacted too (see [what gets redacted](add-mcp-server.md#what-gets-redacted)), though a handle is the better place for them.

The check is by value. It misses a hash or HMAC of the secret, a base32 or custom encoding, a secret that straddles two events, and an empty value. If a tool can emit a transformed form, declare that form as its own secret or keep the tool away from the credential.

## Run in CI

Provider keys and declared secrets are both read from the process environment, so a plain step works:

```yaml
- name: Run pipeline
  env:
    OPENROUTER_API_KEY: ${{ secrets.OPENROUTER_API_KEY }}
    GATEWAY_TOKEN: ${{ secrets.GATEWAY_TOKEN }}
  run: orno run pipeline.js -e REPO=${{ github.repository }}
```

Pass non-secret values with `-e`, never secrets. If you prefer a file, create it with a restrictive umask so it is `0600` from the start, and delete it afterwards:

```yaml
- name: Run pipeline
  run: |
    umask 077
    printf 'GATEWAY_TOKEN=%s\n' "$GATEWAY_TOKEN" > .env.secrets
    orno run pipeline.js --secrets-file .env.secrets
    rm -f .env.secrets
  env:
    GATEWAY_TOKEN: ${{ secrets.GATEWAY_TOKEN }}
```

Keep the expression in `env:`. Pasting it into the script body makes the shell parse the value.

## What still leaks

- **The shape of the call.** A recording shows that a request went to a URL with an `Authorization` header, though not its value.
- **Plain `env`.** Names in `export const env` are not secret. Their values appear in events and recordings. Move anything sensitive to `secrets`.
- **A command's own reach.** A sandbox or container limits what a command can reach, but redaction does not. An unsandboxed command can send a secret to any host, or write it to disk (see [Security](../security.md#secret-handling)).
- **Side channels.** Token counts and timings are recorded as they are. Treat recordings as sensitive before sharing them.

## See also

- [Pipeline JS › secrets](../reference/pipeline-js.md#secrets): the full rules.
- [CLI › `orno run`](../reference/cli.md#orno-run): `--secrets-file`, `--env-file` and `-e`.
- [Environment variables](../reference/env-vars.md): provider keys and the `env` export.
- [Security › Secret handling](../security.md#secret-handling).
