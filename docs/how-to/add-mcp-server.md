# How to add an MCP server

Give an agent the tools of a local or remote MCP server. orno starts or connects to the server before `run()`, lets the agent call its tools as `mcp.<server>.<tool>`, and shuts the server down after `run()`.

## Quick start

A pipeline with one stdio server and one http server with bearer auth:

```js
import { secret } from "orno";

export const secrets = ["SCANNER_TOKEN"];

export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 300 },
    mcp_servers: {
      filesystem: {
        transport: "stdio",
        command: ["npx", "-y", "@modelcontextprotocol/server-filesystem", "/workspace"],
      },
      scanner: {
        transport: "http",
        url: "https://api.example.com/mcp",
        auth: { kind: "bearer", token: secret("SCANNER_TOKEN") },
        call_timeout_secs: 60,
      },
    },
    agents: {
      auditor: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        allowed_tools: [
          "mcp.filesystem.read_file",
          "mcp.filesystem.list_directory",
          "mcp.scanner.*",
        ],
        policy: {
          max_iterations: 8,
          max_total_tokens: 30000,
          max_tool_calls: 15,
          max_subagent_depth: 0,
          // Neither server declares `effect`, so both keep the default, mutations_and_network.
          allow_mutations: true,
          allow_network: true,
        },
      },
    },
  };
}

export async function run(ctx) {
  const r = await ctx.agent.auditor("List /workspace, then scan the largest file.");
  return r.text;
}
```

```bash
orno validate pipeline.js
printf 'SCANNER_TOKEN=tok_...\n' > .env.secrets && chmod 600 .env.secrets
orno run pipeline.js --secrets-file .env.secrets
```

`orno validate` checks the shape, the tool names and the policy. It does not start the servers, so the tools a server advertises show up only in a run.

## Choose a transport

| Transport | Use when                                                  | Notes                                                         |
| --------- | --------------------------------------------------------- | ------------------------------------------------------------- |
| `stdio`   | The server is a local executable (`npx`, a binary).       | orno spawns it, and the child gets `PATH` plus its own `env`. |
| `http`    | The server is hosted: a service, or a public endpoint.    | `https`, or `http` to a loopback host. Takes `headers` and `auth`. |

If the server runs on the same machine as orno, use `stdio`. Across a network boundary, use `http`.

Fields per transport, from [Pipeline JS › mcp_servers](../reference/pipeline-js.md#mcp_servers):

- `stdio`: `command` (argv array, never passed through a shell), `env`.
- `http`: `url`, `headers`, `auth`.
- Both: `call_timeout_secs`, `startup_timeout_secs` and `effect`.
  - `call_timeout_secs` bounds each `tools/call`. Without it the plan's `mcp_defaults.call_timeout_secs` applies, and without that 30. No call runs past the end of the run's `budget.timeout_secs`, so a call that starts near the end gets only the time left.
  - `startup_timeout_secs` (default 30) bounds the whole startup: spawn or connect, the handshake and `tools/list` together.
  - `effect` declares what the server's tools can do. See [match the policy to the server's effect](#match-the-policy-to-the-servers-effect).

To set one call timeout for every server, use `mcp_defaults`:

```js
mcp_defaults: { call_timeout_secs: 120 },
```

A server name is used inside tool names, and two names where one is an underscore-prefix of the other (`a` and `a_b`) are rejected because wire names would be ambiguous.

## Allow the tools

An agent reaches a server through `allowed_tools`:

| Entry                   | Meaning                                              |
| ----------------------- | ---------------------------------------------------- |
| `mcp.<server>.<tool>`   | One tool, named exactly as the server advertises it. |
| `mcp.<server>.*`        | Every tool the server advertises at the handshake.   |

Only a whole `*` segment is a wildcard: `mcp.<server>.read_*` is not expanded. To allow a subset, list each tool. A wildcard against a server that advertises nothing is not an error, and the agent gets no tools from it.

The model sees a different name: provider APIs reject dots, so each dot becomes `_` (`mcp_filesystem_read_file`). Two entries that map to the same model-facing name, such as `mcp.a.b_c` and `mcp.a.b.c`, are rejected.

To find tool names on a new server, run once with the wildcard and read the events:

```bash
orno run pipeline.js > events.ndjson
jq -c 'select(.event.type | IN("mcp_server_handshaked", "mcp_tool_call_sent")) | .event' events.ndjson
```

`mcp_server_handshaked` carries `tool_count`. `mcp_tool_call_sent` carries the `tool` the model used. Then pin the exact names you want in place of the wildcard.

## Match the policy to the server's effect

Every tool of a server has the effect class the server declares in `effect`. The default is `mutations_and_network`, because orno cannot inspect a server's per-tool behavior, so the policy above sets both `allow_mutations: true` and `allow_network: true`.

| `effect`                | Policy flags the agent needs                 |
| ----------------------- | -------------------------------------------- |
| `read_only`             | none                                         |
| `network`               | `allow_network`                              |
| `mutations`             | `allow_mutations`                            |
| `mutations_and_network` | both `allow_mutations` and `allow_network`   |

Validation rejects an `mcp.*` entry whose server's effect the policy does not enable, and the loop checks the same effect before each call. orno does not read the server's MCP tool annotations: `effect` is your claim about the server, so declare `read_only` only for a server you know cannot write or reach the network.

Narrow the grant with the entry list, not the flags: name the specific tools, not a wildcard. A model that calls a tool outside `allowed_tools` ends the call with an error. See [tools](../reference/tools.md#mcpservertool).

`roots` and `allowed_domains` do not confine an MCP server, which runs outside them. Only URLs inside a tool's arguments are checked, and only when the server's `effect` includes network (`network` or the default `mutations_and_network`). `orno validate` warns when you combine MCP tools with `roots` or `allowed_domains`:

```
warning: agent `auditor` lists MCP tools but declares `roots`/`allowed_domains`; MCP servers run out of process; only URLs in the arguments of tools whose server effect includes network are gated
```

## Pass credentials

Declare the name in `export const secrets` and place the handle where the server needs it. See [pass secrets](pass-secrets.md) for how values are supplied and redacted.

**Bearer or basic auth on an http server:**

```js
auth: { kind: "bearer", token: secret("SCANNER_TOKEN") },
auth: { kind: "basic", user: "ci", password: secret("SCANNER_PASSWORD") },
```

**OAuth client credentials on an http server:**

```js
auth: {
  kind: "oauth_client_secret",
  client_id: "orno-ci",
  client_secret: secret("MCP_CLIENT_SECRET"),
  scopes: ["tools.read"],
},
```

When the identity provider wants a signed assertion instead of a shared secret:

```js
auth: {
  kind: "oauth_private_key_jwt",
  client_id: "orno-ci",
  private_key: secret("MCP_SIGNING_KEY"),   // PEM text, RSA or EC
  algorithm: "ES256",
},
```

orno reads the token endpoint from the server's own OAuth metadata, fetches a token before the handshake, sends it as a `Bearer` header and fetches a new one before it expires. A server that publishes no OAuth metadata fails the startup, and no credential is sent. `resource` defaults to the server url, and `audience` (JWT only) to the issuer in the metadata.

The key must match `algorithm`: `RS256`, `RS384` or `RS512` for an RSA key, `ES256` or `ES384` for an EC key. A PEM key has several lines, so supply it through the process environment. A `--secrets-file` line cannot hold it. The assertion header carries `alg` and `typ` but no `kid`, so an identity provider that looks keys up by `kid` or certificate thumbprint may reject it. Only the client-credentials grant exists here: no browser login and no per-user tokens.

The `oauth_*` kinds need the orno-core `mcp-auth` cargo feature. It is on by default and always on in the `orno` CLI. An embedder that builds orno-core without it can still validate such a pipeline, but `RmcpClient::new_http` refuses the server with a handshake error that names the server, the auth kind and the missing feature. `bearer`, `basic` and plain headers work without it.

**A custom header on an http server:**

```js
headers: { "X-API-Key": secret("SCANNER_TOKEN"), "X-Source": "orno-ci" },
```

Static header values are kept as written, but a literal credential belongs behind a handle.

**An environment variable for a stdio server:**

```js
env: { GITHUB_TOKEN: secret("GITHUB_TOKEN") },
```

The child gets `PATH` and these entries and nothing else, so list every variable the server needs.

Use `auth` and let orno build the `Bearer`, `Basic` or OAuth value. Setting `auth` and an `Authorization` header together is a validation error.

### What gets redacted

Handle values are always redacted. Literals are redacted too, but a handle is still the better place for a credential:

- every literal http `headers` value and `auth` token or password, plus the `user:password` pair a `basic` login sends as base64;
- a literal stdio `env` value (or a command `env` value) whose name looks like a credential, such as `GITHUB_TOKEN`, `DB_PASSWORD` or `AWS_SECRET_ACCESS_KEY`;
- a literal `env` value shaped like a token under any name: at least 16 characters that mix letters and digits, or a URL with a `user:password@` part.

So an error from the server that echoes `GITHUB_TOKEN` shows `***` in its `mcp_tool_call_completed` excerpt. Ordinary settings such as `DEBUG: "1"` or `REGION: "eu-west-1"` stay visible. `orno plan` masks the same values, and `orno validate` warns about a literal under a credential name so you can move it to `secret("NAME")`.

## Run behavior

At run start, before `run()`:

1. For each server some agent lists in `allowed_tools`, orno spawns the process, or connects, and sends `initialize` then `tools/list`, all within `startup_timeout_secs` and within what is left of the run's `budget.timeout_secs`. A declared server no agent lists is not started; `orno validate` warns about it. Startup time counts against `budget.timeout_secs`.
2. It resolves each agent's wildcard against that list once. A tool the server adds mid-run is not exposed. The next run picks it up.
3. At run end it shuts down the connections within a five-second grace period and reaps stdio children. If startup fails or is cancelled, it also drains the sessions that already started.

Concurrent agents can call tools over the same server connection. Tool results keep the server's text and append `structuredContent` as JSON when the text does not already contain the same value. orno drains stdio stderr throughout the connection. Debug logging records a bounded prefix for oversized lines, or only byte counts when the run has a privacy policy.

Events show it: `mcp_server_starting`, `mcp_server_handshaked`, then per call `mcp_tool_call_sent` and `mcp_tool_call_completed`, and at the end `mcp_server_shutting_down` and `mcp_server_exited`. Managed runs drain servers before `run_finished`. Shutdown events can follow it when replay preserves a legacy recording’s order. See [events](../reference/events.md#mcp-events).

## Failure modes

| Failure                                     | What you see                                                                                           |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| A server fails to spawn or handshake        | The run ends before `run()` with `run_finished.ok: false` and `error.kind: "mcp_server_failed"` naming the server, exit code `1`. |
| A server does not finish starting in time   | The same, with a `reason` naming the limit, such as ``MCP server `scanner` did not start within 30s (`startup_timeout_secs`)``, or `` (`budget.timeout_secs`)`` when the run's wall clock ran out first. |
| A server crashes mid-run                    | An `mcp_server_crashed` event with the `reason`. The calling agent fails.                              |
| A tool reports `isError: true`              | `mcp_tool_call_completed` with `ok: false`. The model gets `error: ...` and the loop continues.        |
| A call gets no reply within its limit: `call_timeout_secs`, `mcp_defaults.call_timeout_secs` or 30, cut to what is left of `budget.timeout_secs` | `mcp_tool_call_completed` with `ok: false`. orno cancels the call on the server, and the model gets a `timeout` error saying ``MCP tool call timed out after 30s`` and that the call may have partly run. The loop continues. |
| A call starts after the run's `budget.timeout_secs` has run out | Nothing is sent: no `mcp_tool_call_sent` or `mcp_tool_call_completed` event. The model gets a `timeout` error saying ``MCP tool call was not sent: the run's time budget ran out``. The loop continues. |
| The transport drops mid-call                | `mcp_tool_call_completed` with `ok: false`. The agent call fails, and `run()` catches an `OrnoError` with `kind: "executor_error"`. |
| A blocked `url` (non-loopback `http`, or a literal private, link-local or metadata IP) | Validation error. |

To handle a flaky server in the script, catch the call's `OrnoError`:

```js
try {
  report = await ctx.agent.auditor(prompt);
} catch (e) {
  if (e.kind !== "executor_error") throw e;
  console.warn("auditor failed:", e.error);
}
```

## Trust

A server's own claim that a tool is read-only is not trusted; only the `effect` you declare counts. If you do not trust a server, do not declare it: orno will not start it. A server under your control with bearer auth, plus a short explicit tool list, is the strictest setup. See [Security › MCP server trust](../security.md#mcp-server-trust).

## See also

- [Use external tools](use-external-tools.md). Recipes for search, GitHub, Playwright, fixed
  API requests, and approvals.
- [Pipeline JS › mcp_servers](../reference/pipeline-js.md#mcp_servers): every field.
- [Tools › `mcp.<server>.<tool>`](../reference/tools.md#mcpservertool), and [effect classes](../reference/tools.md#effect-classes).
- [Pass secrets](pass-secrets.md).
- [`examples/mcp-http-demo`](../../examples/mcp-http-demo/README.md): an http server with `--record` and `orno replay`.
