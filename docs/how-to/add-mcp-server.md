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
          // Every MCP tool counts as both mutating and networked.
          allow_mutations: true,
          allow_network: true,
          on_parse_error: "fail",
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
- Both: `call_timeout_secs` (per `tools/call`, default 30). The handshake allows 30 s.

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

## Grant both effects

The policy above sets `allow_mutations: true` and `allow_network: true`. Every MCP tool has the effect class `MutationsAndNetwork` whatever the server advertises, because orno cannot inspect a server's per-tool behavior. Without both flags, validation rejects the `mcp.*` entry.

Narrow the grant with the entry list, not the flags: name the specific tools, not a wildcard. A model that calls a tool outside `allowed_tools` ends the call with an error. See [tools](../reference/tools.md#mcpservertool).

`roots` and `allowed_domains` do not confine an MCP server, which runs outside them. Only URLs inside a tool's arguments are checked, and `orno validate` warns when you combine the two:

```
warning: agent `auditor` lists MCP tools but declares `roots`/`allowed_domains`; MCP servers run out of process and only URLs in their arguments are gated
```

## Pass credentials

Declare the name in `export const secrets` and place the handle where the server needs it. See [pass secrets](pass-secrets.md) for how values are supplied and redacted.

**Bearer or basic token on an http server:**

```js
auth: { kind: "bearer", token: secret("SCANNER_TOKEN") },
```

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

A handle replaces the whole value, so use `auth.kind: "bearer"` and let orno add the `Bearer` prefix. `auth: { kind: "basic", ... }` passes validation but fails at the handshake, since it is not supported yet.

## Run behavior

At run start, before `run()`:

1. orno spawns the process, or connects, and sends `initialize` then `tools/list`.
2. It resolves each agent's wildcard against that list once. A tool the server adds mid-run is not exposed. The next run picks it up.
3. At run end it shuts the server down, and reaps a stdio child's process group.

Events show it: `mcp_server_starting`, `mcp_server_handshaked`, then per call `mcp_tool_call_sent` and `mcp_tool_call_completed`, and at the end `mcp_server_shutting_down` and `mcp_server_exited`. Shutdown events can follow `run_finished`. See [events](../reference/events.md#mcp-events).

## Failure modes

| Failure                                     | What you see                                                                                           |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| A server fails to spawn or handshake        | The run ends before `run()` with `run_finished.ok: false` and no `error`, exit code `1`. Read stderr and the `mcp_server_*` events to see which server. |
| A server crashes mid-run                    | An `mcp_server_crashed` event with the `reason`. The calling agent fails.                              |
| A tool reports `isError: true`              | `mcp_tool_call_completed` with `ok: false`. The model gets `error: ...` and the loop continues.        |
| A call gets no reply in `call_timeout_secs`, or the transport drops | `mcp_tool_call_completed` with `ok: false`. The call fails, and `run()` catches an `OrnoError` with `kind: "executor_error"`. |
| `auth: { kind: "basic" }`                   | Validates, then fails at the handshake.                                                                |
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

A server's own claim that a tool is read-only is not trusted. If you do not trust a server, do not declare it: orno will not start it. A server under your control with bearer auth, plus a short explicit tool list, is the strictest setup. See [Security › MCP server trust](../security.md#mcp-server-trust).

## See also

- [Pipeline JS › mcp_servers](../reference/pipeline-js.md#mcp_servers): every field.
- [Tools › `mcp.<server>.<tool>`](../reference/tools.md#mcpservertool), and [effect classes](../reference/tools.md#effect-classes).
- [Pass secrets](pass-secrets.md).
- [`examples/mcp-http-demo`](../../examples/mcp-http-demo/README.md): an http server with `--record` and `orno replay`.
