# Tools reference

Every tool an agent can call routes through a `ToolHandler` impl. Each handler declares:

- A canonical **name** (the string used in `allowed_tools` and the LLM's tool-call request).
- A **description** the LLM sees.
- A **JSON Schema** for arguments, generated from the handler's `*Args` struct via `schemars`.
- A declared **effect class** that `LoopAgent` checks against the agent's `policy` before dispatch.

This page documents the eight builtin tools, the synthetic `subagent.<name>` tool, and the wire form for MCP-advertised tools. The policy fields that gate them are in [Pipeline JS › policy](pipeline-js.md#policy).

An agent only gets the tools listed in its `allowed_tools`. Omitting the field is the same as `[]`: the model is offered no tools, and any tool call ends the call with a `tool_denied` failure whose `reason_code` is `not_listed`. The one exception is `Respond`, offered whenever the agent declares `output_schema`.

## Effect classes

| Class                 | Meaning                                                                                                        | Required policy fields                          |
| --------------------- | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `ReadOnly`            | No filesystem, process, or network mutations. Pure side-effect-free reads.                                     | none                                            |
| `Mutations`           | Mutates local state (filesystem, processes). Does not initiate network requests.                                | `allow_mutations: true`                         |
| `Network`             | Issues network requests (read or write). Does not mutate local state.                                           | `allow_network: true` + domain rules            |
| `MutationsAndNetwork` | Both mutations and network. Used by `Bash` (a shell command can do anything) and by every MCP tool.             | both `allow_mutations` and `allow_network`      |
| `ContextSelf`         | Writes the call's own `state`, returned to the script as `AgentResult.state`. Does not imply external mutation.  | `allow_context_writes: true`                    |

A tool whose effect class is not satisfied by the active `AgentPolicy` is denied **before** dispatch, so the handler's `invoke` is never called. The denial fires `Event::ToolDenied` and feeds a `denied: ...` string back to the model as the tool's result, and the loop continues. This is non-terminal by design. Strict-mode termination is reserved for a name that was not in `allowed_tools` at all: the call fails with `tool_denied` and `reason_code: not_listed`.

## Limits at a glance

| Tool       | Limits                                                                                                                       |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `Bash`     | `timeout_secs` 1 to 600 (default 60). Each stream keeps 256 KiB from its start and 32 KiB from its end in memory, and saves up to 64 MiB to a file when [spill](#oversized-output) is on. `cwd` only with non-empty `roots`. |
| `Read`     | One call returns at most 10 MiB, and no more than fits in `policy.max_tool_output_bytes`. Requires non-empty `roots`.          |
| `Grep`     | 200 matches by default, at most 2000. Context 0 to 10 lines. Files over 10 MiB skipped. Lines clipped at 500 bytes. Requires non-empty `roots`. |
| `Glob`     | `max_results` 1 to 2000 (default 2000). Requires non-empty `roots`.                                                           |
| `Edit`, `Write` | Require non-empty `roots`. An existing target keeps its permissions, a new file gets the umask default. `Edit` refuses files over 10 MiB. |
| `WebFetch` | `timeout_secs` 1 to 600 (default 30). 1 MiB response body, read before any markdown conversion. At most 5 redirect hops.       |
| `SetState` | Serialized `state` at most `--stderr-tail-bytes` (default 2 KB).                                                              |
| every tool | A result over `policy.max_tool_output_bytes` (default 256 KiB) is saved to a [spill file](#oversized-output) and cut to a head-and-tail excerpt. Without a file the excerpt alone is returned. |

## Recoverable and terminal tool errors

A tool failure the model can act on is **recoverable**: the loop feeds it back as a tool result of the form `error: <message>` and keeps going. Everything else is **terminal** and ends the node with `AgentError::Tool`.

| Recoverable kind | Raised by                                                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `not_found`      | A path that does not exist, or a `Bash` `cwd` that is missing or not a directory.                                                           |
| `invalid_data`   | A file whose content a tool cannot use, such as an `Edit` target over 10 MiB.                                                               |
| `timeout`        | `Bash` (the message includes partial output), `WebFetch`, or an MCP call past `call_timeout_secs`.                                          |
| `no_match`       | `Edit` with zero or several matches.                                                                                                        |
| `invalid_input`  | Arguments that parse but name a value the tool cannot use: a bad regex or glob, `timeout_secs`, `max_results` or context out of range, `Read` `offset` or `limit` of 0, a bad `SetState` key or an oversize `SetState` write, an `Edit` that cannot apply, `Write` with `overwrite: false` onto an existing file, an MCP server that answers JSON-RPC `-32602`. Does not count against `max_parse_retries`. |
| `unreachable`    | `WebFetch` cannot reach the host: bad URL, connect failure, too many redirects.                                                             |
| `tool_reported`  | An MCP result with `isError: true`.                                                                                                         |

Terminal failures:

- **`ToolError::Denied`**: path-jail and policy denials from inside a handler, `WebFetch` URL and redirect checks included.
- **`ToolError::Invocation`**: internal failures such as spawn errors, a `WebFetch` address refused at connect time, a redirect without a usable `Location`, and MCP transport errors.
- **`ToolError::InvalidArgs`**: arguments that do not deserialize (malformed JSON, a missing or unknown field, a wrong type, a negative number). `max_parse_retries` can feed these back: the allowance is per agent run, and the parse error after it terminates with `ParseFailed`.

Effect-class and domain denials by the loop itself are a third path: a `denied: ...` result plus `tool_denied`, never terminal. Every refusal, terminal or not, emits one `tool_denied` event with a [`reason_code`](events.md#tool_denied). See [errors.md](errors.md#toolerror) for the types.

## Builtin tools

### `Bash`

Run a shell command via `/bin/sh -c`. Its effect class is **`MutationsAndNetwork`**: a shell can edit files and reach the network, so both flags must be on.

| Field          | Type    | Required | Default | Description                                                                                   |
| -------------- | ------- | -------- | ------- | --------------------------------------------------------------------------------------------- |
| `command`      | string  | yes      | —       | Shell command to execute.                                                                     |
| `timeout_secs` | integer | no       | `60`    | Per-call wall-clock cap, 1 to 600. A value outside the range is a recoverable `invalid_input` error. |
| `cwd`          | string  | no       | `roots[0]` | Working directory, resolved inside `policy.roots[0]`. Denied when `roots` is empty, and a path that is missing or not a directory is a recoverable `not_found`. Without it the shell starts in `roots[0]`, or in orno's working directory when `roots` is empty. |

Output that fits `policy.max_tool_output_bytes` is a single string: `exit_code: <n>\nstdout:\n<stdout>\nstderr:\n<stderr>`. When a signal kills the child, it reports `exit_code: signal (signal: <n>)`. A non-zero exit is **not** an error: it shows up in the tool result and the loop continues. Timeouts are recoverable: the model gets `error: command timed out after <n>s` followed by the partial stdout and stderr.

Output over the cap keeps the start and the end of each stream, because the end is where a stack trace or a summary line sits. The layout changes to `exit_code: <n>\nstderr:\n<excerpt>\nstdout:\n<excerpt>`, with `stderr` first and `[… <n> bytes omitted …]` where a stream was cut. When both streams are long, `stderr` is guaranteed 40% of the room, so a build log on `stdout` cannot push the error out. A timeout message uses the same layout.

When [spill](#oversized-output) is on, each stream is also saved in full while the command runs, and the result ends with one line per saved stream:

```text
exit_code: 2
stderr:
error: build failed
stdout:
Compiling orno-core v2.1.0
[… 812344 bytes omitted …]
test result: FAILED
stdout saved in full at /tmp/orno-run_01J.../builder#1/call_7.stdout (820105 bytes)
stderr saved in full at /tmp/orno-run_01J.../builder#1/call_7.stderr (19 bytes)
```

The files are `<call_id>.stdout` and `<call_id>.stderr` next to the other spill files. Each holds at most 64 MiB. Past that the pipe is still drained, the file ends with `[orno: output truncated at <cap> bytes; <n> more bytes were not saved]`, and the saved line adds `the file stops after <n> bytes`. Secrets are redacted as the bytes stream in. When the output fits, no file is left behind, and a file the result does not mention is deleted. Under a [`pii` middleware policy](middleware.md) no stream files are written.

The shell starts with a cleared environment holding only `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM`, so provider keys are not visible to it. It runs in its own process group, and the group is killed when the command exits, times out, or is cancelled. A background process the command started does not outlive it.

A shell reaches any host and path, so `allowed_domains` and `roots` do not bind it. Validation rejects an agent that lists `Bash` with either set unless `policy.unconfined_shell: true` acknowledges that, or a `policy.sandbox` covers it: every `rw` path absolute and inside `roots`, and `network: false` when `allowed_domains` is set. With a sandbox the shell runs under bubblewrap and starts in `cwd` or else `roots[0]`. See [Security](../security.md#bubblewrap-sandbox). The run refuses to start when `bwrap` is missing.

```json
{ "command": "git diff --stat HEAD~1..HEAD", "timeout_secs": 10 }
```

### `Read`

Read a file, or a window of its lines. The effect class is **`ReadOnly`**, and the tool is jailed to `policy.roots` (required, non-empty). An absolute path must sit inside some root, and a relative path resolves against `roots[0]`. A path outside every root, or a symlink leading out of them, is denied.

| Field    | Type    | Required | Default            | Description                              |
| -------- | ------- | -------- | ------------------ | ---------------------------------------- |
| `path`   | string  | yes      | —                  | File path to read.                       |
| `offset` | integer | no       | `1`                | 1-based line number to start from.       |
| `limit`  | integer | no       | as many as fit     | Maximum number of lines to return.       |

Returns the text of the requested lines, decoded lossily so invalid UTF-8 never fails the call. Line endings are kept as they are in the file. Output never exceeds 10 MiB, or what fits in `policy.max_tool_output_bytes` (default 256 KiB) with room for a marker, so the loop never has to cut or [spill](#oversized-output) it.

When the file goes on past the returned lines, the output ends with a marker naming the next offset:

```text
[showing lines 1-4210; the file continues, read on with offset=4211]
```

A single line longer than the budget comes back as its first bytes, followed by `[line <n> truncated to its first <bytes> bytes; read on with offset=<n+1>]`. An `offset` past the last line returns `[offset <n> is past the end of the file, which has <lines> lines]`. An `offset` or `limit` of `0` is a recoverable `invalid_input` error. A missing path is a recoverable `not_found` error. FIFOs, devices and directories are rejected instead of read.

```json
{ "path": "src/main.rs", "offset": 200, "limit": 100 }
```

### `Edit`

Replace text in a file, either one edit or an ordered batch. The effect class is **`Mutations`**, and the file is jailed to `policy.roots`, with the same multi-root resolution as `Read`.

| Field         | Type    | Required | Default | Description                                                                                         |
| ------------- | ------- | -------- | ------- | --------------------------------------------------------------------------------------------------- |
| `path`        | string  | yes      | —       | File path to edit.                                                                                  |
| `old_string`  | string  | with `new_string` | — | Text to replace. Must be unique unless `replace_all` is set. Not allowed together with `edits`.   |
| `new_string`  | string  | with `old_string` | — | Replacement text. Not allowed together with `edits`.                                              |
| `replace_all` | boolean | no       | `false` | Replace every occurrence of `old_string` instead of requiring exactly one.                          |
| `edits`       | array   | no       | —       | Ordered `{ old_string, new_string, replace_all? }` steps. Not allowed together with the single-edit fields. |

Without `replace_all`, `old_string` must occur **exactly once**. Zero or several occurrences are a recoverable `no_match` error, returned to the model as `error: ...` while the loop continues. A miss message tries to say why: it flags a CRLF/LF mismatch, whitespace that differs in indentation or spacing, or else names the nearest line that contains the first line of `old_string`. A multiple match reports the count.

`edits` applies every step in order to one in-memory copy, so a later step sees the result of an earlier one, and the file is written once. If any step fails, nothing is written, and the message is prefixed `edits[<i>]:`. Combining `edits` with `old_string`, `new_string` or `replace_all`, an empty `edits`, an empty `old_string`, and a step whose `old_string` equals its `new_string` are recoverable `invalid_input` errors. Omitting `old_string` or `new_string` without `edits` is `ToolError::InvalidArgs`.

A file over 10 MiB is a recoverable `invalid_data` error and is left untouched. The file's permissions are preserved. On success the result names the file and where it changed:

```text
Edited /work/repo/Cargo.toml (replaced 1 occurrence; first change at line 3)
Edited /work/repo/src/lib.rs (replaced 4 occurrences across 2 edits; first change at line 12)
```

```json
{
  "path": "Cargo.toml",
  "old_string": "version = \"0.0.1\"",
  "new_string": "version = \"0.1.0\""
}
```

```json
{
  "path": "src/lib.rs",
  "edits": [
    { "old_string": "old_name", "new_string": "new_name", "replace_all": true },
    { "old_string": "// FIXME", "new_string": "" }
  ]
}
```

### `Write`

Write content to a file. The effect class is **`Mutations`**, and the path is jailed to `policy.roots` with the same multi-root resolution as `Read`. Parent directories are created only inside a root.

| Field       | Type    | Required | Default | Description                                                                 |
| ----------- | ------- | -------- | ------- | --------------------------------------------------------------------------- |
| `path`      | string  | yes      | —       | File path. Parent directories created as needed.                            |
| `content`   | string  | yes      | —       | Content to write.                                                           |
| `overwrite` | boolean | no       | `true`  | When `false`, an existing file is a recoverable `invalid_input` error instead of being replaced. |

On success the result is `Created <path> (<N> bytes)` for a new file and `Overwrote <path> (<N> bytes)` for a replaced one. The content is staged in a sibling temp file and renamed into place, so a reader never sees a half-written file, and with `overwrite: false` the rename fails rather than clobber a file a concurrent writer just created. An existing target keeps its permissions. A new file gets the umask-derived default, the mode `touch` would give it.

```json
{ "path": "out/report.md", "content": "# Report\n...", "overwrite": false }
```

### `Grep`

Search file contents with a regular expression. It is **`ReadOnly`** and jailed to `policy.roots` like `Read`.

| Field              | Type    | Required | Default      | Description                                                                                          |
| ------------------ | ------- | -------- | ------------ | ---------------------------------------------------------------------------------------------------- |
| `pattern`          | string  | yes      | —            | Regular expression in [Rust `regex` syntax](https://docs.rs/regex/latest/regex/#syntax). Must not be empty. |
| `path`             | string  | no       | `roots[0]`   | File or directory to search. Relative paths resolve against `roots[0]`.                              |
| `glob`             | string  | no       | —            | Only search files matching this glob. A pattern without `/` (`*.rs`) matches the file name at any depth. |
| `case_insensitive` | boolean | no       | `false`      | Match case-insensitively.                                                                            |
| `max_results`      | integer | no       | `200`        | Matching lines to return (files in the other output modes), 1 to 2000. Larger values are clamped to 2000. |
| `output_mode`      | string  | no       | `content`    | `content`: matching lines. `files_with_matches`: one path per file. `count`: `path:N` per file.      |
| `before`           | integer | no       | `0`          | Lines of context before each match, 0 to 10. `content` mode only.                                    |
| `after`            | integer | no       | `0`          | Lines of context after each match, 0 to 10. `content` mode only.                                     |
| `context`          | integer | no       | `0`          | Context before and after, 0 to 10. `before` and `after` override it. `content` mode only.           |
| `multiline`        | boolean | no       | `false`      | Let the pattern match across lines (`.` matches a newline, `^` and `$` match at line boundaries). Each match is reported on the line where it starts. |
| `include_hidden`   | boolean | no       | `false`      | Search hidden files and directories. `.git` is never entered.                                        |
| `no_ignore`        | boolean | no       | `false`      | Do not honor `.gitignore` and `.ignore` files.                                                       |

In `content` mode the output is one `path:line:text` line per match, in path order. Context lines use `-` instead: `path-line-text`, and a `--` line separates groups that are not adjacent. Paths under `roots[0]` are relative to it, so they can be passed straight to `Read`. A match under another root is shown as an absolute path. `.gitignore` and `.ignore` files are honored even outside a git checkout, hidden files and directories are skipped, and symlinks are not followed. Files over 10 MiB are skipped, and so are binary files: a NUL byte in the first 8 KiB skips the file, and a later one stops the scan of it. A line longer than 500 bytes is clipped with a `[line truncated]` marker. With `multiline` the whole file is read into memory, which the 10 MiB limit bounds.

When the limit is hit the output ends with `[truncated: showing first <n> matches; ...]` (`files` in the other modes), and with no match it is `No matches found.`.

Each of these is a recoverable `invalid_input` error: an invalid or empty `pattern`, an invalid `glob`, `max_results: 0`, a context value over 10, and context fields combined with a non-`content` `output_mode`.

```json
{ "pattern": "TODO\\(", "glob": "*.rs", "path": "crates", "context": 2 }
```

```json
{ "pattern": "unsafe", "output_mode": "count", "include_hidden": true }
```

### `Glob`

List files whose path matches a glob. It is **`ReadOnly`** and jailed to `policy.roots` like `Read`.

| Field            | Type    | Required | Default    | Description                                                                                  |
| ---------------- | ------- | -------- | ---------- | -------------------------------------------------------------------------------------------- |
| `pattern`        | string  | yes      | —          | Glob matched against paths relative to `path`, such as `**/*.rs`. `*` does not cross `/`.     |
| `path`           | string  | no       | `roots[0]` | Directory to search. Relative paths resolve against `roots[0]`.                              |
| `include_dirs`   | boolean | no       | `false`    | Also list directories, with a trailing `/`. The search directory itself is never listed.     |
| `include_hidden` | boolean | no       | `false`    | Search hidden files and directories. `.git` is never entered.                                |
| `no_ignore`      | boolean | no       | `false`    | Do not honor `.gitignore` and `.ignore` files.                                               |
| `max_results`    | integer | no       | `2000`     | Paths to return, 1 to 2000. Unlike `Grep`, a value outside the range is an error, not clamped. |

Returns matching paths, one per line, sorted, with the same path display, ignore-file, hidden-file and symlink rules as `Grep`. Output past `max_results` is followed by `[truncated: showing first <max_results> of <n> matches; ...]`. With no match it is `No files matched.`. Glob raises a recoverable `invalid_input` error for an invalid `pattern` or an out-of-range `max_results`.

```json
{ "pattern": "**/*.toml", "path": "crates", "include_dirs": true }
```

### `WebFetch`

HTTP GET a URL, with effect class **`Network`**. Domain policy (`allowed_domains` / `blocked_domains`) is checked by `LoopAgent` before dispatch and again inside the handler.

| Field          | Type    | Required | Default    | Description                              |
| -------------- | ------- | -------- | ---------- | ---------------------------------------- |
| `url`          | string  | yes      | —          | Absolute `http` or `https` URL to fetch. |
| `timeout_secs` | integer | no       | `30`       | Per-request cap, 1 to 600. A value outside the range is a recoverable `invalid_input` error. |
| `format`       | string  | no       | `markdown` | `markdown` converts an HTML page to markdown, `raw` returns the body as served. |

Returns `status: <code>\ncontent-type: <type>\n\n<body>`. Bodies are capped at 1 MiB, measured on the downloaded body before any conversion, and oversized responses get a trailing `\n[truncated at 1 MiB]` marker. A timeout is a recoverable `timeout` error, and a URL that does not parse, a connect failure (DNS, TCP or TLS) or more than 5 redirects is a recoverable `unreachable` error. Nothing is retried, and JavaScript is never executed. Every request sends `User-Agent: orno/<version>`, which APIs such as GitHub's require.

With `format: "markdown"`, a response whose content type is `text/html` or `application/xhtml+xml` is converted with [`htmd`](https://crates.io/crates/htmd). The tags `script`, `style`, `noscript`, `nav`, `header`, `footer`, `svg`, `iframe` and `template` are dropped with their content. Any other content type (JSON, plain text) comes back unchanged, and so does everything with `format: "raw"`. If the converter rejects a page, the body follows a `[markdown conversion failed (<error>); raw body follows]` line.

Redirects are followed by a manual loop of at most 5 hops. Every hop, not just the first URL, is re-checked against the scheme, the domain lists and the blocked-address ranges, and a denied hop fails the call as a terminal error. Exceeding the hop limit is the recoverable `unreachable` case above. The client ignores `HTTP_PROXY` / `HTTPS_PROXY`, and DNS answers are filtered at connect time, so a name that resolves to a loopback, private, link-local or metadata address cannot be dialed even after an allowlist match.

```json
{ "url": "https://api.github.com/repos/anthropics/orno", "timeout_secs": 10, "format": "raw" }
```

### `SetState`

Write a single top-level key of the call's `state`. This is effect class **`ContextSelf`**, gated by `policy.allow_context_writes`, which is off by default.

| Field   | Type        | Required | Default   | Description                                                                |
| ------- | ----------- | -------- | --------- | -------------------------------------------------------------------------- |
| `key`   | string      | yes      | —         | Identifier matching `^[A-Za-z_][A-Za-z0-9_]*$`. Single-level only.          |
| `value` | JSON value  | yes      | —         | Any JSON value. For `append` it is the element to push, for `merge` it must be an object. |
| `mode`  | string      | no       | `replace` | How `value` meets the key's prior value: `replace`, `append` or `merge`.   |

Semantics:

- **Single-level keys only.** `key: "result"` is valid, `key: "deeply.nested"` is not. A bad key is a recoverable `invalid_input` error.
- **Modes.** `replace` overwrites the key wholesale. `append` pushes `value` onto the array at the key, creating the array when the key is absent. `merge` shallow-merges the object `value` into the object at the key, creating it when absent, and a top-level field in `value` replaces the same field in the stored object. `append` onto a non-array and `merge` with a non-object, or onto a non-object, are recoverable `invalid_input` errors.
- **Bounded.** After every write the whole `state` is re-serialized and compared against the `--stderr-tail-bytes` cap. An oversized write is a recoverable `invalid_input` error and is rolled back, so the prior state survives. The model is told this run's cap in the tool description.
- **Redacted on storage.** Secret values in the payload are replaced with `***` before storing. A `key` that itself contains a secret blocks the call.
- **Per call.** The script reads the result as `AgentResult.state` (`{}` when nothing was written): `const { severity } = (await ctx.agent.triager(p)).state`.

On success the tool echoes the stored value: ``ok: wrote `verdict` = {...}``. With `append` and `merge` that is the combined value, not just the new element.

```json
{ "key": "verdict", "value": { "approved": true, "blockers": [] } }
```

```json
{ "key": "findings", "value": { "file": "src/a.rs", "line": 12 }, "mode": "append" }
```

## Synthetic tools

### `subagent.<name>`

Delegate a sub-task to a child agent loop. `subagent.<name>` takes its effect class from the **child's** declared effects: a read-only child handler has effect `ReadOnly`, a network-capable child has `Network`, and so on. Pipeline-load enforcement guarantees the child is no more permissive than the parent on `allow_mutations` / `allow_network`, so this composition is sound.

| Field    | Type   | Required | Default | Description                                                                                |
| -------- | ------ | -------- | ------- | ------------------------------------------------------------------------------------------ |
| `prompt` | string | yes      | —       | First user message of the child loop.                                                     |

The parent model sees the child's [`description`](pipeline-js.md#agents) from the spec, up to 1 KiB, as the tool description. Without one the parent gets a generic delegation text, the same for every child. Set it when a parent can pick between several children.

Wire-form name: `subagent_<name>` (dots collapsed to underscores for provider compatibility). `allowed_tools` and event logs use the dotted form.

The child runs a fresh loop with its own configuration from `agents.<name>` in the spec. Recursion is bounded by `policy.max_subagent_depth` on the **parent**. A depth-exhausted dispatch fires `Event::SubagentDepthExceeded`, never enters the child, and feeds a denial string back to the parent. `max_total_tokens` and `max_tool_calls` cover the whole tree: the child's spend and tool calls count against the root and every ancestor. Iterations stay per loop. The call itself must be listed in the parent's `allowed_tools` like any other tool.

```js
reviewer: {
  allowed_tools: ["subagent.security_lens", "subagent.style_lens"],
  policy: { max_subagent_depth: 1 /* ... */ },
},
```

```json
{ "prompt": "Review the diff for SQL injection risks." }
```

### `Respond`

Offered only to an agent that declares [`output_schema`](pipeline-js.md#output_schema), and never listed in `allowed_tools`. It has no effect class, so no `allow_*` flag applies. Its parameters are the schema itself. It counts toward `max_tool_calls` and fires `tool_call_recorded` like any tool.

A valid call ends the agent loop and its arguments become `AgentResult.json`. An invalid call returns the validation errors as the tool result, and a turn that ends in plain text gets one corrective user message. Both draw on the same budget of two corrections. The next failure ends the call with `output_schema_violation`.

A subagent whose config declares `output_schema` hands its parent the compact JSON string as the tool result.

### `mcp.<server>.<tool>`

Bridge to a tool advertised by an MCP server declared under `mcp_servers.<server>`. Every MCP tool has effect class **`MutationsAndNetwork`**. orno cannot inspect the server's per-tool semantics at registration time, and an MCP server is an arbitrary subprocess or remote service. Domain policy applies if the agent declares one, and the MCP transport call itself is treated as network.

Argument schema is whatever the server returns from its `tools/list` response, and orno forwards it verbatim to the model. Wire-form name on the LLM is `mcp_<server>_<tool>`.

Running past the server's `call_timeout_secs` is a recoverable `timeout` error, and a JSON-RPC `-32602` (invalid params) reply is a recoverable `invalid_input` error. An `isError: true` result is `tool_reported`. Other transport failures end the node.

A wildcard entry `mcp.<server>.*` in `allowed_tools` resolves to every tool the server advertises at handshake time. Listing a wildcard against a server that exists but lists zero tools is not an error. The agent just has no MCP tools available from that server.

```js
import { secret } from "orno";
export const secrets = ["GITHUB_TOKEN"];

// in plan():
mcp_servers: {
  github: {
    transport: "stdio",
    command: ["npx", "@modelcontextprotocol/server-github"],
    env: { GITHUB_TOKEN: secret("GITHUB_TOKEN") },
  },
},
agents: {
  triager: {
    allowed_tools: ["mcp.github.search_issues", "mcp.github.create_issue"],
    // ...
  },
},
```

## Oversized output

A result over `policy.max_tool_output_bytes` (default 256 KiB) is saved to a file, and the model gets a note and a head-and-tail excerpt in place of the full text. It can page through the file instead of losing the middle.

```text
[output is 1048576 bytes, over the 262144-byte limit; the full text is saved at /tmp/orno-run_01J.../reviewer#1/call_12.txt. Read it with Read offset/limit or Grep.]
<start of the output>
[… 786000 bytes omitted …]
<end of the output>
```

The last sentence of the note follows the agent's tools: `Read it with Read offset/limit or Grep`, `Page through it with Read offset/limit` or `Search it with Grep`.

- **When it is offered.** The agent lists `Read` or `Grep` in `allowed_tools`, because a path the agent cannot open is worse than an excerpt. A spec without agents creates no spill directory. Otherwise, and when the cap is too small to hold the note, or the file cannot be written, the model gets the excerpt alone: the head, a bare `…` and the tail. `LoopAgentConfig.spill` is `None` for an embedder that drives a `LoopAgent` without `ScriptRunner`, which also gets the excerpt alone.
- **Where.** `<tmp>/orno-<run_id>/<node_id>/<call_id>.txt`, with `<tmp>` the system temp directory (`$TMPDIR`, else `/tmp`). Directories are mode `0700`, files `0600`. In `node_id` and `call_id`, any character other than letters, digits, `_`, `-`, `#` and `.` becomes `_`. A `Bash` call also leaves `<call_id>.stdout` and `<call_id>.stderr` there, see [`Bash`](#bash).
- **Who can read it.** The node's directory is appended as a read-only root for `Read`, `Grep` and `Glob`, last, so relative paths still resolve against `roots[0]`. `Write`, `Edit` and `Bash` keep the agent's own roots, and the `roots` in the spec are not changed. Only the calling node's directory is added.
- **Redaction.** The text is redacted whole before it is cut or written, so a secret cannot survive in the file or straddle the cut of the excerpt. `Bash` streams are redacted as they are written.
- **Cleanup.** The run's directory is removed when `run()` ends, before `run_finished`, on a failed run too. A process that dies without cleaning up (a crash, `SIGKILL`) leaves it in the temp directory. A later run with the same id, such as a resume, replaces a leftover directory it owns.
- **Not spilled.** An MCP result under a `pii` [middleware](middleware.md) policy keeps a plain head cut and never gets a file.

## Tool dispatch flow

For every model-emitted tool call, the loop runs this sequence:

1. **Budget.** Charge one call against `max_tool_calls` (tree-wide). Going over budget raises `AgentError::BudgetExceeded` and terminates the node.
2. **Name lookup.** Is the tool name in `allowed_tools`? An unknown name raises `AgentError::UnknownToolCalled`, emits `tool_denied` with `reason_code: not_listed`, and terminates the node.
3. **Subagent depth.** A `subagent.<name>` call past `max_subagent_depth` emits `Event::SubagentDepthExceeded` and returns a denial result. The loop continues.
4. **Effect-class gate.** Does the tool's effect class match the active `AgentPolicy`? If not, the loop emits `Event::ToolDenied` with a reason, the denial is fed back to the model, and the loop continues.
5. **Domain check** (network-capable tools only, including MCP tools). Do the URLs in the arguments pass the scheme, `allowed_domains`, `blocked_domains` and blocked-address checks? Failing any of them emits `Event::ToolDenied` with the reason, and the loop continues.
6. **Invoke.** Call `ToolHandler::invoke(inv, args)`. Argument-parse failures (`ToolError::InvalidArgs`) end the node as `AgentError::ParseFailed`, except that the first `max_parse_retries` of them in an agent run are fed back to the model, and the next one terminates with `ParseFailed`. Each subagent is its own run with its own retry. Recoverable errors become `error: ...` results, and any other error terminates the node.
7. **Record.** Emit `Event::ToolCallRecorded` with redacted, head-truncated excerpts. After that the result is redacted and, when it exceeds `max_tool_output_bytes`, [spilled](#oversized-output) or cut to a head-and-tail excerpt before it joins the conversation.

`LoopAgent` pre-clears the effect class and domains, but handlers still enforce their own boundaries: the file tools check the root jail, `WebFetch` re-checks every redirect hop, and `Bash` confines `cwd`.

## See also

- [Pipeline JS › allowed_tools](pipeline-js.md#allowed_tools): the strings accepted, and what validation checks.
- [Pipeline JS › policy](pipeline-js.md#policy): which fields gate which tools.
- [Events](events.md): `tool_call_recorded`, `tool_denied`, and the MCP events.
- [Errors › `ToolError`](errors.md#toolerror): `Recoverable` and its [kinds](errors.md#recoverablekind), `Invocation`, `InvalidArgs`, `NotImplemented`, `Denied`.
