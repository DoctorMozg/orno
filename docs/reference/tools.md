# Tools reference

Every tool an agent can call routes through a `ToolHandler` impl. Each handler declares:

- A canonical **name** (the string used in `allowed_tools` and the LLM's tool-call request).
- A **description** the LLM sees.
- A **JSON Schema** for arguments, generated from the handler's `*Args` struct via `schemars`.
- Required **effects** that `LoopAgent` checks against the agent's `policy` before dispatch.

This page documents the eight builtin tools, the synthetic `subagent.<name>` tool, commands offered as `cmd.<name>` tools, SDK host functions offered as `callback.<name>` tools, and the wire form for MCP-advertised tools. The policy fields that gate them are in [Pipeline JS › policy](pipeline-js.md#policy).

An agent only gets the tools listed in its `allowed_tools`. Each declared name and its provider alias must be unique. Omitting the field is the same as `[]`: the model is offered no tools, and any tool call ends the call with a `tool_denied` failure whose `reason_code` is `not_listed`. The one exception is `Respond`, offered whenever the agent declares `output_schema`.

## Effects

| Class                 | Meaning                                                                                                        | Required policy fields                          |
| --------------------- | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `ReadOnly`            | No filesystem, process, or network mutations. Pure side-effect-free reads.                                     | none                                            |
| `Mutations`           | Mutates local state (filesystem, processes). Does not initiate network requests.                                | `allow_mutations: true`                         |
| `Network`             | Issues network requests (read or write). Does not mutate local state.                                           | `allow_network: true` + domain rules            |
| `MutationsAndNetwork` | Both mutations and network. Used by `Bash` (a shell command can do anything) and by MCP tools by default.       | both `allow_mutations` and `allow_network`      |
| `ContextSelf`         | Writes the call's own `state`, returned to the script as `AgentResult.state`. Does not imply external mutation.  | `allow_context_writes: true`                    |

A handler can require mutations, network access and context writes independently through `ToolEffects`. The legacy `ToolEffect` classes above map to those grants. The loop denies a call before invocation if a required grant is missing from the active `AgentPolicy`. The denial fires `Event::ToolDenied` and feeds a `denied: ...` string back to the model as the tool's result, and the loop continues. This is non-terminal by design. Strict-mode termination is reserved for a name that was not in `allowed_tools` at all: the call fails with `tool_denied` and `reason_code: not_listed`.

## Limits at a glance

| Tool       | Limits                                                                                                                       |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `Bash`     | `timeout_secs` 1 to 600 (default 60). 256 KiB captured per stream (stdout, stderr). `cwd` only with non-empty `roots`.        |
| `Read`     | One call returns at most 10 MiB, and no more than fits in `policy.max_tool_output_bytes`. Requires non-empty `roots`.          |
| `Grep`     | 200 matches by default, at most 2000. Files over 10 MiB skipped. Lines clipped at 500 bytes. Requires non-empty `roots`.      |
| `Glob`     | 2000 paths. Requires non-empty `roots`.                                                                                       |
| `Edit`, `Write` | Require non-empty `roots` and keep the target's permissions. `Edit` refuses files over 10 MiB.                              |
| `WebFetch` | `timeout_secs` 1 to 600 (default 30). 1 MiB response body. At most 5 redirect hops.                                           |
| `SetState` | Serialized `state` at most `--stderr-tail-bytes` (default 2 KB, 64 KB with `--verbose`).                                                              |
| `cmd.<name>` | The command's `timeout_secs`, cut short by the calling agent call's deadline. `--max-node-output-bytes` (default 8 MiB) captured per stream, as for `ctx.cmd`. |
| `callback.<name>` | The tool's `timeout_secs`, cut short by the calling agent call's deadline; without one, only that deadline. |
| every tool | Output entering the conversation is capped by `policy.max_tool_output_bytes` (default 256 KiB), head-truncated with an ellipsis. |

## Root modes

Each entry in `policy.roots` is `rw` or `ro`, and the mode decides what a tool may do there:

| Tool                    | In an `rw` root       | In an `ro` root                                                   |
| ----------------------- | --------------------- | ----------------------------------------------------------------- |
| `Read`, `Grep`, `Glob`  | allowed               | allowed                                                           |
| `Write`, `Edit`         | allowed               | denied with `reason_code: read_only_root`                         |
| `Bash` `cwd`            | allowed in `roots[0]` | allowed when the `ro` root lies in `roots[0]` (a `cwd` is a read) |
| sandboxed `Bash` writes | mounted writable      | mounted read-only                                                 |

The most specific root decides a path's mode: the deepest root that holds it, once symlinks are resolved.

- An `ro` root nested inside an `rw` root is read-only. An `rw` root nested inside an `ro` root is writable.
- That exception needs the nesting to be declared. An `rw` root whose resolved location lies in an `ro` root, while its declared path does not lie under that root's declared path, counts as read-only. A symlink made at run time therefore cannot open the `ro` root.
- An `rw` root declared under another root, whose resolved location has moved out of that root, decides nothing. A nested `rw` root that is itself a symlink to somewhere outside its parent root is not writable.
- A relative path resolves against `roots[0]`, and the root holding the result still decides.
- When the same directory is listed with both modes, `ro` wins.
- A path that no root holds is `outside_roots`.
- An `rw` root that does not exist yet decides nothing, so a write cannot create it inside an `ro` root.
- An `ro` root that does not exist yet still covers its own path, so a write cannot create it either. When that path runs through a dangling symlink, the root also covers the link's target.
- An `ro` root that cannot be located at all, such as one behind more than 40 dangling links, denies every write with `read_only_root`.
- A root with a `..` component, which only a policy built in code can hold, refuses every file-tool call with `invalid_path`. With `..`, the declared depth of a root would not match where it lands.

A sandboxed `Bash` gets a bind for every root its `sandbox` does not list: `--ro-bind` for an `ro` root, `--bind` for an `rw` one. Each call takes a root's mode from the rules above, so an `rw` root that counts as read-only gets `--ro-bind` and one that decides nothing gets no bind. Each call also refuses, with `sandbox_unavailable`, a `sandbox` `rw` path that resolves inside an `ro` root, or one that reaches an `ro` root through a symlink, unless it lies in an `rw` root declared inside that `ro` root. It also refuses a `sandbox` `rw` path reached through a symlink that resolves outside every writable root, which covers a parent's `ro` root that a subagent does not hold. An `rw` root the `sandbox` lists keeps the listed mode. An `ro` root is always bound read-only, even when the `sandbox` lists it under `rw`. Derived binds never make Bash's write surface wider than the `sandbox` lists: an `rw` root that holds a listed path is bound read-only, so only the listed `rw` paths are writable in it, and an `rw` root inside a listed path gets no bind of its own. Binds are mounted shallowest first, so a deeper path always lands on top: an `ro` root or `ro` path inside a writable one stays read-only. Every directory above an `ro` path, up to the outermost writable mount holding it and across nested `rw` mounts, is also mounted writable in place, which leaves it as writable as before but means Bash cannot rename it to move the read-only mount away and fill the root's path. A path listed with both modes is mounted read-only. An `ro` root reached through a symlink that sits in a writable mount, either the root itself or one of its parent directories, refuses the call with `sandbox_unavailable`: the read-only bind lands on the link's target, so Bash could replace the link and write under the root's path. A root or `sandbox` path with a `..` component also refuses the call with `sandbox_unavailable`, before any bind is ordered.

Without a `sandbox`, a `Bash` call next to an `ro` root is denied with `read_only_root`. Validation already rejects that policy; the call-time check covers a policy built in code.

## Recoverable and terminal tool errors

A tool failure the model can act on is **recoverable**: the loop feeds it back as a tool result of the form `error: <message>` and keeps going. Everything else is **terminal** and ends the node with `AgentError::Tool`.

| Recoverable (returned to the model)                                              | Terminal (node fails)                                                              |
| -------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| A missing file (`not_found`), or a directory given to `Read` or non-UTF-8 content a tool cannot use (`invalid_data`) | Path-jail and policy denials from inside a handler, `WebFetch` URL and redirect checks included (`ToolError::Denied`) |
| `Bash`, `WebFetch`, `cmd.<name>`, `callback.<name>` or MCP call timeout (`timeout`), where the `Bash` and `cmd.<name>` messages include partial output | Internal failures (`ToolError::Invocation`): spawn errors, connect-time address refusals, an MCP connection dropped mid-call, an SDK host gone while a `callback.<name>` call waits |
| `Edit` with zero or several matches (`no_match`)                                  | Oversize `SetState` (`ToolError::StateTooLarge`)                                    |
| MCP result with `isError: true`, a `cmd.<name>` that exits non-zero or is killed, or a `callback.<name>` function that raises (`tool_reported`) | Malformed arguments (`ToolError::InvalidArgs`), unless `max_parse_retries` feeds it back (the allowance is per agent run, and the parse error after it terminates with `ParseFailed`) |

Effect-class and domain denials by the loop itself are a third path: a `denied: ...` result plus `tool_denied`, never terminal. Every refusal, terminal or not, emits one `tool_denied` event with a [`reason_code`](events.md#tool_denied). See [errors.md](errors.md#toolerror) for the types.

## Builtin tools

### `Bash`

Run a shell command via `/bin/sh -c`. Its effect class is **`MutationsAndNetwork`**: a shell can edit files and reach the network, so both flags must be on.

| Field          | Type    | Required | Default | Description                                                                                   |
| -------------- | ------- | -------- | ------- | --------------------------------------------------------------------------------------------- |
| `command`      | string  | yes      | —       | Shell command to execute.                                                                     |
| `timeout_secs` | integer | no       | `60`    | Per-call wall-clock cap, 1 to 600. A value outside the range is a terminal `ToolError::Invocation`. |
| `cwd`          | string  | no       | `roots[0]` | Working directory, resolved inside `policy.roots[0]` as a read. Denied when `roots` is empty. Without it the shell starts in `roots[0]`, or in orno's working directory when `roots` is empty. |

Output is a single string: `exit_code: <n>\nstdout:\n<stdout>\nstderr:\n<stderr>`. When a signal kills the child, it reports `exit_code: signal (signal: <n>)`. Each stream is capped at 256 KiB, and when a cap fires a `[stdout truncated at 262144 bytes]` line (likewise for stderr) is prepended. A non-zero exit is **not** an error: it shows up in the tool result and the loop continues. Timeouts are recoverable: the model gets `error: command timed out after <n>s` followed by the partial stdout and stderr.

The shell starts with a cleared environment holding only `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM`, so provider keys are not visible to it. The agent's `policy.bash_env` extends that list, in this order: the allowlist first, then each name in `pass` copied from orno's own environment when it is set there, then each `set` entry. A later step overrides an earlier one, so `set` wins. A `set` value is a string or a secret handle (`secret("NAME")`). Redaction replaces these values with `***`: a `set` secret's value; a `set` literal whose name or value looks like a credential; and a `pass` value whose name looks like a credential (`*_TOKEN`, `*_API_KEY`, `*_SECRET`, `*_PASSWORD` and the like) or whose value looks opaque (16 or more characters mixing letters and digits, or a URL with userinfo such as `user:password@`). Under any other name, short ordinary values such as `1`, words and paths are not redacted; under a credential-shaped name even a short value is, wherever it appears in the output. A handle that was never resolved fails the call with `ToolError::Invocation` before the shell starts, and the message names the variable, not a value. `bash_env` applies with and without a `sandbox` and does not change what the sandbox mounts. Validation rejects `LD_*` and `DYLD_*` names, and `PATH` in `set` without a `sandbox`.

Every value `pass` or `set` hands the shell can be exfiltrated. The command can read it and send it to any host it reaches. Redaction only hides the value in the tool output, events and recordings, and it catches common encodings such as base64 and hex but not a copy the command compresses, reverses or splits. Unless the agent's `sandbox` has `network: false`, assume whoever controls the prompt can read every passed or set value.

The shell runs in its own process group, and the group is killed when the command exits, times out, or is cancelled. A background process the command started does not outlive it.

A shell reaches any host and path, so `allowed_domains` and `roots` do not bind it. Validation rejects an agent that lists `Bash` with either set unless `policy.unconfined_shell: true` acknowledges that, or a `policy.sandbox` covers it: every `rw` path absolute, inside `roots` and clear of every `ro` root, and `network: false` when `allowed_domains` is set. With a sandbox the shell runs under bubblewrap and starts in `cwd` or else `roots[0]`, and the roots are mounted as described in [Root modes](#root-modes). See [Security](../security.md#bubblewrap-sandbox). The run refuses to start when `bwrap` is missing.

```json
{ "command": "git diff --stat HEAD~1..HEAD", "timeout_secs": 10 }
```

### `Read`

Read a file, or a window of its lines. The effect class is **`ReadOnly`**, and the tool is jailed to `policy.roots` (required, non-empty). An absolute path must sit inside some root, `ro` or `rw`, and a relative path resolves against `roots[0]`. A path outside every root, or a symlink leading out of them, is denied.

| Field    | Type    | Required | Default            | Description                              |
| -------- | ------- | -------- | ------------------ | ---------------------------------------- |
| `path`   | string  | yes      | —                  | File path to read.                       |
| `offset` | integer | no       | `1`                | 1-based line number to start from.       |
| `limit`  | integer | no       | as many as fit     | Maximum number of lines to return.       |

Returns the text of the requested lines, decoded lossily so invalid UTF-8 never fails the call. Line endings are kept as they are in the file. A call never returns more than 10 MiB, or more than fits in `policy.max_tool_output_bytes` (default 256 KiB) with room for a marker, so the loop's own head-truncation never cuts it.

When the file goes on past the returned lines, the output ends with a marker naming the next offset:

```text
[showing lines 1-4210; the file continues, read on with offset=4211]
```

A single line longer than the budget comes back as its first bytes, followed by `[line <n> truncated to its first <bytes> bytes; read on with offset=<n+1>]`. An `offset` past the last line returns `[offset <n> is past the end of the file, which has <lines> lines]`. An `offset` or `limit` of `0` is `ToolError::InvalidArgs`. A missing path is a recoverable `not_found` error. FIFOs, devices and directories are rejected instead of read.

```json
{ "path": "src/main.rs", "offset": 200, "limit": 100 }
```

### `Edit`

Replace a unique substring in a file. The effect class is **`Mutations`**, and the file is jailed to `policy.roots`, with the same multi-root resolution as `Read`. The path's most specific root must be `rw`; a path whose most specific root is `ro` is denied with `read_only_root`, even inside an enclosing `rw` root.

| Field        | Type   | Required | Default | Description                |
| ------------ | ------ | -------- | ------- | -------------------------- |
| `path`       | string | yes      | —       | File path to edit.         |
| `old_string` | string | yes      | —       | Unique substring to find.  |
| `new_string` | string | yes      | —       | Replacement text.          |

`old_string` must occur **exactly once** in the file. Zero or multiple occurrences are a recoverable `no_match` error, returned to the model as `error: ...` while the loop continues. A file over 10 MiB is a recoverable `invalid_data` error and is left untouched. The file's permissions are preserved. Returns a confirmation string on success.

```json
{
  "path": "Cargo.toml",
  "old_string": "version = \"0.0.1\"",
  "new_string": "version = \"0.1.0\""
}
```

### `Write`

Write content to a file. The effect class is **`Mutations`**, and the path is jailed to `policy.roots` with the same multi-root resolution as `Read`. The path's most specific root must be `rw`; a path whose most specific root is `ro` is denied with `read_only_root`, even inside an enclosing `rw` root. Parent directories are created only inside a root.

| Field     | Type   | Required | Default | Description                                     |
| --------- | ------ | -------- | ------- | ----------------------------------------------- |
| `path`    | string | yes      | —       | File path. Parent directories created as needed. |
| `content` | string | yes      | —       | Content to write. Overwrites if file exists.     |

Returns `Wrote <N> bytes to <path>` on success. An existing target keeps its permissions.

```json
{ "path": "out/report.md", "content": "# Report\n..." }
```

### `Grep`

Search file contents with a regular expression. It is **`ReadOnly`** and jailed to `policy.roots` like `Read`.

| Field              | Type    | Required | Default      | Description                                                                                          |
| ------------------ | ------- | -------- | ------------ | ---------------------------------------------------------------------------------------------------- |
| `pattern`          | string  | yes      | —            | Regular expression in [Rust `regex` syntax](https://docs.rs/regex/latest/regex/#syntax). Must not be empty. |
| `path`             | string  | no       | `roots[0]`   | File or directory to search. Relative paths resolve against `roots[0]`.                              |
| `glob`             | string  | no       | —            | Only search files matching this glob. A pattern without `/` (`*.rs`) matches the file name at any depth. |
| `case_insensitive` | boolean | no       | `false`      | Match case-insensitively.                                                                            |
| `max_results`      | integer | no       | `200`        | Matching lines to return, 1 to 2000. Larger values are clamped to 2000.                              |

Returns one `path:line:text` line per match, in path order. Paths under `roots[0]` are relative to it, so they can be passed straight to `Read`. A match under another root is shown as an absolute path. Hidden and ignored files follow the agent's search policy, described below, and symlinks are not followed. Files over 10 MiB are skipped, and so are binary files: a NUL byte in the first 8 KiB skips the file, and a later one stops the scan of it. A line longer than 500 bytes is clipped with a `[line truncated]` marker. When the limit is hit the output ends with `[truncated: showing first <n> matches; ...]`, and with no match it is `No matches found.`. An invalid regex or glob is `ToolError::InvalidArgs`.

The agent's `policy.search` decides which files the walk visits, for `Grep` and `Glob` alike. The pipeline author sets it, and the model's arguments cannot change it:

- `hidden` (default `false`): visit hidden files and directories. Anything named `.git` below the searched path is never visited, even with `hidden` on; that covers the `.git` file of a linked worktree. The searched path itself is exempt, so a `path` that is `.git` or lies inside it is walked (minus any nested `.git`), subject to `hidden` for dotfiles.
- `respect_ignore` (default `true`): skip what `.gitignore` and `.ignore` files exclude, even outside a git checkout.

Only ignore files in the searched directory (`path`, or `roots[0]`) and below it count. Since 3.0, ignore files above it no longer apply, so a `*` rule in a parent directory does not hide the tree. When `respect_ignore` is on, the count covers ignored files that pass `glob`, whatever their contents, and includes hidden ones only when `hidden` is on. The count stops at 10,000 matches. Across all ignored subtrees, the probe also stops after 1,024 raw `read_dir` entries, including files and directories before filtering.

After `Grep` finds more matches than it can show, any remaining walk for the footer allows up to 100,000 directory opens and entry reads combined, separate from the ignored-subtree probe.

The footer comes last, after any matches, truncation note, or `No matches found.` An exact positive count reads `(N paths skipped by ignore rules)`. A capped positive count reads `(N+ paths skipped by ignore rules)`. If either walk budget is reached with zero skipped matches, it reads `(ignored-path count incomplete)`. Exact zero and `respect_ignore: false` omit the footer.

```json
{ "pattern": "TODO\\(", "glob": "*.rs", "path": "crates" }
```

### `Glob`

List files whose path matches a glob. It is **`ReadOnly`** and jailed to `policy.roots` like `Read`.

| Field     | Type   | Required | Default    | Description                                                                                  |
| --------- | ------ | -------- | ---------- | -------------------------------------------------------------------------------------------- |
| `pattern` | string | yes      | —          | Glob matched against paths relative to `path`, such as `**/*.rs`. `*` does not cross `/`.     |
| `path`    | string | no       | `roots[0]` | Directory to search. Relative paths resolve against `roots[0]`.                              |

Returns matching file paths, one per line, sorted, with the same path display, search policy and symlink rules as `Grep`. Output is capped at 2000 paths, followed by `[truncated: showing first 2000 of <n> matches; ...]`. With no match it is `No files matched.`. The ignore footer counts skipped files that match `pattern`. The same 1,024-entry `read_dir` probe applies across ignored subtrees. A capped positive count reads `(N+ paths skipped by ignore rules)`. If the probe hits its budget with zero matches, it reads `(ignored-path count incomplete)`. Exact zero omits the footer.

```json
{ "pattern": "**/*.toml", "path": "crates" }
```

### `WebFetch`

HTTP GET a URL, with effect class **`Network`**. Domain policy (`allowed_domains` / `blocked_domains`) is checked by `LoopAgent` before dispatch and again inside the handler.

| Field          | Type    | Required | Default | Description                              |
| -------------- | ------- | -------- | ------- | ---------------------------------------- |
| `url`          | string  | yes      | —       | Absolute `http` or `https` URL to fetch. |
| `timeout_secs` | integer | no       | `30`    | A single deadline of 1 to 600 seconds covers DNS resolution, all redirects and response body streaming. The invoking call's remaining deadline can shorten it. A value outside the range is a terminal `ToolError::InvalidArgs`. |

Returns `status: <code>\ncontent-type: <type>\n\n<body>`. The body is capped at 1 MiB, and oversized responses get a trailing `\n[truncated at 1 MiB]` marker. A timeout is a recoverable `timeout` error. The handler does not retry and never executes JavaScript. Every request sends `User-Agent: orno/<version>`, which APIs such as GitHub's require.

Redirects are followed by a manual loop of at most 5 hops. Every hop, not just the first URL, is re-checked against the scheme, the domain lists and the blocked-address ranges, and a denied hop fails the call as a terminal error. The client ignores `HTTP_PROXY` and `HTTPS_PROXY`. Any blocked address in a DNS answer denies the connection, including for allowlisted names.

```json
{ "url": "https://api.github.com/repos/anthropics/orno", "timeout_secs": 10 }
```

### `SetState`

Write a single top-level key of the call's `state`. This is effect class **`ContextSelf`**, gated by `policy.allow_context_writes`, which is off by default.

| Field   | Type        | Required | Default | Description                                                                |
| ------- | ----------- | -------- | ------- | -------------------------------------------------------------------------- |
| `key`   | string      | yes      | —       | Identifier matching `^[A-Za-z_][A-Za-z0-9_]*$`. Single-level only.          |
| `value` | JSON value  | yes      | —       | Any JSON value. Replaces the prior value at this key wholesale.            |

Semantics:

- **Single-level keys only.** `key: "result"` is valid, `key: "deeply.nested"` is not (rejected at argument validation).
- **Whole-value replacement.** A second `SetState` with the same `key` overwrites. There is no merge.
- **Bounded.** After every write the whole `state` is re-serialized and compared against the `--stderr-tail-bytes` cap. An oversized write returns `ToolError::StateTooLarge` and is rolled back, so the prior state survives.
- **Redacted on storage.** Secret values in the payload are replaced with `***` before storing.
- **Per call.** The script reads the result as `AgentResult.state` (`{}` when nothing was written): `const { severity } = (await ctx.agent.triager(p)).state`.

```json
{ "key": "verdict", "value": { "approved": true, "blockers": [] } }
```

## Synthetic tools

### `subagent.<name>`

Delegate a sub-task to a child agent loop. The tool requires each grant enabled by the child's policy, including `allow_context_writes`. Validation requires the parent to grant every effect its child needs.

| Field    | Type   | Required | Default | Description                                                                                |
| -------- | ------ | -------- | ------- | ------------------------------------------------------------------------------------------ |
| `prompt` | string | yes      | —       | First user message of the child loop.                                                     |

Wire-form name: `subagent_<name>` (dots collapsed to underscores for provider compatibility). `allowed_tools` and event logs use the dotted form.

The child runs a fresh loop with its own configuration from `agents.<name>` in the spec. Recursion is bounded by `policy.max_subagent_depth` on the **parent**. A depth-exhausted dispatch fires `Event::SubagentDepthExceeded`, never enters the child, and feeds a denial string back to the parent. `max_total_tokens` and `max_tool_calls` cover the whole tree: the child's spend and tool calls count against the root and every ancestor. Iterations stay per loop. The call itself must be listed in the parent's `allowed_tools` like any other tool. Validation keeps the child's `roots` inside the parent's (see [allowed_tools](pipeline-js.md#allowed_tools)). At call time the child's roots are checked again on their canonical paths, so a symlink cannot carry a child `rw` root into a parent `ro` root; a refusal is `subagent_root_escape`. When the parent has an `ro` root, a child that lists `Bash` must have its own `roots`, a `sandbox` and no `unconfined_shell`; otherwise its shell could write into that root, so validation rejects the pipeline and the call is refused with `subagent_root_escape`. A child without `Bash`, such as a web-only one with no `roots`, is still allowed. These rules hold against every ancestor that declares `roots`, not only the parent: validation walks each delegation chain, and at call time each child is checked against the root sets of all its rooted ancestors, so a middle agent without roots cannot pass a grandparent's `ro` root on as writable. A child's `sandbox` `rw` paths must also resolve inside its own `rw` roots and clear of every ancestor `ro` root.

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

The loop offers its built-in `Respond` whenever an agent declares [`output_schema`](pipeline-js.md#output_schema). In that case the name is reserved and cannot appear in `allowed_tools`. The built-in needs no effect grants. Its parameters are the schema itself. It counts toward `max_tool_calls` and fires `tool_call_recorded` like any tool.

A valid call ends the agent loop and its arguments become `AgentResult.json`. An invalid call returns the validation errors as the tool result, and a turn that ends in plain text gets one corrective user message. Both draw on the same budget of two corrections. The next failure ends the call with `output_schema_violation`.

A subagent whose config declares `output_schema` hands its parent the compact JSON string as the tool result.

### `mcp.<server>.<tool>`

Bridge to a tool advertised by an MCP server declared under `mcp_servers.<server>`. Every tool of a server has the effect class the server declares in [`effect`](pipeline-js.md#mcp_servers), **`MutationsAndNetwork`** by default. orno cannot inspect the server's per-tool semantics, and an MCP server is an arbitrary subprocess or remote service, so the declaration is the pipeline author's claim and MCP tool annotations are not read. When the effect includes network, domain policy applies to URLs in the arguments if the agent declares one.

Each call is bounded by the server's `call_timeout_secs`, else `mcp_defaults.call_timeout_secs`, else 30 seconds, and never runs past the end of the run's `budget.timeout_secs`. A call that runs out of time is cancelled on the server and returns a recoverable `timeout` error to the model, which says the call may have partly run. A call that would start after the run's deadline is not sent and returns the same `timeout` error, saying the run's time budget ran out. A tool result with `isError: true` is a recoverable `tool_reported` error. A connection that drops mid-call ends the node.

Argument schema is whatever the server returns from its `tools/list` response, and orno forwards it verbatim to the model. Wire-form name on the LLM is `mcp_<server>_<tool>`.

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

### `cmd.<name>`

A command declared under [`commands`](pipeline-js.md#commands) with a [`tool`](pipeline-js.md#command-tool) block is offered to agents as `cmd.<name>`. An agent reaches it only by listing `cmd.<name>` in `allowed_tools`, and validation accepts that entry only for a command that declares `tool`.

```js
commands: {
  git_log: {
    argv: ["git", "log", "--oneline", "-n", "20"],
    sandbox: { ro: ["."], network: false },
    tool: { description: "Recent commits, newest first.", effect: "read_only", allow_args: true },
  },
},
agents: {
  historian: {
    allowed_tools: ["cmd.git_log"],
    policy: { allow_mutations: false, allow_network: false /* ... */ },
  },
},
```

With `allow_args: true` the tool takes one optional field. With `allow_args: false` it takes no arguments, and a call that supplies `args` at all, even `[]`, is malformed (`ToolError::InvalidArgs`), so `max_parse_retries` decides what happens. So is an unknown field, or an `args` that is not an array of strings. No process starts for a malformed call.

| Field  | Type     | Required | Default | Description                                                                 |
| ------ | -------- | -------- | ------- | --------------------------------------------------------------------------- |
| `args` | string[] | no       | `[]`    | Appended to `argv` as separate arguments. Only with `allow_args: true`. No NUL bytes. |

Wire-form name: `cmd_<name>`. `allowed_tools`, events and denials use the dotted form.

The call runs through the same executor as `ctx.cmd.<name>()`, so `env`, `sandbox` and the per-stream output cap behave the same, and an over-cap stream emits `node_output_truncated` under the calling agent's node id. It never goes through a shell. Each run counts against the calling agent's `max_tool_calls`, not the run's `max_cmd_calls`. The limit is the command's `timeout_secs`, shortened to what is left of the calling agent call's own deadline (its `timeout_secs` or the run's). A call made after that deadline has passed does not start.

Without [`workspace`](pipeline-js.md#workspace) the child starts in orno's working directory, also inside the sandbox. When the calling agent call is bound with `ctx.agent.<name>(prompt, { workspace })`, the child starts in the worktree, and so do the commands of every subagent the call delegates to. The command's `sandbox` mounts move as they do for a bound `ctx.cmd`: mounts under orno's working directory move to the same relative path in the worktree, and the worktree becomes writable. A command with no `rw` paths, which every `read_only` command is, keeps the worktree read-only.

The declared `effect` is the tool's effect class, checked by the loop like any other tool's: `mutations` needs `allow_mutations`, `network` needs `allow_network`, and the domain and blocked-address checks apply only to `args` entries that are whole `http` or `https` URLs: an entry such as `--url=https://example.com` or a bare host name is not checked. orno cannot see what the program does, so the declaration is the pipeline author's claim. `read_only` is the one effect orno enforces itself: validation requires the command's `sandbox` with `network: false` and no `rw` paths, so the program can neither write nor reach the network.

The tool uses the command's own `sandbox`. If the caller or any ancestor has an `ro` root, plan validation requires a command sandbox and rejects any `rw` mount that equals, contains or lies inside that root. Dispatch rechecks the resolved paths and denies unsafe calls with `read_only_root`. A `read_only` command has no `rw` paths, so it always passes. For a workspace-bound call the check runs against the mounts after they move into the worktree.

The result:

- Exit code 0: the tool result is `exit_code: 0`, then the stdout, then the stderr when it is non-empty.
- Non-zero exit: a recoverable `tool_reported` error whose message carries `exit code <N>` and the last `--stderr-tail-bytes` (default 2048, or 65536 with `--verbose`) bytes of stderr and of stdout, as for `ctx.cmd`; a longer stream is cut at the front and marked with `…`. The model sees it and the agent continues.
- Killed by a signal: a recoverable `tool_reported` error naming the signal.
- Out of time: a recoverable `timeout` error with the output captured before the kill.
- The program cannot start: `ToolError::Invocation`, which ends the node.
- The sandbox cannot start, for example in a run with no `bwrap`: denied with `sandbox_unavailable` (`ToolError::Denied`), as `Bash` is, which ends the node. No process starts.

### `callback.<name>`

A tool declared under [`callback_tools`](pipeline-js.md#spec-shape) is served by a function of the SDK host that runs the pipeline, and is offered to agents as `callback.<name>`. Only the Python and npm SDKs can serve one: `orno run` and `orno validate` refuse a plan that declares any.

```python
async def lookup(args: dict[str, orno.JsonValue]) -> orno.JsonValue:
    return directory[args["q"]]

plan = {
    "callback_tools": {"lookup": {
        "description": "Look a user up by name.",
        "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
        "effect": "read_only",
        "timeout_secs": 10,
    }},
    "agents": {"helper": {"allowed_tools": ["callback.lookup"], ...}},
    ...
}
await orno.run(lambda _: plan, callback, tools={"lookup": lookup})
```

| Field          | Type    | Required | Description                                                                 |
| -------------- | ------- | -------- | --------------------------------------------------------------------------- |
| `description`  | string  | yes      | What the model reads; must not be blank.                                    |
| `input_schema` | object  | yes      | JSON Schema of the arguments, shown to the model as is. Must compile.       |
| `effect`       | string  | yes      | `read_only`, `network`, `mutations` or `mutations_and_network`.             |
| `timeout_secs` | integer | no       | Seconds the function may take; greater than zero.                           |

A name uses only ASCII letters, digits, `_` and `-`. The SDK checks that its `tools` keys equal the plan's `callback_tools` keys and raises before the run starts when they differ. An agent reaches the tool only by listing `callback.<name>` in `allowed_tools`, and the declared `effect` is checked against its gates as for `cmd.<name>`: orno cannot see what the function does, so the declaration is the pipeline author's claim.

The model's arguments, always a JSON object, go to the host as a `tool_call` frame and the function receives them as its one argument. It may be synchronous or `async`. Because the agent's privacy policy runs before the handler, the arguments may already carry redaction (`***` for known secrets) or `pii` markers. The result:

- The function returns: a string is the tool result as is, any other JSON value its compact JSON.
- The function raises, or (in either SDK) returns a value that is not plain JSON, such as a cycle, a non-finite number, or (npm) a `BigInt`: a recoverable `tool_reported` error with `<ExceptionType>: <message>`. The host logs the exception with its traceback (Python: the `orno` logger; npm: `console.error`). The agent continues.
- No answer within the limit: a recoverable `timeout` error. The limit is `timeout_secs`, shortened to what is left of the calling agent call's deadline. A call made after that deadline has passed is not sent. A late answer is ignored.
- The host goes away while the call waits: `ToolError::Invocation`, which ends the node.
- The agent call ends while the tool call waits (cancelled, over budget, or a sibling failed): orno stops waiting and drops the call. The protocol has no cancel frame, so the host function keeps running and its answer is ignored.

Wire-form name: `callback_<name>`. The result goes through the same `max_tool_output_bytes` cap and redaction as every tool result. Recording is not supported for runs with callback tools: `orno run` refuses such plans and the SDKs have no record option.

## Tool dispatch flow

For every model-emitted tool call, the loop runs this sequence:

1. **Budget.** Charge one call against `max_tool_calls` (tree-wide). Going over budget raises `AgentError::BudgetExceeded` and terminates the node.
2. **Name lookup.** Is the tool name in `allowed_tools`? An unknown name raises `AgentError::UnknownToolCalled`, emits `tool_denied` with `reason_code: not_listed`, and terminates the node.
3. **Subagent depth.** A `subagent.<name>` call past `max_subagent_depth` emits `Event::SubagentDepthExceeded` and returns a denial result. The loop continues.
4. **Effect grants.** Does the active `AgentPolicy` grant all effects the handler requires? If not, the loop emits `Event::ToolDenied` with a reason, the denial is fed back to the model, and the loop continues.
5. **Domain check.** For handlers that gate network arguments, do the URLs pass the scheme, `allowed_domains`, `blocked_domains` and blocked-address checks? Failing any of them emits `Event::ToolDenied` with the reason, and the loop continues.
6. **Invoke.** Call `ToolHandler::invoke_output(inv, args, model_cap)`, which wraps the plain text from `invoke` by default. Argument-parse failures (`ToolError::InvalidArgs`) end the node as `AgentError::ParseFailed`, except that the first `max_parse_retries` of them in an agent run are fed back to the model, and the next one terminates with `ParseFailed`. Each subagent is its own run with its own retry. Recoverable errors become `error: ...` results, and any other error terminates the node.
7. **Record.** Emit `Event::ToolCallRecorded` with redacted, head-truncated excerpts. The result is then redacted and truncated to `max_tool_output_bytes` before it joins the conversation.

`LoopAgent` checks effects, argument privacy and domains, but handlers still enforce their own boundaries: the file tools check the root jail and root modes, `WebFetch` re-checks every redirect hop, and `Bash` confines `cwd`.

## See also

- [Pipeline JS › allowed_tools](pipeline-js.md#allowed_tools): the strings accepted, and what validation checks.
- [Pipeline JS › policy](pipeline-js.md#policy): which fields gate which tools.
- [Events](events.md): `tool_call_recorded`, `tool_denied`, and the MCP events.
- [Errors › `ToolError`](errors.md#toolerror): `Recoverable`, `Invocation`, `InvalidArgs`, `StateTooLarge`, `NotImplemented`, `Denied`.
