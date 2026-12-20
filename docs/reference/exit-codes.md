# Exit codes

`orno` exits `0` on success and non-zero on failure. The value depends on the subcommand and the failure.

## orno run

| Exit code | Condition                                                                                                                                              |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `0`       | `run()` returned (or resolved to nothing) within budget: the final `run_finished` has `ok: true`.                                                       |
| `1`       | Anything else: `run()` threw, returned non-JSON, or broke a run budget (`run_finished.error` says why). The pipeline failed to load, `plan()` threw, or the spec failed validation. Env or secrets resolution failed. A sandbox cannot be set up (`bwrap` missing). The `--record` target exists. An MCP server failed to start or handshake. Stdout closed mid-run. |
| `2`       | Command-line usage error (missing argument, unknown flag), printed by clap.                                                                            |
| `130`     | SIGINT. Aborts the script and drains MCP servers (bounded at 5 s) before emitting `run_finished` with `ok: false`, measured usage and a trailing `"<interrupted>"` in `failed_nodes`. |
| `143`     | SIGTERM, which CI runners and container runtimes send to stop a job. Same path as SIGINT.                                                              |

A run exits `0` when `run()` returns, even if calls it caught with `try`/`catch` failed (`failed_nodes` is then non-empty) or a command it checked itself exited non-zero.

A second SIGINT or SIGTERM during the drain stops the wait for MCP servers, kills their process groups, and exits at once. The exit code still comes from the first signal.

Once the run has started, `run_finished` is emitted for every outcome above, including an MCP handshake failure. A signal received after drain completion leaves the committed exit status in force. Failures before that emit no events: stdout stays empty and the message goes to stderr as `error: ...`. `--record` creates its file with `create_new`, so an existing path is an error and nothing is overwritten.

## orno replay

| Exit code | Condition                                                                                                                       |
| --------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `0`       | The recording replayed to `run_finished` with `ok: true`.                                                                       |
| `1`       | The recording is missing or malformed, the script's hash differs from the recorded one, a call has no match (`run_finished.error.kind: "replay_miss"`), or the recording ends in a graceful interruption. |
| `130`, `143` | Interrupted, as for `run`.                                                                                                   |

## orno validate and orno plan

| Exit code | Condition                                                                                                  |
| --------- | ---------------------------------------------------------------------------------------------------------- |
| `0`       | The pipeline loaded, `plan()` returned, and the spec passed validation. `plan` also printed the spec.     |
| `1`       | The file is unreadable, an import is rejected, `plan()` threw or timed out, a declared `env` name has no value, or validation failed. Nothing is printed to stdout. |
| `2`       | Usage error.                                                                                               |

`validate` checks that `run` is exported and validates agent configuration, including providers and file-tool roots. Warnings print to stderr and do not change the exit code. Missing runtime secret values or executables, such as `bwrap`, can still fail when the pipeline starts.

## orno draft

| Exit code | Condition |
| --------- | --------- |
| `0` | The validated draft was written. Stdout contains its path, attempt count, and plan. |
| `1` | Drafting, validation, or publishing failed. The error goes to stderr. |
| `2` | Usage error. |

## orno schema, types and completions

| Exit code | Condition                                                            |
| --------- | -------------------------------------------------------------------- |
| `0`       | Output written to stdout.                                            |
| `2`       | `completions` got an unknown shell, and clap prints a usage message. |
| `1`       | Internal serialization failure (should not occur).                   |

## See also

- [CLI](cli.md): every subcommand and flag.
- [Events](events.md): per-call pass or fail beyond the exit code.
- [Errors](errors.md): the typed errors behind non-zero exits.
