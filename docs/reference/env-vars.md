# Environment variables

orno reads a small fixed set of environment variables, listed below, plus the names a pipeline declares itself.

A pipeline script never sees the process environment as a whole. It reads only the names it lists in `export const env` through `ctx.env`, and references credentials only through `secret()`. Commands and MCP stdio servers start with a cleared environment: commands get `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM` plus their own `env`. Stdio servers get `PATH` plus their own `env`.

## Provider credentials

orno supports exactly four providers (`openai`, `anthropic`, `ollama`, `openrouter`). Any other `provider` value fails at run start with a configuration error.

| Provider     | Variable             | Notes                                                                                           |
| ------------ | -------------------- | ----------------------------------------------------------------------------------------------- |
| `openrouter` | `OPENROUTER_API_KEY` | One key reaches OpenAI, Anthropic, Google and open-weight models, and `model` is the OpenRouter route. |
| `openai`     | `OPENAI_API_KEY`     | Direct OpenAI.                                                                                  |
| `anthropic`  | `ANTHROPIC_API_KEY`  | Direct Anthropic.                                                                               |
| `ollama`     | none                 | Keyless. Endpoint comes from `OLLAMA_HOST` (below).                                             |

An agent with a [`base_url`](pipeline-js.md#base_url-and-headers) does not need its vendor key: the key is optional there, since a proxy may authenticate through `headers`. `base_url` also overrides `OLLAMA_HOST`.

The key is read from the process env. If the name is also listed in `export const secrets` and supplied through `--secrets-file`, that value wins. Without a `base_url`, a missing key is a `ConfigError` (wire kind `config_error`) whose message names the variable to set.

Provider keys are not exposed to the script: `ctx.env` holds only names in `export const env`. For every provider a pipeline uses, the CLI still adds the key from the process env to the redactor, whether or not it is declared in `secrets`, so it is masked as `***` in events, tracing and recordings.

### `OLLAMA_HOST`

Base address of the Ollama server for `provider: ollama`. Defaults to `http://localhost:11434`. The value is read the way the `ollama` CLI reads it: without a scheme, a missing port means 11434. With `http://` or `https://`, it means 80 or 443.

| Value                              | Endpoint used                    |
| ---------------------------------- | -------------------------------- |
| unset or empty                     | `http://localhost:11434/`        |
| `ollama.internal`                  | `http://ollama.internal:11434/`  |
| `ollama.internal:9000`             | `http://ollama.internal:9000/`   |
| `https://ollama.example.com`       | `https://ollama.example.com/`    |
| `http://host:11434/v1`             | `http://host:11434/`             |

orno talks to Ollama's native `/api/chat` route, so a trailing `/v1` (the OpenAI-compatible prefix) is stripped. Any other path is kept.

A non-loopback host logs a warning at client construction (the host name only, never userinfo): prompts and tool-call payloads leave the machine, and over plain `http://` they travel in cleartext. A 404 from the server counts as "model not found" only when the body mentions the model, so a wrong `OLLAMA_HOST` shows up as an API error.

## Tracing

Standard `tracing-subscriber` filter. Affects only the stderr observability stream. The stdout event log is unaffected.

| Variable    | Default                                                | Description                                                                                                       |
| ----------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------- |
| `RUST_LOG`  | `info` (or `debug` when `orno run --verbose` is set)   | Tracing filter directive. Standard `env_logger`/`tracing-subscriber` syntax, e.g. `RUST_LOG=orno_core=debug,info`. |

`RUST_LOG` always wins. `--verbose` only adjusts the default. It does not override an explicit `RUST_LOG`.

## Test transports

These variables exist for orno's own integration tests and for smoke runs without an API key. They only work in a binary built with the `test-transport` feature. Release binaries and a plain `cargo install` ignore them and use the real transport.

| Variable                      | Values                       | Description                                                                                                                                                                                                  |
| ----------------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `ORNO_TEST_LLM_TRANSPORT`     | `dummy`, `scripted`, unset   | When `dummy`, every LLM call returns a deterministic canned response (no network). When `scripted`, the transport serves the responses in the file named by `ORNO_TEST_SCRIPTED_TAPE`, in order. Any other value, or unset, selects the real transport. |
| `ORNO_TEST_SCRIPTED_TAPE`     | path                         | Required when `ORNO_TEST_LLM_TRANSPORT=scripted`. A single JSON array of `LlmResponse` objects, not JSONL.                                                                                                    |

To exercise an example pipeline without a key, build with the feature:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -p orno --features test-transport -- run examples/hello/pipeline.js
```

## Names a pipeline declares

```js
export const env = ["TICKET", "CI_BUILD_ID"];
export const secrets = ["GITHUB_TOKEN"];
```

| Export    | Read from                                                            | Visible to                                            | Redacted |
| --------- | -------------------------------------------------------------------- | ----------------------------------------------------- | -------- |
| `env`     | Process environment, then `--env-file`, then `-e KEY=VAL`            | `ctx.env` in `plan()` and `run()`, plus events and recordings | no    |
| `secrets` | Process environment, then `--secrets-file` (and `--env-file` entries with a declared secret name) | `secret(name)` handles in credential fields only | yes |

The two lists may not overlap: a name in both is a load error, so a secret cannot be demoted to a plain value. `-e` refuses a secret name. A declared `env` name with no value fails before `plan()`. A referenced secret with no value fails when the run starts. Full rules: [Pipeline JS › env](pipeline-js.md#env) and [secrets](pipeline-js.md#secrets).

## See also

- [Pipeline JS](pipeline-js.md#env): the `env` and `secrets` exports.
- [CLI › `orno run`](cli.md#orno-run): `-e`, `--env-file` and `--secrets-file`.
- [FAQ › how are secrets redacted?](../faq.md#how-are-secrets-redacted)
