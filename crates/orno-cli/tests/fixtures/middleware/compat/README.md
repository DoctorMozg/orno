# Middleware comparator fixtures

`cargo test -p orno --all-features --locked --test integration middleware_compat` runs the
credential-free contract. The existing workspace nextest job discovers the
integration test. It uses Python 3.10+ and its standard library, the built
Orno CLI, and a synthetic upstream bound to `127.0.0.1`.

The upstream accepts OpenAI Chat Completions and Anthropic Messages in
non-streaming mode. It sends a `Read` call, then checks that the next request
contains the matching tool-call ID and carries the assertion and source location
in the result text before returning the final answer. It checks the exact tool
surface, rejects known retrieval markers, and exercises negative controls for
a wrong result ID, missing evidence, evidence present only in metadata, a wrong
source line, and a recall pointer. Per-turn and total usage are synthetic
provider counters used to verify propagation.

## Opt-in execution

Use one locally provisioned comparator per invocation, in an environment with
external egress blocked. Put the pinned executable and its local runtime on
`PATH`. Run Presidio from a local virtual environment containing the pinned
packages and model. The driver launches processes with temporary homes, strips
inherited credentials and proxy settings from its subprocesses, and never
installs dependencies. With no `--tool`, the driver runs only the direct Orno
contract.

```sh
cargo build -p orno --locked --all-features
python3 -I crates/orno-cli/tests/fixtures/middleware/compat/driver.py \
  --orno target/debug/orno --tool headroom
```

| Comparator | Pin | Invocation and scope |
| --- | --- | --- |
| RTK | [1.3.0](https://github.com/rtk-ai/rtk/releases/tag/v1.3.0) | `rtk git status --short`, `rtk git diff -- tracked.txt`, and `rtk cargo test --offline --locked` against identical raw argv in a temporary local repo. The crate is dependency-free and built before measurement. Use a directly installed Cargo/Rust toolchain on `PATH` so a rustup shim can be avoided with the isolated home. Check exit codes, the assertion and line on a failing test, the changed file and diff contents, and stdout plus stderr bytes. |
| Headroom | [headroom-ai 0.45.0](https://github.com/headroomlabs-ai/headroom/blob/v0.45.0/wiki/cli.md#headroom-proxy) | Provision `headroom-ai[proxy]==0.45.0` and any assets required by token mode. Run `headroom proxy` with `--no-ccr`, `--no-cache`, `--no-learn`, memory injection off and telemetry off. Explicit Anthropic, OpenAI and Gemini targets point to the fixture. Run OpenAI Chat Completions and Anthropic Messages. |
| Tamp | [@sliday/tamp 0.9.1](https://github.com/sliday/tamp/tree/v0.9.1#environment-variables) | Provide the pinned local Node package and its compatible Node interpreter. Run `tamp -y` with explicit local upstreams, `minify,strip-lines,whitespace,dedup` stages, redaction on, replay and log output off. Run OpenAI Chat Completions and Anthropic Messages. |
| PariTok | [1.3.16](https://github.com/Paritok-official/paritok-4b-v1/blob/v1.3.16/paritok/proxy/server.py) | `paritok proxy --anthropic-url <loopback> --openai-url <loopback>` exposes both routes, but the pinned gateway injects `read_original` with no retrieval-disabled compression mode. Both rows report `unsupported` and the driver skips startup. |
| Presidio | [2.2.366](https://github.com/data-privacy-stack/presidio/releases/tag/2.2.366) | Run `AnalyzerEngine` and `AnonymizerEngine` in-process with both packages at the same pin, [en_core_web_lg 3.8.0](https://github.com/explosion/spacy-models/releases/tag/en_core_web_lg-3.8.0) and [tldextract 5.4.0](https://github.com/john-kurkowski/tldextract/tree/5.4.0). Email validation uses the bundled suffix list without a cache or HTTP fetch. Check exact spans, replacement, and false positives across labeled structured field values and free text. |

Provider routes outside the Orno contract, including OpenAI Responses and
Gemini, are unsupported in this harness. The fixture makes only the two
specified non-streaming requests per case.

## Evidence

The driver emits JSON Lines with tool, pin or CLI version, dialect and status.
A missing local dependency is `skipped`, a mismatched version or failing
contract is `fail`, and an unavailable retrieval-disabled mode is
`unsupported`. Exit status is nonzero if any row fails. Default comparator
rows marked `opt_in_required` indicate that execution was not attempted.

HTTP evidence includes accepted upstream body sizes, the fixture's usage and
Orno's reported usage. The fixture supports complete bodies framed by
`Content-Length` or chunked transfer, up to 256 KiB of payload with a separate
64 KiB limit for chunk size lines and trailers. A rejected request drains any
unread body before the fixture closes the connection, so the client reads the
rejection instead of a reset. A pass establishes route and
tool-round-trip compatibility. Pass-through requests can pass, and fixed token counters
only verify usage propagation. Retrieval checks cover the advertised tool
surface, request bodies, and traffic reaching the fixture listener.

Failed round trips retain observed email and non-PII control evidence from
bounded request bodies, including rejected requests and escaped JSON values.
The driver reports a canary as `absent` only after the fixture accepts the
matching tool result. An unseen canary is otherwise `unobserved`. Absence on the
wire can result from redaction or compression. The driver checks readable files
in the temporary proxy home after shutdown, up to 1 MiB per file, even
when the round trip fails. A hit reports `plaintext_observed` for that run's
local files. Zero hits leave retention unverified. The probe covers the
reported files and cannot inspect process memory or external storage.
