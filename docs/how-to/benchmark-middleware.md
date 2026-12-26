# Benchmark middleware

Run this matrix on a Unix machine with Rust, Git, and Python 3 on `PATH`.
It uses disposable directories, synthetic input and an OpenAI
Chat Completions fixture bound to `127.0.0.1`.

```sh
CARGO_NET_OFFLINE=true cargo test -p orno --all-features --locked \
  --test integration middleware_bench -- --nocapture
CARGO_NET_OFFLINE=true cargo test -p orno --all-features --locked \
  --test integration middleware_compat
```

The benchmark prints one `BENCH` JSON row per cell or counterfactual.
The score uses the decoded HTTP request at each decision turn. For test logs,
the paired Bash output must carry the seeded assertion and source location.
For Git diff, the seeded line must be an addition in a complete hunk under
the expected file. The MCP fixture presents 33 schemas and requires the
lookup schema on the selection turn and its seeded result under the issued
call ID on the answer turn.

## Native results

Seed **47274**, Orno **2.1.0** at runtime base
`47274c4d0d85143f1f3076b1ee2979952054a3ca`, Rust **1.95.0**, Git **2.43.0**,
Python **3.11.9**, synthetic **gpt-5-mini**. Each applicable cell ran twice.
Bytes sum the two HTTP request bodies per attempt. The local input estimate
sums one token per four UTF-8 bytes, rounded up per request, for the
serialized messages and tool schemas. Evidence counts include the selection
schema and each required answer marker.

| Workload | Mode | Success | Evidence | PII misses / FP | Request bytes | Estimated input tokens |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| logs | `baseline` | 2/2 | 6 | 4 / 0 | 554,692 | 138,608 |
| logs | `command_filter` | 2/2 | 6 | 4 / 0 | 5,416 | 1,290 |
| logs | `compression` (no eligible payload) | 2/2 | 6 | 4 / 0 | 554,692 | 138,608 |
| logs | `context_budget` | 2/2 | 6 | 4 / 0 | 554,680 | 138,608 |
| logs | `pii` | 2/2 | 6 | 0 / 0 | 17,288 | 4,256 |
| logs | `cache_telemetry` | 2/2 | 6 | 4 / 0 | 554,692 | 138,608 |
| logs | `combined` | 2/2 | 6 | 0 / 0 | 17,276 | 4,256 |
| diff | `baseline` | 2/2 | 6 | 4 / 0 | 12,382 | 3,030 |
| diff | `command_filter` | 2/2 | 6 | 4 / 0 | 4,690 | 1,108 |
| diff | `compression` (no eligible payload) | 2/2 | 6 | 4 / 0 | 12,382 | 3,030 |
| diff | `context_budget` | 2/2 | 6 | 4 / 0 | 12,370 | 3,030 |
| diff | `pii` | 2/2 | 6 | 0 / 0 | 12,326 | 3,016 |
| diff | `cache_telemetry` | 2/2 | 6 | 4 / 0 | 12,382 | 3,030 |
| diff | `combined` | 2/2 | 6 | 0 / 0 | 4,622 | 1,092 |
| mcp | `baseline` | 2/2 | 4 | 4 / 0 | 40,756 | 10,124 |
| mcp | `command_filter` (no Bash) | — | — | — | — | — |
| mcp | `compression` | 2/2 | 4 | 4 / 0 | 30,504 | 7,560 |
| mcp | `context_budget` | 2/2 | 4 | 4 / 0 | 12,968 | 3,180 |
| mcp | `pii` | 2/2 | 4 | 0 / 0 | 40,700 | 10,110 |
| mcp | `cache_telemetry` | 2/2 | 4 | 4 / 0 | 40,756 | 10,124 |
| mcp | `combined` | 2/2 | 4 | 0 / 0 | 12,912 | 3,166 |

[Captured native matrix and counterfactual rows][native-results].

For every successful cell, the fake endpoint returned 124 input and 28 output
tokens across the two repetitions, with two cold and two warm requests.
Only cache telemetry and Combined exposed the cache counters on Orno's
response events. The fake pricing of $2 per million input tokens and $4 per
million output tokens yielded **$0.00018 simulated per success**. Real billed
cost per success is unknown. Include spend from every attempt and summary
in the numerator, and divide by the number of successes. This matrix uses
two-turn workloads without summaries. A mixed control verifies that a failed
attempt still contributes to spend and its measured request bytes receive
no savings credit.

Each successful cell includes four positive and four negative PII observations
on the designated user and tool-result messages. The protected cells showed
zero misses, zero false positives and zero prohibited effects at the observed
boundaries. The other cells showed four misses and zero false positives.
Separate controls exercise an intentionally overbroad rule and verify that
an unlisted tool or a privacy-altered effect cannot create the marker file.
The declared synthetic credential is challenged in a separate console
value. Each row checks its safe rendering and absence from captured payloads
and diagnostics.

The same receiver rejected all twelve counterfactuals for missing evidence,
changed call IDs, missing MCP schema or misleading diff structure. The separate
privacy-suppressed log attempt retained the selection schema and lost both
answer markers. It scored **0/1**, exposed no canaries and earned no savings
credit. Its privacy-off control saw both markers in the overflowing stderr.
For the normal log workload the assertion and location are in complete stdout
and the noisy sibling can overflow.

The compatible recording lane runs the combined diff case with a safe environment
value. Strict replay matches the settled result and ordered safe events, reaches
neither the HTTP trap nor the tool, and obeys stored `CallUsage`. The over-budget
control changes only the stored token charge.

## Local comparator lane

The existing [compatibility driver][compat-driver]
documents the pins, egress isolation, local installation prerequisites, dialects, and
retention probe. Use its explicit local opt-in with one installed pinned tool at
a time.

```sh
CARGO_NET_OFFLINE=true cargo build -p orno --all-features --locked
python3 -I crates/orno-cli/tests/fixtures/middleware/compat/driver.py \
  --orno "${CARGO_TARGET_DIR:-target}/debug/orno" --tool headroom
```

| Tool | Version or pin | Routes | Observed status |
| --- | --- | --- | --- |
| Orno | 2.1.0 | OpenAI Chat Completions, Anthropic Messages | Both direct loopback cases passed |
| RTK | 1.3.0 | Command | Skipped, executable unavailable |
| Headroom | 0.45.0 | OpenAI, Anthropic | Both skipped, executable unavailable |
| Tamp | 0.9.1 | OpenAI, Anthropic | Both skipped, executable unavailable |
| PariTok | 1.3.16 | OpenAI, Anthropic | Both unsupported, retrieval-disabled mode unavailable |
| Presidio | 2.2.366 | Local | Skipped, `presidio-analyzer` unavailable |

All five named selections were submitted to the driver. No named comparator
binary or Presidio analysis ran on this machine. Direct Orno runs repeated
as each selection probed availability. Comparator retention remains unverified.
The driver records tool, version, dialect and reason in
[the captured comparator rows][comparator-results].

## Interpreting the run

The benchmark proves task evidence survived this CLI path and checks accounting
and privacy on the observed boundaries. Provider usage and cache counters are
synthetic. Payload sizes come from captured HTTP bodies. Use representative
workloads and an explicitly approved live-provider budget to measure model
quality, real cache behavior and billed cost. The live lane was unavailable
in this run. Middleware remains opt-in. Default promotion needs a separate
decision based on those measurements.

[native-results]: ../../crates/orno-cli/tests/fixtures/middleware/bench/results.jsonl
[compat-driver]: ../../crates/orno-cli/tests/fixtures/middleware/compat/README.md
[comparator-results]: ../../crates/orno-cli/tests/fixtures/middleware/bench/comparators.jsonl
