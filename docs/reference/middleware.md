# Middleware

Orno has five built-in middleware controls. Each is off until a pipeline or an
agent enables it. Configure them in the value returned by
[`plan()`](pipeline-js.md#plan) or by the plan callback in either SDK.
[Python and npm examples](../../examples/sdk-pipelines.md#configure-middleware).

## Policy resolution

Pipeline `middleware` sets the defaults. For each key in an agent's
`middleware` object, omission inherits the default, an object replaces that
control's full settings, and `false` disables it. Orno resolves each delegated
agent by its own declaration. Pipeline defaults protect command-only and
run-level surfaces.

This example enables command projection and email redaction by default.
`review` keeps its approved allowlist and narrows the model-visible catalog.
`literal` overrides the default command projection for its Bash calls.

```js
export function plan() {
  return {
    budget: { max_agent_calls: 2, timeout_secs: 90 },
    middleware: {
      command_filter: {},
      pii: {
        recognizers: [{ id: "email", kind: "email", action: "redact" }],
      },
    },
    agents: {
      review: {
        provider: "openai",
        model: "gpt-5-mini",
        allowed_tools: ["Read", "Glob"],
        middleware: {
          context_budget: {
            window_tokens: 16000,
            completion_reserve: 2000,
            tools: ["Read"],
          },
          cache_telemetry: {},
        },
        policy: {
          max_iterations: 4, max_total_tokens: 12000, max_tool_calls: 4,
          max_subagent_depth: 0, allow_mutations: false, allow_network: false,
          roots: ["."],
          on_parse_error: "fail",
        },
      },
      literal: {
        provider: "openai",
        model: "gpt-5-mini",
        allowed_tools: ["Bash"],
        middleware: { command_filter: false },
        policy: {
          max_iterations: 4, max_total_tokens: 12000, max_tool_calls: 4,
          max_subagent_depth: 0, allow_mutations: true, allow_network: true,
          on_parse_error: "fail",
        },
      },
    },
  };
}

export async function run(ctx) {
  const result = await ctx.agent.review("Read README.md and summarize its setup steps.");
  return result.text;
}
```

Run `orno plan pipeline.js` to inspect effective controls and stage order without
spawning MCP. Wildcard expansion is pending until startup. Privacy inspection
reports rule counts and masks sensitive settings.

## Controls

| Key | Setting | Behavior |
| --- | --- | --- |
| `command_filter` | `{}` | Projects recognized [Bash command output](#command-filter-packs) while keeping status and failure evidence. |
| `compression` | `{}` | Shrinks eligible repeated log lines or repeated items in JSON arrays on the model-facing copy. It preserves unique evidence, call IDs and the event's original safe excerpt. |
| `context_budget` | `{ window_tokens, completion_reserve, tools? }` | Optionally selects a subset of authorized schemas, reserves completion room, and evicts complete eligible turns. Protected input that cannot fit fails before transport. Token estimates use a byte proxy. |
| `pii` | `{ fields?, recognizers? }` | Applies local redaction or blocking to matched values before disclosure or effects. Incomplete Bash streams are replaced with omission metadata. The complete sibling still follows its own privacy checks. |
| `cache_telemetry` | `{}` | Includes optional provider cache observations on response events. Existing billing and budget counters keep using their normalized usage and configured prices. |

The model-visible selection intersects the allowlist. Dispatch still applies the
agent's tool and effect authorization. Use a positive `completion_reserve`
smaller than `window_tokens`.

### How `context_budget` evicts

Before each model request, `context_budget` estimates the input size. When the
estimate exceeds `window_tokens - completion_reserve`, it drops the oldest
complete turns (a tool-call batch stays together with its results) until the
request fits. The system prompt, task, selected tool schemas and newest turn are
protected. If protected input alone is over the limit, the call fails with the
`context_overflow` failure kind before anything is sent.

Eviction is silent: no event is emitted, only a `debug` log line with
`evicted_messages`. The estimate is about 4 bytes per token over the
provider-shaped request JSON. Code and non-English text tokenize denser than
that, so the estimate undercounts for them. Set `window_tokens` about 25% below
the model's real context window to leave headroom.

For field rules, supply an ID, a JSON pointer, and `action: "redact"` or
`"block"`. Recognizer rules take an ID and action plus `kind: "email"`,
`"luhn"`, or `"regex"`. A regex rule also takes `pattern`. A policy can refuse
an altered effect target, unsafe argument, or invalid transformed schema. Existing
credential redaction applies alongside local rules.

## Command filter packs

`command_filter: {}` enables the supported command packs for Bash. Orno runs
the original literal invocation and projects its captured result for the model.
`ctx.cmd` keeps its separate output contract.

| Pack | Supported command families | Evidence kept |
| --- | --- | --- |
| Cargo tests | `cargo test`, including named test filters | Counts, failed tests, assertions and locations |
| Git | `git diff`, including literal pathspecs after `--`, and `git status` | File names, complete changed hunks and status entries |
| Test runners | pytest, Vitest and Jest JSON reports, and `go test -json` | Test or package identity, failures, diagnostics and totals |
| Diagnostics | `cargo check`, `cargo clippy`, `tsc --noEmit`, `ruff check`, and ESLint | Distinct diagnostics with locations, notes and fixes |
| Builds | BuildKit output from `docker build` or `docker buildx build`, Gradle, and Maven | Terminal status, failed tasks or steps, and causal output |
| Infrastructure | Kubernetes event JSON and Terraform machine-readable plan output | Event identity and messages, plan actions, and diagnostics |

Test script wrappers such as `npm test`, `pnpm test`, and `make test` need an
identifiable supported runner and transcript. Passing a recognized command
name alone does not establish eligibility. Each pack checks its argument
shape and report format. Unknown formats, ambiguous transcripts and results
that cannot be projected inside the output cap use the bounded fallback. The
newer packs require complete captures. Existing Cargo test projection can
also use a proven progress gap.

## Stage order

Tool privacy precedes command projection. On each model send, Orno selects
schemas, compresses eligible results, applies request privacy, fits context when
configured, and checks final egress. Summary and repair sends use the same
request boundary. Provider cache observations are attached after the response.

## Provider usage limits

Orno uses the published GenAI 0.7.7 SDK. Its Anthropic and native Ollama adapters
combine usage counts with signed 32-bit arithmetic before Orno receives the
response. Oversized usage counts can produce incomplete accounting. In
release builds, an overflowing total can wrap and Orno clamps negative
values to zero. This can undercharge `max_total_tokens` and cost budgets.
Aggregate overflow can panic in builds with overflow checks enabled. This
limitation applies even when cache telemetry is disabled.
If you operate a proxy or a custom endpoint for either protocol, return valid
usage counts and keep their aggregates within the signed 32-bit range.

## Privacy limits

Privacy is rule-based. Review which values and boundaries your rules cover.
Rules apply at supported request, tool dispatch, event, settlement, and
recording boundaries. Some file-tool diagnostics can still include raw paths
on operator stderr. Examples include Glob search roots, file-walk errors, and
symlink refusals. Review external service retention separately.

With `pii` enabled, Orno checks the application-level provider completion URL
and any planned capability-probe URL before sending either request. Only
HTTP(S) URLs are accepted. URLs with userinfo such as `user:pass@` are
refused, and the protected client disables redirects. This check covers the
provider URL. Environment proxy hops and proxy URL credentials are outside its
scope. Recognizers inspect the serialized URL and host without
percent-decoding arbitrary personal data in URL components. Secret matching
still checks the registered encoded forms of known secrets.

A privacy refusal, missing authentication, or protected client setup failure
can occur before either LLM request lifecycle event is emitted. A parent's
privacy rules can also block a structured child `Respond` result that exceeds
the parent's model-facing tool output cap. If a workload's only evidence was
in a suppressed stream, the model may be unable to finish it.

See [events](events.md#llm_response_received) for usage fields,
[recording and replay](pipeline-js.md#recording-replay-and-resume) for policy
compatibility, and the [benchmark guide](../how-to/benchmark-middleware.md) for
measured cases and coverage limits.
