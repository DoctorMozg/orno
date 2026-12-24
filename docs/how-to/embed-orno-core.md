# How to embed orno-core in a Rust application

Drive orno's agent loop from your own Rust code, without a JS pipeline. This guide is for applications that already own their state, such as a video-generation app that keeps the conversation in its own database, runs its own MCP servers and asks a human before it spends GPU time. You build a `LoopAgent`, hand it an `AgentRequest` with the stored history, and get back the messages the call added. At run time the loop enforces the iteration, token and tool-call caps, the allowed tool list, and effect and domain denials on each call. The plan-time checks a pipeline runs are skipped, so apply the rules in [what a direct embed does not check](#what-a-direct-embed-does-not-check) yourself.

## Quick start

`Cargo.toml`, with the JS VM, the MCP client and the sandbox runtime left out:

```toml
[dependencies]
orno-core = { version = "3", default-features = false }
async-trait = "0.1"
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

A complete `main` that runs one call and builds the next history:

```rust
use std::collections::BTreeMap;
use std::sync::Arc;

use orno_core::agent::{Agent, AgentRequest, LoopAgent, LoopAgentConfig};
use orno_core::events::{InMemorySink, Redactor};
use orno_core::llm::{GenAiTransport, GenAiTransportOptions, OrnoChatMessage};
use orno_core::pipeline::{AgentPolicy, RetryPolicy};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Keyed by env var name; the transport and the redactor both read this map.
    let secrets = BTreeMap::from([(
        "ANTHROPIC_API_KEY".to_string(),
        std::env::var("ANTHROPIC_API_KEY")?,
    )]);

    let mut options = GenAiTransportOptions::default();
    options.env_key_fallback = false;
    let transport = Arc::new(GenAiTransport::from_providers_with_options(
        ["anthropic"],
        &secrets,
        options,
    )?);
    let sink = Arc::new(InMemorySink::new());

    let agent = LoopAgent::new(LoopAgentConfig {
        transport,
        sink: sink.clone(),
        redactor: Arc::new(Redactor::new(&secrets)),
        body_excerpt_max_bytes: 2048,
        tools: Vec::new(),
    });

    let policy: AgentPolicy = serde_json::from_value(json!({
        "max_iterations": 4,
        "max_total_tokens": 50_000,
        "max_tool_calls": 0,
        "max_subagent_depth": 0,
        "allow_mutations": false,
        "allow_network": false,
        "max_parse_retries": 0,
    }))?;

    // Load this from your conversation store.
    let history: Vec<OrnoChatMessage> = Vec::new();

    let req = AgentRequest {
        agent_name: "storyboarder".into(),
        initial_prompt: "Write a three-shot storyboard for a 10-second product teaser.".into(),
        history: history.clone(),
        system: Some("You write storyboards for short product videos.".into()),
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        effort: None,
        policy,
        middleware: Arc::default(),
        allowed_tools: Vec::new(),
        depth: 0,
        parent_budget: None,
        ancestor_roots: Vec::new(),
        output_schema: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        price: None,
        cancel: None,
        stream: None,
        workspace: None,
    };

    let run = agent.run("run_local", "storyboarder#1", req).await;

    // Valid on success and on failure: store it before you look at the result.
    let mut next_history = history;
    next_history.extend(run.transcript);

    let output = run.result?;
    println!("{}", output.content);
    println!("{} tokens, {} events", output.total_tokens, sink.snapshot().len());
    Ok(())
}
```

`run_id` and `node_id` are free-form strings that label the events the call records. The CLI uses `run_<ULID>` and `<agent>#<n>`, and you can use your own job and step ids.

## Pick cargo features

All four features are on by default. Turn them off with `default-features = false` and add back what you use.

| Feature    | Adds                                                                 | Without it                                                                                       |
| ---------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `script`   | The JS VM (`rquickjs`), `orno_core::script`, the runner and tape re-exports in `orno_core::execution` | No pipelines. The agent loop, tools and transport are unaffected.                                |
| `mcp`      | `RmcpClient` (rmcp, process-wrap)                                    | `McpClient`, `McpTool` and `McpToolHandler` stay, so a custom client still works.                |
| `mcp-auth` | OAuth client credentials for http MCP servers, pulling in `oauth2` and `chrono`. Implies `mcp`. | `RmcpClient::new_http` refuses `oauth_client_secret` and `oauth_private_key_jwt` servers with a `McpError::HandshakeFailed` that names `mcp-auth`. Bearer, basic and header auth keep working. |
| `sandbox`  | The bubblewrap runtime. In a direct embed, pass a backend to `builtin_handlers` (see [tools](#register-tools-on-the-agent-allow-them-per-request)). | `SandboxSpec` still parses. A spec that declares a sandbox fails at run start, and a sandboxed `Bash` call in a direct embed is denied. With the feature on but no backend, every sandboxed `Bash` call is denied too. |

A loop with host-owned MCP servers over stdio pipes needs only `mcp`:

```toml
orno-core = { version = "3", default-features = false, features = ["mcp"] }
```

## Load a JS pipeline from Tokio

With the `script` feature enabled, use `ScriptVm::load_async` to read the entry and await module evaluation. If you need to verify the entry's BLAKE3 digest before evaluating it, use `ScriptEntry::read_async`, check `entry.blake3()`, then pass the same entry to `ScriptVm::load_entry_async`. The VM evaluates the bytes you checked.

Call `vm.plan_async(env).await` to evaluate the plan. Once you have accepted the resulting spec and prepared its redactor, `vm.admit_console_async(&spec, &redactor).await` waits for the deferred console records to flush. `ScriptRunner::run` also handles console admission. Dropping a VM inside a Tokio runtime signals shutdown and joins the VM thread on the blocking pool.

Synchronous callers can continue using `ScriptEntry::read`, `ScriptVm::load`, `ScriptVm::load_entry`, `vm.plan`, and `vm.admit_console`.

### Register a workspace provider for live JS runs

Register a `WorktreeExecutor` under the `"worktree"` node kind so `ctx.worktree.create` can create checkouts. Register the same executor with `NodeRegistry::register_workspace_provider` to enable workspace binding and run-end cleanup.

```rust
use std::sync::Arc;

use orno_core::node::{NodeRegistry, WorktreeExecutor};

let mut registry = NodeRegistry::new();
let worktrees = Arc::new(WorktreeExecutor::new(repo, sink));
registry.register("worktree", worktrees.clone());
registry.register_workspace_provider(worktrees);
```

A custom `orno_core::node::WorkspaceProvider` can resolve handles and return the paths kept after a run independently of the node executors. A live call with a workspace and no provider rejects with `executor_error`. Strict replay uses recorded answers and skips both provider hooks.

### Run a custom Rust executor

With the `script` feature enabled, register a trusted in-process `NodeExecutor` under a custom name. It receives a `NodeRequest::Custom` with a bare name and an opaque JSON payload and returns its JSON in `NodeResponse.output`. Use `ScriptRunner::run_with` and an external event channel to submit the call. In this example, `score_executor` implements `NodeExecutor`, and `inputs` contains the admitted `ScriptRunInputs`, including a resolved spec and run budget.

```rust
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use orno_core::execution::{RunnerConfig, ScriptRunner};
use orno_core::node::{CustomNodeRequest, NodeRegistry};
use orno_core::script::{HostCall, ScriptEvent, ScriptRun};
use serde_json::json;
use tokio::sync::mpsc;

let mut registry = NodeRegistry::new();
registry.register_custom("score", score_executor)?;
let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
let (events, incoming) = mpsc::unbounded_channel();
let (reply_tx, mut replies) = mpsc::unbounded_channel();

let call_id = NonZeroU64::MIN;
let call = HostCall::external_custom(
    call_id,
    CustomNodeRequest { name: "score".into(), payload: json!({ "score": 17 }) },
    1,
    Some(Duration::from_secs(2)),
    reply_tx,
)?;
events.send(ScriptEvent::Call(call))?;

let (outcome, reply) = tokio::join!(
    runner.run_with(inputs, |_| Ok(ScriptRun::external(incoming))),
    async move {
        let reply = replies.recv().await;
        if let Some(answer) = &reply {
            assert_eq!(answer.id, call_id);
            let _ = events.send(ScriptEvent::Finished(Ok(None)));
        }
        reply
    },
);
```

Names start with an ASCII letter and may contain ASCII letters, digits, `_` and `-`. Each registration must use a unique name outside the built-in names and keys. An agent or command declared as `custom/score` takes priority over the custom executor named `score`. Use a positive sequence per name to give each call a unique node ID, such as `custom/score#1`. JS and SDK callers can use agent, command, worktree and merge operations.

Custom calls share `max_cmd_calls` and `max_parallel_calls` with commands. The effective timeout is the earlier of the call's optional timeout and the remaining run time. A call timeout rejects the reply. A run timeout records the active call's failure and closes the run's event channel. `RunnerConfig.max_node_output_bytes` limits each serialized JSON input and result, including the protected form. The run's privacy middleware and redactor check the name and protect the JSON. A tape stores protected answers, and strict replay can serve them without invoking the executor.

## Build the transport

`GenAiTransport::from_providers_with_options` builds one client per provider you name. Name every provider your requests use: a request for a provider you did not register fails with `LlmError::ConfigError`, also when it carries a `base_url` override.

```rust
let mut options = GenAiTransportOptions::default();
options.env_key_fallback = false;       // keys come from `secrets` only
options.top_level_cache_marker = true;  // the default
let transport = GenAiTransport::from_providers_with_options(
    ["anthropic", "openrouter"],
    &secrets,
    options,
)?;
```

`GenAiTransportOptions` is `#[non_exhaustive]`, so start from `Default` and assign fields.

| Field                    | Default | Effect                                                                                                                                |
| ------------------------ | ------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `env_key_fallback`       | `true`  | A key missing from `secrets` is read from its env var (`ANTHROPIC_API_KEY`, ...). `false` never reads the environment.                 |
| `top_level_cache_marker` | `true`  | Adds the top-level automatic `cache_control` when a request enables the prompt cache. See [prompt caching](#cache-the-prompt-prefix). |

**Pass keys in the secrets map.** The map is keyed by env var name, and `provider_api_key_env("anthropic")` returns `Some("ANTHROPIC_API_KEY")`. With `env_key_fallback = true`, each registered provider's key is read from the environment once, at construction, and added to the transport's redactor. A key exported later is not used on `base_url` requests, while the provider's default client may still read it from the environment, and that late key is not redacted. With `env_key_fallback = false`, a default-endpoint request whose key is missing from the map fails with `LlmError::ConfigError`, and a `base_url` request sends an empty key.

Error text from the transport is redacted for every secrets-map value, every env key read at construction, and the credential headers (`authorization`, `proxy-authorization`, `x-api-key`, `api-key`) of the request that failed. The body of a 2xx reply to a streamed request that is not server-sent events is dropped rather than echoed.

**`base_url` overrides.** The path is normalized to end in one `/`, so `/v1`, `/v1/` and `/v1//` are the same base, and a query string such as `?api-version=2024-06-01` is kept on the completion route and on effort probes. A `base_url` that is not http(s), carries a user name or password, or has no host is refused before anything is sent.

The four built-in providers are described by `ProviderDescriptor::builtins()`, and `KNOWN_PROVIDERS` lists their names. `ProviderDescriptor::builtin("anthropic")` gives a provider's protocol (`ProviderProtocol::Anthropic`) and its key env var.

### Serve your own provider

A custom `LlmTransport` can serve a provider name orno does not know. Validation rejects unknown names, so register each one through `ValidationOptions`:

```rust
use orno_core::llm::ProviderDescriptor;
use orno_core::pipeline::{PipelineSpec, ValidationOptions};

let options = ValidationOptions::default().with_provider(ProviderDescriptor::custom("acme"));
spec.validate_with(&options)?;
// or, for a plan value: PipelineSpec::from_plan_value_with(value, declared, &options)
```

`validate` and `from_plan_value` accept only the built-in providers. A custom name that repeats a built-in one is ignored, and the built-in descriptor wins.

Three trait methods have defaults written for in-process transports. A transport that talks to a network service should override them:

- **`prepare_protected(req, policy)`** runs before the loop records a request start on a privacy-protected call. Check every URL the transport will reach with `policy.check_destination(url)`; it returns `AgentError::PrivacyBlocked` for a refused destination. `DestinationPolicy::unrestricted()` only checks the URL shape, and `DestinationPolicy::from_middleware(middleware)` also applies the agent's `pii` rules.
- **`resolve_effort(req, policy)`** reports the effort level sent for `req`. Probe an endpoint you did not prepare only when `policy.allows_unprepared_probe()` is true, which is the case without `pii`.
- **`estimate_input_bytes(req)`** sizes a request for the context budget. The default is `middleware::budget::wire_input_bytes`, the OpenAI-compatible wire shape. Override it when your wire format is much larger or smaller, so history eviction and the final estimate use the same number. `GenAiTransport` uses the Anthropic shape for `anthropic` and the default for the others.

To show a validated plan in an inspector, use `PipelineSpec::to_plan_display_value`.
If your host knows the declared values, pass them and the declared names to
`to_plan_display_value_with` so credentials in free text are masked too.

## Build the agent and the request

### Register tools on the agent, allow them per request

`LoopAgentConfig.tools` is every handler the agent can dispatch to. `AgentRequest.allowed_tools` is the subset this call exposes to the model.

```rust
use orno_core::sandbox::{Bwrap, SandboxBackend};
use orno_core::tool::{ToolHandler, builtin_handlers};

let redactor = Arc::new(Redactor::new(&secrets));
let backend = Bwrap::locate()
    .ok()
    .map(|backend| Arc::new(backend) as Arc<dyn SandboxBackend>);
let mut tools: Vec<Arc<dyn ToolHandler>> = builtin_handlers(&redactor, 2048, backend);
tools.push(Arc::new(ApproveRender { approvals: approvals_tx }));   // defined below

let agent = LoopAgent::new(LoopAgentConfig {
    transport,
    sink,
    redactor,
    body_excerpt_max_bytes: 2048,
    tools,
});

req.allowed_tools = vec!["Read".into(), "approve_render".into()];
```

`Bwrap::locate()` looks for `bwrap` on `PATH` and returns a `SandboxError` without the `sandbox` feature, off Linux, or when `bwrap` is missing. Embedders can supply their own `SandboxBackend`. Every `Bash` call under a `policy.sandbox` requires an available backend and the `sandbox` feature.

The call fails before any model request when the request is inconsistent:

- `AgentError::UnregisteredTool { name }`: `allowed_tools` names a handler the agent does not have.
- `AgentError::InvalidPolicy`: a jailed tool (`Read`, `Write`, `Edit`, `Grep`, `Glob`, or any handler whose `requires_jail()` is `true`) is allowed and `policy.roots` is empty. Also raised for `max_iterations: 0`, an empty prompt with an empty history, a malformed history, or `output_schema` with `max_tool_calls: 0`.

`LoopAgent::with_defaults(transport, sink)` is a shortcut with no tools, a no-op redactor and 2048-byte excerpts.

### Write the policy as JSON

`AgentPolicy` has no `Default`, and a struct literal needs all 24 fields. Deserialize it instead. Six keys are required and the rest take their documented defaults. Unknown keys are rejected.

```rust
let policy: AgentPolicy = serde_json::from_value(json!({
    "max_iterations": 12,
    "max_total_tokens": 200_000,
    "max_tool_calls": 20,
    "max_subagent_depth": 0,
    "allow_mutations": true,
    "allow_network": false,
    "max_parse_retries": 1,
    "roots": ["/srv/renders/job-42"],
}))?;
```

The keys match the `policy` block of a pipeline. See [Pipeline JS](../reference/pipeline-js.md) for every field.

### Retries, deadlines and worktrees

```rust
use std::time::{Duration, Instant};

req.retry = RetryPolicy { max_attempts: 5, base_delay_ms: 1_000, max_delay_ms: 20_000 };
req.deadline = Some(Instant::now() + Duration::from_secs(300));
```

- `retry` applies to this call's LLM requests. `max_attempts` counts the first attempt. Pipelines require `max_attempts` from 1 to 10, `base_delay_ms` above 0 and `max_delay_ms` at least `base_delay_ms`. A direct embed skips those checks, so keep to them yourself. Which failures are retried is fixed.
- `deadline` is copied onto each LLM request so a retry wait past it is not taken, and handlers see it as `ToolInvocation.deadline`. It does not stop the loop. For a hard stop, cancel at the deadline (see [cancel and resume](#cancel-and-resume)).
- `workspace` binds the call to a directory: the `cmd.<name>` command tools built by `command_tool_handlers(&commands, &shell, stderr_tail_bytes)` start there, and handlers see it as `ToolInvocation.workspace`.

Set `output_schema` to a JSON Schema to get a validated answer in `AgentOutput.json`. The loop then exposes a `Respond` tool, which counts as a tool call.

### What a direct embed does not check

A pipeline runs the plan-time checks in `pipeline/checks.rs` before any call. A `LoopAgent` you build yourself never runs them, and the rules below have no run-time counterpart. Apply them yourself:

- **Shell confinement.** With `Bash` allowed and no `unconfined_shell: true`, a pipeline refuses `allowed_domains` or `rw` roots unless a `sandbox` confines the shell. A direct embed refuses nothing, so the shell reaches any host and any path. A `sandbox` confines it only when both hold:
  - Next to `allowed_domains`, the sandbox has `network: false`. With `network: true` the shell shares the host network, and domain rules do not bind it.
  - Next to `rw` roots, every sandbox `rw` path is absolute and inside an `rw` root. With an `ro` root, each `rw` path must also be clear of every `ro` root, and `Bash` needs a sandbox even with `unconfined_shell: true`. `Bash` with an `ro` root and no sandbox is still denied per call.

  A `sandbox` on an agent without `Bash`, and an invalid `sandbox` spec, pass unnoticed too.
- **`bash_env`.** Names must be non-empty, free of `=` and NUL, and not `LD_*` or `DYLD_*` loader variables. `set` values must be free of NUL, and `set.PATH` needs a `sandbox`.
- **Roots.** No root may contain `..`, because the jail check is lexical and lets `/work/../etc` through. `roots[0]` must be `rw`, since relative paths and the Bash cwd resolve against it.
- **Budgets.** `max_total_tokens` above 0, `max_tool_calls` above 0 whenever tools are allowed, `max_message_history_bytes` set when `on_history_overflow` is `summarize`, and `max_output_tokens` above 0 and below the context budget's `window_tokens`.
- **Cost.** `max_cost_usd` must be finite and above 0, and every price field finite and at least 0. Without `AgentRequest.price`, the `max_cost_usd` cap is not enforced: the loop logs a `tracing` warning per response and carries on. Give a price to the agent and to every subagent it can reach.
- **Model and endpoint.** `effort` must not be combined with a legacy effort suffix on the model name, and the provider must be a built-in one or one registered through `ValidationOptions` (see [Serve your own provider](#serve-your-own-provider)). To check an endpoint override, call `pipeline::checks::check_endpoint(agent, base_url, headers)`, which is `pub`.
- **Middleware.** The `middleware` settings are not validated.
- **Subagents.** A child's `max_subagent_depth` must be at most the parent's minus one. A child with `allow_mutations` or `allow_network` beyond its parent's is still caught at run time: its subagent tool carries the child's effect, so the parent's policy denies each call to it. Only an `allow_context_writes` beyond the parent's goes unchecked. A child's roots and its shell beside an ancestor's `ro` root are still checked on each call.
- **Warnings.** `pipeline::checks::warnings` (domain lists under `allow_network: false`, MCP tools next to roots or domains) never runs. It is `pub`, so call it with your agents as a `BTreeMap<String, AgentConfig>`.

An effect mismatch, such as a `Mutations` tool under `allow_mutations: false`, is no up-front error either. It surfaces as a denied call.

**A confined shell next to domain rules and an `rw` root** looks like this, checked with the same `pub` functions a pipeline uses:

```rust
use std::path::{Path, PathBuf};

use orno_core::pipeline::RootMode;
use orno_core::sandbox::{Bwrap, SandboxSite, prepare};

let mut policy: AgentPolicy = serde_json::from_value(json!({
    "max_iterations": 12,
    "max_total_tokens": 200_000,
    "max_tool_calls": 20,
    "max_subagent_depth": 0,
    "allow_mutations": true,
    "allow_network": true,
    "max_parse_retries": 1,
    "allowed_domains": ["api.example.com"],
    "roots": ["/srv/renders/job-42"],
    // No network for the shell, and writes only inside the rw root.
    "sandbox": {"rw": ["/srv/renders/job-42/out"], "network": false},
}))?;

let rw_roots: Vec<PathBuf> = policy
    .roots
    .iter()
    .filter(|root| root.mode() == RootMode::Rw)
    .map(|root| root.path().to_path_buf())
    .collect();
let mut errors: Vec<String> = Vec::new();
if let Some(sandbox) = &policy.sandbox {
    sandbox.check("sandbox", &mut errors);
    if sandbox.network || !sandbox.rw_within(&rw_roots) {
        errors.push("sandbox does not confine Bash".into());
    }
}
if !errors.is_empty() {
    return Err(errors.join("; ").into());
}

// Canonicalizes the paths, rechecks rw against the roots, and needs bwrap.
let site = SandboxSite {
    spec: policy.sandbox.as_mut().expect("set above"),
    roots: Some(policy.roots.as_slice()),
};
let backend = prepare([site], Path::new("/srv/renders"), Bwrap::locate)?;
let tools = builtin_handlers(&redactor, 2048, backend);
```

- `SandboxSpec::check(at, &mut errors)` reports shape problems without touching the file system. `at` prefixes each message.
- `SandboxSpec::rw_within(&roots)` is `true` when every `rw` path is absolute and lexically inside one of `roots`.
- `sandbox::prepare(sites, base, locate)` is the run-start step of a pipeline. It obtains a backend through `locate`, resolves relative paths against `base`, canonicalizes them, and rechecks `rw` against the roots once symlinks are followed. It fails with `SandboxError::FeatureDisabled` without the `sandbox` feature, and with a `SandboxError` when `bwrap` is missing or a path does not resolve. Call it before running the pipeline so mounts are checked against the real directories. A sandboxed `Bash` call requires a backend.

## Carry history across calls

`AgentRun.transcript` holds exactly the messages this call added, so `history` followed by `transcript` is the next valid `history`:

```rust
let run = agent.run(&job_id, &step_id, req).await;
store.append(&conversation_id, &run.transcript).await?;   // your store
match run.result {
    Ok(output) => { /* show output.content */ }
    Err(err) => { /* the transcript is still valid: store first, then report */ }
}
```

`OrnoChatMessage` serializes with serde (`{"role": "user", "content": "..."}`), so a JSON column round-trips it.

The transcript contains, in order:

1. A `ToolResult` with `INTERRUPTED_TOOL_RESULT` for each call your history left open.
2. The `User` message for `initial_prompt`, when it is not empty.
3. Every assistant turn and tool result the loop produced.

It never contains compaction summaries. When `max_message_history_bytes` trims or summarizes old turns, only the model's view changes and your history stays intact.

Two constants in `orno_core::agent` mark synthetic results:

| Constant                  | Value                                            | When                                                                                         |
| ------------------------- | ------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `INTERRUPTED_TOOL_RESULT` | `"interrupted: the tool call did not complete"`  | A call your history left open, a cancelled call, or a failed call's unfinished calls. Also stands in for a result withheld after the call ran, so do not assume it had no side effect. |
| `RESPOND_ACCEPTED_RESULT` | `"accepted"`                                     | The `Respond` call that ended an `output_schema` run.                                        |

**History shape rules.** Each `ToolCalls` message must be followed directly by one `ToolResult` per call. Only the last turn may stay open, and the loop closes its missing results with `INTERRUPTED_TOOL_RESULT`. Any other shape fails with `AgentError::InvalidPolicy`. `initial_prompt` may be empty only when `history` is not, which continues the conversation without a new user turn.

## Gate the loop with hooks

`LoopHooks` provides five awaited callbacks. Each defaults to `Ok(())`. This ledger uses three of them to track model calls and journal finished tool calls.

```rust
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

use async_trait::async_trait;
use orno_core::agent::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks};
use orno_core::llm::{OrnoChatMessage, OrnoChatToolCall};

struct Ledger {
    paid_requests_left: AtomicU32,
    rows: Mutex<Vec<String>>,
    // Write this to durable storage in a real app; see the restart note below.
    journal: Mutex<Vec<(OrnoChatToolCall, OrnoChatMessage)>>,
}

#[async_trait]
impl LoopHooks for Ledger {
    async fn before_llm_call(&self, ctx: &HookContext<'_>, kind: LlmCallKind) -> Result<(), HookAbort> {
        // Compaction summaries are paid requests too.
        let label = if kind == LlmCallKind::Summary { "summary" } else { "turn" };
        self.paid_requests_left
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1))
            .map(|_| ())
            .map_err(|_| HookAbort::new(format!("{} {label}: credit exhausted", ctx.agent_name)))
    }

    async fn before_dispatch(&self, ctx: &HookContext<'_>, turn: &AssistantTurn<'_>) -> Result<(), HookAbort> {
        let mut rows = self.rows.lock().expect("ledger lock");
        for call in turn.calls {
            // Arguments here are raw (no `pii` filter, no secret redaction), so log names only.
            rows.push(format!("{}#{} tool_use {} {}", ctx.node_id, ctx.iteration, call.call_id, call.fn_name));
        }
        Ok(())
    }

    async fn after_result(
        &self,
        ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        // `call` has protected arguments and `result` is the exact `ToolResult` the transcript gets.
        if ctx.depth == 0 {
            self.journal.lock().expect("ledger lock").push((call.clone(), result.clone()));
        }
        Ok(())
    }
}

let ledger = Ledger { paid_requests_left: AtomicU32::new(40), rows: Mutex::default(), journal: Mutex::default() };
let agent = LoopAgent::new(config).with_hooks(Arc::new(ledger));
```

| Hook              | Fires                                                                                          | An abort                      |
| ----------------- | ---------------------------------------------------------------------------------------------- | ----------------------------- |
| `before_llm_call` | Before every paid model request, `LlmCallKind::Turn` or `LlmCallKind::Summary` (compaction).    | Sends nothing.                |
| `before_llm_request` | After `before_llm_call`, with the protected provider request. | Sends nothing. |
| `after_llm_call` | After model usage is charged and response middleware protects the reply. | Stops before the reply enters history or dispatch. |
| `before_dispatch` | Before a turn's tool calls run, with arguments as the model sent them and reasoning verbatim.  | Runs none of the calls.       |
| `after_result`    | After each tool result, with the exact `ToolResult` message history and transcript receive.    | Skips the turn's later calls. |

- The request observer receives the provider copy without the endpoint override, which can carry credentials. The response observer sees protected tool arguments in a copy of the reply. Under `pii` both observers omit reasoning changed by the privacy policy.
- `before_dispatch` sees tool arguments and reasoning as the model sent them, without `pii` filtering or secret redaction.
- When `pii` is enabled, the response privacy check covers the turn text, tool names and IDs, and readable data in provider blocks in `raw`. Opaque raw fields pass through.
- `after_result` sees the call and result prepared for core history and the transcript. Apply your application's data policy before storing hook inputs. Read the transcript for `INTERRUPTED_TOOL_RESULT` closures, which skip the hook.

Hooks have no timeout of their own. An abort that reaches the root call
returns `AgentError::HookAborted { hook, reason }`, where `hook` is the method
name.

- At depth 0, `answer_unless_cancelled` skips the hook if the call is already
  cancelled. Once the hook is waiting, a ready answer takes precedence over
  cancellation. Cancellation drops a still-pending hook. If an abort wins, it
  ends the call. If an allow wins, the loop checks cancellation again before
  sending another model request, running a tool, or accepting `Respond`.
  An allow from `after_result` for an already accepted `Respond` lets the call
  succeed with the answer it has.
- Subagents use the root cancellation signal and run the same hooks with their
  own `agent_name`, `depth`, and `iteration`. Cancellation takes precedence in
  a child hook and lets started child requests publish their terminal events.
  A child abort ends the run once it reaches root dispatch. Cancellation can
  still win while the child failure event is being published.

Make hook side effects idempotent or atomic. Put waits for human input in a tool.

## Add a middleware stage

A hook can only allow or abort a call. A `MiddlewareStage` can also rewrite it.
Register stages with `LoopAgent::with_middleware_stage`. Each stage sees
the provider copy of every model request, including the compaction summary, and
every reply. Stages run in the order you register them. Subagent loops driven by
the agent run them too.

```rust
use async_trait::async_trait;
use orno_core::middleware::{MiddlewareStage, StageOutcome, StageRequest, StageResponse};

struct HouseStyle;

#[async_trait]
impl MiddlewareStage for HouseStyle {
    fn name(&self) -> &str {
        "house_style"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        let system = stage.request.system.as_deref().unwrap_or_default();
        stage.request.system = Some(format!("{system}\nAnswer in British English.").into());
        StageOutcome::Continue
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        if stage.response.content.contains("DRAFT") {
            return StageOutcome::Abort { reason: "draft reply".into() };
        }
        StageOutcome::Continue
    }
}

let agent = LoopAgent::new(config).with_middleware_stage(Arc::new(HouseStyle));
```

Stages are trusted embedder code: they see what the built-in checks let through, and
the checks run around the whole chain, not between stages. A later stage sees an
earlier stage's edits before any check has looked at them.

Built-in middleware still applies around the chain:

- Before the chain, requests pass the identity and input privacy checks, so a
  stage never sees raw data that `pii` removes. The checks scan the provider and
  model names, non-credential endpoint headers, the prompt, the system prompt,
  message text, raw blocks, tool-call names, ids and arguments, tool-result ids
  and text, and tool declarations. Provider reasoning in earlier assistant
  messages is not scanned: it goes back verbatim, since the provider wrote it
  and may have signed it.
- After the request chain, existing messages must be unchanged and any
  appended messages must be plain user text. A violation ends the call with
  `AgentError::HookAborted` (`middleware.request`) before the transport is called.
  Input privacy checks changed system text, changed prompts and appended text.
- Stages may change the system prompt on conversation turns and the separate
  prompt on unseeded turns. They may set or lower a positive completion cap,
  and set or move a deadline earlier. Summary requests allow only tighter
  limits. The loop restores other fields, including the retry policy, from the
  protected request entering the chain and logs their names.
- Appended text applies to that provider request alone. Context fitting keeps
  it as fixed input while evicting whole units of existing history, retaining
  the newest unit and pinned task. If the protected input cannot fit, the
  call fails with `AgentError::ContextOverflow` before dispatch.
- Before the reply chain, response privacy checks the text, finish reason,
  tool-call names and ids, and raw blocks. Stages may edit reply text only.
  Leave tool-call arguments as received. The loop compares them by JSON value.
  Other edits end the call with `AgentError::HookAborted` (`middleware.response`)
  after the transport call. The reply stays out of the output and transcript.
  Validation and final egress precede the public `before_dispatch` hook and
  tool dispatch.
- `StageOutcome::Abort { reason }` ends the call with
  `AgentError::HookAborted { hook, reason }`, where `hook` is the stage's
  `name()`. Later stages do not run. An abort on a request sends nothing. An
  abort on a reply keeps it out of the returned call and the transcript only.
  By then the `llm_response_received` event's excerpt already carries the reply
  as the response check left it, and a turn streamed without `pii` has already
  sent its text deltas; neither is taken back. Keep personal data out of
  `reason`; only its length is logged.

## Cancel and resume

`cancel_pair()` returns a `CancelHandle` you keep and a `CancelSignal` you put on the request:

```rust
use orno_core::AgentError;
use orno_core::agent::cancel_pair;

// One pair per call: a cancel stays in force for every later call holding this signal.
let (handle, signal) = cancel_pair();
req.cancel = Some(signal);

// Elsewhere: a UI button, a shutdown hook, or this timer at the deadline.
let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(600);
let timer = tokio::spawn(async move {
    tokio::time::sleep_until(deadline).await;
    handle.cancel();
});

let run = agent.run(&job_id, &step_id, req).await;
timer.abort();   // the call is over; a late cancel would hit nothing
if matches!(run.result, Err(AgentError::Cancelled)) {
    // Store history ++ transcript and resume from it later.
}
```

The timer needs tokio's `time` feature.

- `cancel()` is idempotent and stays in force: it cancels every call holding a signal of the pair, now and later. Create a fresh pair for each call. Dropping the handle cancels nothing.
- Cancellation stops pending LLM requests, tool calls and [hooks](#gate-the-loop-with-hooks). Subagents observe the same signal and publish terminal events for started requests and child calls.
- When the call returns `AgentError::Cancelled`, the transcript closes every open call with `INTERRUPTED_TOOL_RESULT`, so `history ++ transcript` is a valid history.
- To resume, pass that history with a new `initial_prompt`, or with an empty one to let the model continue.

### Wait for a human inside a tool

Tool calls have no timeout of their own, so a handler can wait for an approval as long as it takes, and a cancel still drops it:

```rust
use async_trait::async_trait;
use orno_core::ToolError;
use orno_core::tool::{ToolEffect, ToolHandler, ToolInvocation};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

struct ApproveRender {
    approvals: mpsc::Sender<(String, oneshot::Sender<bool>)>,
}

fn queue_closed() -> ToolError {
    ToolError::Invocation {
        name: "approve_render".into(),
        source: "approval queue closed".into(),
    }
}

#[async_trait]
impl ToolHandler for ApproveRender {
    fn name(&self) -> &str {
        "approve_render"
    }
    fn description(&self) -> &str {
        "Ask a human to approve a render plan before any GPU time is spent."
    }
    fn schema(&self) -> Value {
        json!({"type": "object", "properties": {"plan": {"type": "string"}}, "required": ["plan"]})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let plan = args["plan"].as_str().unwrap_or_default().to_owned();
        let (answer_tx, answer_rx) = oneshot::channel();
        self.approvals.send((plan, answer_tx)).await.map_err(|_| queue_closed())?;
        // No timeout: the reviewer may answer tomorrow. A cancel drops this future.
        let approved = answer_rx.await.map_err(|_| queue_closed())?;
        Ok(if approved { "approved" } else { "rejected: revise the plan" }.to_owned())
    }
}
```

This needs tokio's `sync` feature.

The loop dispatches through `invoke_output`, which wraps the text from `invoke`
by default. To invoke a handler directly, build its context with
`ToolInvocation::new(run_id, node_id, call_id, &bash_env)` and set any optional
fields it needs.

For plan validation with custom handlers, pass
`ValidationOptions::default().with_tool(handler.descriptor())` to
`PipelineSpec::validate_with` or `PipelineSpec::from_plan_value_with`. Register the
same handler with `LoopAgentConfig.tools` for dispatch. Override `effects()`
to combine the mutation, network and context-write grants independently.

**A restart loses the call in progress.** The recipes in this guide store a call's transcript only after `agent.run` returns. If your process restarts while the gate waits, the call's transcript is never returned, so the whole call is lost, including tool calls in it that already ran. An agent resumed from the last stored history may run them again.

To narrow that, make side-effecting tools idempotent on an application key the handler checks itself, such as a domain job id, or the tool name plus its canonical arguments. Do not key on `call_id`: a resumed agent repeats its calls under new provider `call_id`s, so an id check never matches. Recording finished calls from `after_result`, as the ledger's `journal` does, still gives you an audit log, but not a dedup key: a call still running at the restart never reaches it, and the ledger skips subagent calls.

## Stream text deltas

Set `AgentRequest.stream` to a `StreamObserver`. `on_delta` is synchronous and runs on the transport's polling task, so forward to a channel and return:

```rust
use orno_core::llm::{StreamDelta, StreamObserver};
use tokio::sync::mpsc;

struct ToUi(mpsc::UnboundedSender<String>);

impl StreamObserver for ToUi {
    fn on_delta(&self, delta: &StreamDelta) {
        if let StreamDelta::Text { text } = delta {
            // A closed UI channel must not fail the model call.
            let _ = self.0.send(text.clone());
        }
    }
}

let (tx, mut rx) = mpsc::unbounded_channel();
req.stream = Some(Arc::new(ToUi(tx)));
```

- Deltas are raw, unredacted model text. The reply in `AgentOutput.content` and the transcript stays authoritative.
- Only conversation turns stream. Compaction summaries, subagents, and any request under the `pii` middleware do not.
- Deltas are not events: nothing reaches the `EventSink` for them.
- Reasoning arrives as `StreamDelta::Reasoning`, apart from the reply text; the `if let` above skips it.
- A streamed turn keeps the raw blocks whose stream completed (next section).

## Keep raw blocks and send images

**Raw blocks.** Provider content orno does not model, such as Anthropic's `server_tool_use`, comes back as `RawBlock { provider, model, data }` on `OrnoChatMessage::Assistant { raw, .. }` and `ToolCalls { raw, .. }`. Store them with the history. They are sent back only on requests to the same `provider`. A streamed reply carries the blocks that finished streaming, rebuilt for Anthropic only: at most 64 blocks and 4 MiB of block data per attempt, so blocks past either bound are left out, as is a block still open when the stream ends.

**Images in a user turn.** `initial_prompt` is text only. To send an image with the task, put a `User` message with images last in the history and leave the prompt empty. That pushed message is not in `run.transcript`, so store it yourself, before you call `agent.run`:

```rust
use orno_core::llm::ImagePart;

let image_msg = OrnoChatMessage::User {
    content: "Does this keyframe match shot 2 of the storyboard?".into(),
    images: vec![ImagePart::base64("image/png", keyframe_b64)?],
};
history.push(image_msg.clone());
// The transcript starts after the pushed turn, so store that turn before the call.
store.append(&conversation_id, &[image_msg]).await?;
req.history = history;
req.initial_prompt = "".into();

let run = agent.run(&job_id, &step_id, req).await;
store.append(&conversation_id, &run.transcript).await?;
```

`ImagePart::base64` accepts `image/png`, `image/jpeg`, `image/gif` and `image/webp` with non-empty data, and returns `LlmError::ConfigError` otherwise.

**Images from a tool.** Override `invoke_output` and return a `ToolOutput`. The loop calls `invoke_output`, so `invoke` only needs a text fallback:

```rust
use orno_core::tool::ToolOutput;

#[async_trait]
impl ToolHandler for Keyframe {
    // name, description, schema and effect as in ApproveRender
    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Ok("keyframe rendered".into())
    }

    async fn invoke_output(
        &self,
        _inv: ToolInvocation<'_>,
        args: Value,
        _model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        let png_b64: String = self.render(&args).await?;   // your renderer
        let image = ImagePart::base64("image/png", png_b64).map_err(|e| ToolError::Invocation {
            name: "keyframe".into(),
            source: Box::new(e),
        })?;
        Ok(ToolOutput { text: "keyframe for shot 2".into(), images: vec![image] })
    }
}
```

- Per call: at most 20 images, each at most 5 MiB of base64, at most 20 MiB in total. Over a limit, or with an invalid image, the whole call becomes a tool error.
- Only `anthropic` accepts images in tool results. Other providers fail the request with `LlmError::ConfigError` before it is sent.
- The `pii` middleware cannot scan images, so any request carrying one is blocked under `pii`.

## Cache the prompt prefix

Enable the prompt cache through the request's middleware:

```rust
use orno_core::middleware::ResolvedMiddleware;
use orno_core::middleware::cache::{CacheTtl, PromptCacheSettings};

req.middleware = Arc::new(ResolvedMiddleware {
    prompt_cache: Some(PromptCacheSettings { ttl: Some(CacheTtl::OneHour) }),
    ..ResolvedMiddleware::default()
});
```

| Provider                    | `top_level_cache_marker = true` (default)                                                                | `false`                           |
| --------------------------- | -------------------------------------------------------------------------------------------------------- | --------------------------------- |
| `anthropic`                 | Explicit breakpoints on the system prompt and the last tool, plus the top-level automatic `cache_control` | The two explicit breakpoints only |
| `openrouter`, `anthropic/*` | The top-level marker only                                                                                | No marker                         |
| `openai`, others            | The provider's own automatic caching                                                                     | Same                              |

Every marker uses the configured TTL, and `ttl: None` means 5 minutes. Cache hits show up in `AgentOutput.cache_read_tokens` and `cache_write_tokens`. Set `AgentRequest.price` with cache prices to get a cost in `total_cost_usd`.

## Bring your own MCP servers

With the `mcp` feature, `RmcpClient::from_pipes` speaks MCP over the pipes of a process you spawned. orno never spawns, signals, waits on or kills that process, and does not read its stderr.

```rust
use std::process::Stdio;
use std::time::Duration;

use orno_core::mcp::{McpClient, RmcpClient};
use orno_core::tool::{McpToolHandler, McpToolHandlerConfig, ToolEffect, ToolHandler};
use tokio::process::Command;

let mut child = Command::new("video-mcp-server")
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .spawn()?;
let stdout = child.stdout.take().expect("stdout is piped");
let stdin = child.stdin.take().expect("stdin is piped");

let client = RmcpClient::from_pipes("video".to_string(), stdout, stdin)
    .with_call_timeout(None)?                              // renders take as long as they take
    .with_startup_timeout(Some(Duration::from_secs(10)))?;
let client: Arc<dyn McpClient> = Arc::new(client);
let advertised = client.initialize().await?;

let mcp_tools: Vec<Arc<dyn ToolHandler>> = advertised
    .into_iter()
    .map(|t| {
        Arc::new(McpToolHandler::new(
            McpToolHandlerConfig {
                tool_name: format!("mcp.video.{}", t.name),
                server: "video".into(),
                tool: t.name,
                description: t.description,
                schema: t.schema,
                body_excerpt_max_bytes: 2048,
                redactor: Arc::clone(&redactor),
                effect: ToolEffect::Mutations,
            },
            Arc::clone(&client),
            sink.clone(),
        )) as Arc<dyn ToolHandler>
    })
    .collect();
```

This needs tokio's `process` feature. Add the handlers to `LoopAgentConfig.tools`, then list the `mcp.video.<tool>` names in `allowed_tools`. The model sees them with dots replaced by underscores. `effect` is your claim about the server, and the policy must allow it: `Mutations` needs `allow_mutations: true`.

**Timeouts.** Both default to 30 seconds.

| Setter                                   | `None`                                                                              | `Some(Duration::ZERO)`                                  |
| ---------------------------------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------- |
| `with_call_timeout(Option<Duration>)`    | No per-call limit. A deadline set with `with_run_deadline(Instant)` still cuts calls. | `Err(InvalidMcpTimeout { setting: "call_timeout" })`    |
| `with_startup_timeout(Option<Duration>)` | Handshake and `tools/list` may take as long as the server needs.                    | `Err(InvalidMcpTimeout { setting: "startup_timeout" })` |

`McpToolHandler` does not read `ToolInvocation.deadline`, so with `with_call_timeout(None)` and no `with_run_deadline`, only a cancel stops a hung server. Bound a hung render with the per-call cancel timer from [cancel and resume](#cancel-and-resume).

A call that runs out of time returns `McpError::CallTimedOut`, which the model sees as a tool error, and the loop continues. If startup runs out of time, `initialize` fails with `McpError::HandshakeFailed`, whose source is an `McpStartupTimeout`. When that limit is under a second, `McpStartupTimeout.limit_secs` reports it rounded up to whole seconds.

**Lifecycle.** The pipes serve one initialize attempt. Call `client.shutdown().await?` through the shared `Arc<dyn McpClient>` to close orno's ends of the pipes, then stop the child yourself. The same connection supports overlapping tool calls from separate agents.

For a complete script run, use `execution::RunBuilder` with a validated `PipelineSpec`, an event sink and a shared redactor. Register custom provider and tool descriptors through the builder, then call `preflight` before creating the optional tape. Build the redactor with `Redactor::for_pipeline` if the host supplies the environment lookup.

```rust,ignore
use orno_core::agent::cancel_pair;
use orno_core::execution::{RunBindings, RunBuilder, ScriptTape, new_run_id};

let preparation = RunBuilder::new(spec, sink, redactor)
    .with_transport(transport)
    .preflight(&secrets)?;
let (cancel, signal) = cancel_pair();
let run = preparation.start(
    RunBindings {
        run_id: new_run_id(),
        env,
        clock_ms: 0.0,
        started_at: tokio::time::Instant::now(),
        tape: ScriptTape::default(),
    },
    signal.cancelled(),
).await?;
let completion = run.run(&vm, &signal).await;
if let Some(error) = completion.recording_error {
    return Err(error.into());
}
```

Call `cancel.cancel()` from the host to stop dispatch and settle outstanding calls. `PreparedRun` drains MCP sessions, finishes worktree cleanup, and awaits durable recording synchronization before emitting a terminal event. The outcome commits at the end of MCP drain. A cancellation during cleanup or tape sync leaves that outcome in force. When recording, pass the same downstream sink to the builder and to `TapeRecorder`. `ScriptRunner::run` also works for callers who manage their own executors and lifecycle.

For servers declared in a `PipelineSpec`, start a `McpSessionPool` with the run's event sink, redactor and cancellation future. It starts referenced servers, discovers tools and expands the plan's wildcards. Add the result of `take_tool_handlers()` to the agent's tools and call `pool.shutdown().await` at run end. The pool drains initialized sessions if startup fails or the cancellation future resolves. Enable `mcp-auth` for OAuth servers.

For a run with a privacy policy, set `McpSessionConfig.metadata_only` and disable the `rmcp` target and its descendants in the host's tracing subscriber (for example, `rmcp=off` in an `EnvFilter`). The pool omits stdio stderr contents and suppresses inline startup tracing for both transports. The pinned rmcp release spawns its service and HTTP workers on Tokio, where they use the global subscriber and can trace full protocol messages, including tool replies. Apply the filter before starting the pool and keep it active through shutdown.

**Without the `mcp` feature**, implement `McpClient` and wrap it in the same `McpToolHandler`:

```rust
use orno_core::McpError;
use orno_core::mcp::{McpClient, McpTool, McpToolCallResult};

#[derive(Debug)]
struct InProcessRenderer;

#[async_trait]
impl McpClient for InProcessRenderer {
    fn server_name(&self) -> &str {
        "video"
    }
    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![McpTool {
            name: "render".into(),
            description: "Render a storyboard shot.".into(),
            schema: json!({"type": "object", "properties": {"shot": {"type": "integer"}}}),
        }])
    }
    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult { ok: true, content: format!("{tool} queued: {args}") })
    }
    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}
```

## Embed from Python or npm instead

The [Python](../../python/README.md) and [npm](../../npm/orno/README.md) SDKs run the same agent loop in an `orno sdk-run` worker, driven from a plan and a run callback in your application. Most of what this guide builds by hand has an SDK equivalent:

| In this guide                                                   | In the Python and npm SDKs                                                                 |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| `AgentRequest.history` and `AgentRun.transcript`                | The `history` agent call option and `transcript` on the result (`ChatMessage`)             |
| Images (`ImagePart`)                                            | `images` on user and tool-result messages (`ChatMessage`) in `history` and `transcript`     |
| `prompt_cache` in `ResolvedMiddleware`                          | `prompt_cache` in the plan's or an agent's `middleware`                                    |
| `AgentRequest.effort`                                           | `effort` on an agent                                                                       |
| Recovery policies (`max_parse_retries`, `on_tool_denied`, `on_unknown_tool`, `max_output_corrections`, `on_iteration_limit`, `on_history_overflow`) | The same keys in an agent's `policy`                 |
| Your own `ToolHandler`                                          | Declare `callback_tools` in the plan and serve them with your functions. Callback results are text or JSON. Attaching images to live tool results requires a Rust `ToolHandler`. |
| An `EventSink`                                                  | `on_event` (Python) or `onEvent` (npm)                                                     |
| [Stream text deltas](#stream-text-deltas)                        | `on_delta` (Python) or `onDelta` (npm) on an agent call                                     |
| Raw blocks (`RawBlock`)                                         | `raw` on assistant and tool_calls messages, typed `RawBlock`                               |
| [Cancel and resume](#cancel-and-resume) with `cancel_pair`      | Cancel the asyncio task awaiting the call (Python), or pass `signal` to the agent call (npm). The SDK call returns no interrupted transcript. Start a new call with previously saved `history`. This can repeat tool effects. Use [stable application keys](#wait-for-a-human-inside-a-tool) to make side-effecting tools idempotent. |
| [Gate the loop with hooks](#gate-the-loop-with-hooks)           | `hooks=` on `orno.run` (Python) or the `hooks` option on `run` (npm)                       |

Rust observers receive raw text. The SDK worker redacts secrets even when they span chunk boundaries. The joined deltas contain the redacted text of every streamed turn, in order. They match the result's `text` only for a successful plain-text single-turn call.

The SDK worker sends the model's tool arguments and reasoning to the
dispatch hook unredacted. When depth is greater than zero, `node_id`
(`nodeId` in npm) still identifies the root call. Use `agent_name`
(`agentName` in npm) and `depth` to identify the agent that reached the hook.

The worker reads hook answers and cancels in order. For a pending root hook,
an answer read before the cancel takes precedence, with the post-allow check
described above. At every depth, the worker ignores answers read after the
cancel. A child hook answer or failure event alone does not confirm the root
call's outcome. In npm, await the root call's reply. In Python, cancelling
the awaiting task raises `asyncio.CancelledError` before the worker settles
the call. Read the root `node_finished` event through `on_event` if you need
the worker's outcome.

On SIGTERM the SDK worker stops admitting new hooks before it publishes the
terminal event. A hook frame already admitted can still arrive. Strict replay
and replayed prefix calls on resume do not invoke hooks; live runs and live
calls after a miss on resume do.

A custom `LlmTransport` and your own `McpClient` are Rust only. The SDK worker uses its built-in transport, so pick providers and endpoints with each agent's `provider`, `model` and `base_url`. For your own tools, use callback tools. Declare MCP servers under the plan's `mcp_servers`. The worker starts stdio servers and connects to HTTP servers that are already running.

## See also

- [Add an MCP server](add-mcp-server.md): effects, credentials and failure modes, from the pipeline side.
- [Pipeline JS](../reference/pipeline-js.md): every `policy` field the JSON above accepts.
- [Errors](../reference/errors.md): `AgentError`, `LlmError`, `ToolError` and `McpError`.
- [Events](../reference/events.md): what the `EventSink` receives. `StreamingSink::new(Box::new(file))` writes the same NDJSON the CLI prints.
