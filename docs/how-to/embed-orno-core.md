# How to embed orno-core in a Rust application

Drive orno's agent loop from your own Rust code, without a JS pipeline. This guide is for applications that already own their state, such as a video-generation app that keeps the conversation in its own database, runs its own MCP servers and asks a human before it spends GPU time. You build a `LoopAgent`, hand it an `AgentRequest` with the stored history, and get back the messages the call added. Every strictness bound (iterations, tool surface, effects, tokens) still holds.

## Quick start

`Cargo.toml`, with the JS VM, the MCP client and the sandbox runtime left out:

```toml
[dependencies]
orno-core = { version = "3", default-features = false }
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
        "on_parse_error": "fail",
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
| `script`   | The JS VM (`rquickjs`), `orno_core::script`, `execution::script_run` | No pipelines. The agent loop, tools and transport are unaffected.                                |
| `mcp`      | `RmcpClient` (rmcp, process-wrap)                                    | `McpClient`, `McpTool` and `McpToolHandler` stay, so a custom client still works.                |
| `mcp-auth` | OAuth client credentials for http MCP servers, pulling in `oauth2` and `chrono`. Implies `mcp`. | `RmcpClient::new_http` refuses `oauth_client_secret` and `oauth_private_key_jwt` servers with a `McpError::HandshakeFailed` that names `mcp-auth`. Bearer, basic and header auth keep working. |
| `sandbox`  | The bubblewrap runtime                                               | `SandboxSpec` still parses. A spec that declares a sandbox fails at run start, and a sandboxed `Bash` call in a direct embed is denied. |

A loop with host-owned MCP servers over stdio pipes needs only `mcp`:

```toml
orno-core = { version = "3", default-features = false, features = ["mcp"] }
```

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

Error text from the transport is redacted for every secrets-map value and every env key read at construction. The body of a 2xx reply to a streamed request that is not server-sent events is dropped rather than echoed.

## Build the agent and the request

### Register tools on the agent, allow them per request

`LoopAgentConfig.tools` is every handler the agent can dispatch to. `AgentRequest.allowed_tools` is the subset this call exposes to the model.

```rust
use orno_core::tool::{ToolHandler, builtin_handlers};

let redactor = Arc::new(Redactor::new(&secrets));
let mut tools: Vec<Arc<dyn ToolHandler>> = builtin_handlers(&redactor, 2048, None);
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

The call fails before any model request when the request is inconsistent:

- `AgentError::UnregisteredTool { name }`: `allowed_tools` names a handler the agent does not have.
- `AgentError::InvalidPolicy`: a jailed tool (`Read`, `Write`, `Edit`, `Grep`, `Glob`, or any handler whose `requires_jail()` is `true`) is allowed and `policy.roots` is empty. Also raised for `max_iterations: 0`, an empty prompt with an empty history, a malformed history, or `output_schema` with `max_tool_calls: 0`.

`LoopAgent::with_defaults(transport, sink)` is a shortcut with no tools, a no-op redactor and 2048-byte excerpts.

### Write the policy as JSON

`AgentPolicy` has no `Default`, and a struct literal needs all 20 fields. Deserialize it instead. Seven keys are required and the rest take their documented defaults. Unknown keys are rejected.

```rust
let policy: AgentPolicy = serde_json::from_value(json!({
    "max_iterations": 12,
    "max_total_tokens": 200_000,
    "max_tool_calls": 20,
    "max_subagent_depth": 0,
    "allow_mutations": true,
    "allow_network": false,
    "on_parse_error": "retry_once",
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

- `retry` applies to this call's LLM requests. `max_attempts` counts the first attempt. Pipelines accept 1 to 10, but a direct embed skips that check, so keep it in that range yourself. Which failures are retried is fixed.
- `deadline` is copied onto each LLM request so a retry wait past it is not taken, and handlers see it as `ToolInvocation.deadline`. It does not stop the loop. For a hard stop, cancel at the deadline (see [cancel and resume](#cancel-and-resume)).
- `workspace` binds the call to a directory: the `cmd.<name>` command tools built by `command_tool_handlers(&commands, &shell, stderr_tail_bytes)` start there, and handlers see it as `ToolInvocation.workspace`.

Set `output_schema` to a JSON Schema to get a validated answer in `AgentOutput.json`. The loop then exposes a `Respond` tool, which counts as a tool call.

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

`LoopHooks` gives you three awaited callbacks. Each defaults to `Ok(())`, so implement only the ones you need. This one keeps a credit ledger and commits tool rows to your store:

```rust
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

use async_trait::async_trait;
use orno_core::agent::{AssistantTurn, HookAbort, HookContext, LlmCallKind, LoopHooks};
use orno_core::llm::{OrnoChatMessage, OrnoChatToolCall};

struct Ledger {
    paid_requests_left: AtomicU32,
    rows: Mutex<Vec<String>>,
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
            rows.push(format!("{}#{} tool_use {} {}", ctx.node_id, ctx.iteration, call.fn_name, call.fn_arguments));
        }
        Ok(())
    }

    async fn after_result(
        &self,
        _ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        if let OrnoChatMessage::ToolResult { content, .. } = result {
            self.rows.lock().expect("ledger lock").push(format!("result {} {content}", call.call_id));
        }
        Ok(())
    }
}

let ledger = Ledger { paid_requests_left: AtomicU32::new(40), rows: Mutex::default() };
let agent = LoopAgent::new(config).with_hooks(Arc::new(ledger));
```

| Hook              | Fires                                                                                          | An abort                      |
| ----------------- | ---------------------------------------------------------------------------------------------- | ----------------------------- |
| `before_llm_call` | Before every paid model request, `LlmCallKind::Turn` or `LlmCallKind::Summary` (compaction).    | Sends nothing.                |
| `before_dispatch` | Before a turn's tool calls run, with arguments as the model sent them and reasoning verbatim.  | Runs none of the calls.       |
| `after_result`    | After each tool result, with the exact `ToolResult` message history and transcript receive.    | Skips the turn's later calls. |

- A `HookAbort` ends the root call with `AgentError::HookAborted { hook, reason }`, where `hook` is the method name.
- Subagents run the same hooks with `ctx.depth > 0` and their own `agent_name`. An abort at any depth ends the root call.
- `after_result` never sees the `INTERRUPTED_TOOL_RESULT` closures. Reconcile those from the transcript.
- Hooks are awaited without a timeout and are not raced against a cancel. Keep human waits out of hooks and put them in a tool.

## Cancel and resume

`cancel_pair()` returns a `CancelHandle` you keep and a `CancelSignal` you put on the request:

```rust
use orno_core::AgentError;
use orno_core::agent::cancel_pair;

let (handle, signal) = cancel_pair();
req.cancel = Some(signal);

// Elsewhere: a UI button, a shutdown hook, or a timer at the deadline.
let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(600);
tokio::spawn(async move {
    tokio::time::sleep_until(deadline).await;
    handle.cancel();
});

let run = agent.run(&job_id, &step_id, req).await;
if matches!(run.result, Err(AgentError::Cancelled)) {
    // Store history ++ transcript and resume from it later.
}
```

The timer needs tokio's `time` feature.

- `cancel()` is idempotent and also cancels calls that start later with a clone of the same signal. Dropping the handle cancels nothing.
- A cancel drops whatever is running: an LLM request, a tool future, or a whole subagent loop. No model request follows it.
- The call returns `AgentError::Cancelled`. The transcript closes every open call with `INTERRUPTED_TOOL_RESULT`, so `history ++ transcript` is a valid history.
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

This needs tokio's `sync` feature. If your process restarts while the gate waits, the stored history ends in an open `ToolCalls` turn, and the next call closes it as interrupted.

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
- A streamed turn carries no raw blocks (next section).

## Keep raw blocks and send images

**Raw blocks.** Provider content orno does not model, such as Anthropic's `server_tool_use`, comes back as `RawBlock { provider, model, data }` on `OrnoChatMessage::Assistant { raw, .. }` and `ToolCalls { raw, .. }`. Store them with the history. They are sent back only on requests to the same `provider`, and only non-streamed replies carry them, so leave `stream` unset for agents that depend on them.

**Images in a user turn.** `initial_prompt` is text only. To send an image with the task, put a `User` message with images last in the history and leave the prompt empty:

```rust
use orno_core::llm::ImagePart;

history.push(OrnoChatMessage::User {
    content: "Does this keyframe match shot 2 of the storyboard?".into(),
    images: vec![ImagePart::base64("image/png", keyframe_b64)?],
});
req.history = history;
req.initial_prompt = "".into();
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

let mut client = RmcpClient::from_pipes("video".to_string(), stdout, stdin)
    .with_call_timeout(None)?                              // renders take as long as they take
    .with_startup_timeout(Some(Duration::from_secs(10)))?;
let advertised = client.initialize().await?;
let client: Arc<dyn McpClient> = Arc::new(client);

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

A call that runs out of time returns `McpError::CallTimedOut`, which the model sees as a tool error, and the loop continues. If startup runs out of time, `initialize` fails with `McpError::HandshakeFailed`, whose source is an `McpStartupTimeout`. When that limit is under a second, `McpStartupTimeout.limit_secs` reports it rounded up to whole seconds.

**Lifecycle.** The pipes serve one `initialize` attempt. `shutdown` takes `&mut self` and only closes orno's ends of the pipes: call it through `Arc::get_mut` once the agent and the handlers are dropped, then stop the child yourself.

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
    async fn initialize(&mut self) -> Result<Vec<McpTool>, McpError> {
        Ok(vec![McpTool {
            name: "render".into(),
            description: "Render a storyboard shot.".into(),
            schema: json!({"type": "object", "properties": {"shot": {"type": "integer"}}}),
        }])
    }
    async fn call_tool(&self, tool: &str, args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult { ok: true, content: format!("{tool} queued: {args}") })
    }
    async fn shutdown(&mut self) -> Result<(), McpError> {
        Ok(())
    }
}
```

## See also

- [Add an MCP server](add-mcp-server.md): effects, credentials and failure modes, from the pipeline side.
- [Pipeline JS](../reference/pipeline-js.md): every `policy` field the JSON above accepts.
- [Errors](../reference/errors.md): `AgentError`, `LlmError`, `ToolError` and `McpError`.
- [Events](../reference/events.md): what the `EventSink` receives. `StreamingSink::new(Box::new(file))` writes the same NDJSON the CLI prints.
