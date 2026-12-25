use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::Notify;

use super::*;
use crate::error::McpError;
use crate::events::{Event, EventSink, Redactor};
use crate::mcp::{McpClient, McpTool, McpToolCallResult};

#[derive(Debug)]
struct StubMcpClient {
    server: String,
}

#[async_trait]
impl McpClient for StubMcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(Vec::new())
    }

    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: true,
            content: String::new(),
        })
    }

    async fn shutdown(&self) -> Result<(), McpError> {
        Ok(())
    }
}

struct SlowShuttingDownSink {
    delay: Duration,
    shutdown_seen: AtomicBool,
    exited_seen: AtomicBool,
}

#[async_trait]
impl EventSink for SlowShuttingDownSink {
    async fn record(&self, event: Event) {
        match event {
            Event::McpServerShuttingDown { .. } => {
                self.shutdown_seen.store(true, Ordering::SeqCst);
                tokio::time::sleep(self.delay).await;
            },
            Event::McpServerExited { .. } => {
                self.exited_seen.store(true, Ordering::SeqCst);
            },
            _ => {},
        }
    }
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn empty_runtime() -> Arc<DeferredMcpRuntime> {
    let (cancel_tx, cancel_rx) = watch::channel(McpStartupCancel::Active);
    Arc::new(DeferredMcpRuntime {
        slot: Mutex::new(DeferredSlot::Drained),
        cancel_tx,
        cancel_rx,
        run_cancel: Mutex::new(None),
    })
}

fn owner_with_starting_handle(
    runtime: Arc<DeferredMcpRuntime>,
    handle: JoinHandle<()>,
    done_rx: watch::Receiver<Option<InitOutcome>>,
) -> DeferredMcpOwner {
    *runtime.lock_slot() = DeferredSlot::Starting {
        handle: Some(handle),
        done_rx,
    };
    DeferredMcpOwner { runtime }
}

#[tokio::test]
async fn drain_shares_single_deadline_across_initializer_join_and_completed_pool_shutdown() {
    let runtime = empty_runtime();
    let sink = Arc::new(SlowShuttingDownSink {
        delay: Duration::from_secs(10),
        shutdown_seen: AtomicBool::new(false),
        exited_seen: AtomicBool::new(false),
    });
    let pool = test_pool(
        Arc::clone(&sink) as Arc<dyn EventSink>,
        Arc::new(StubMcpClient {
            server: "fixture".to_owned(),
        }),
    );
    let (done_tx, done_rx) = watch::channel(None);
    let init_rt = Arc::clone(&runtime);
    let handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        let mut slot = init_rt.lock_slot();
        *slot = DeferredSlot::Finished {
            result: Err(DeferredMcpError::Cancelled),
            pool: Some(pool),
        };
        done_tx.send_replace(Some(Err(DeferredMcpError::Cancelled)));
    });
    let mut owner = owner_with_starting_handle(Arc::clone(&runtime), handle, done_rx);

    let started = Instant::now();
    owner.drain().await;
    let elapsed = started.elapsed();

    assert!(
        sink.shutdown_seen.load(Ordering::SeqCst),
        "pool.shutdown_until must enter McpServerShuttingDown"
    );
    assert!(
        sink.exited_seen.load(Ordering::SeqCst),
        "pool.shutdown_until must emit McpServerExited after close_deadline"
    );
    assert!(
        elapsed <= Duration::from_secs(6),
        "drain exceeded single SHUTDOWN_GRACE budget across join + pool shutdown: {elapsed:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(4_000),
        "drain returned too early for 2.5s init + remaining close_deadline: {elapsed:?}"
    );
    assert!(matches!(*runtime.lock_slot(), DeferredSlot::Drained));
}

#[derive(Debug)]
struct ParkedShutdownMcpClient {
    server: String,
    entered: Arc<Notify>,
    dropped: Arc<AtomicBool>,
}

#[async_trait]
impl McpClient for ParkedShutdownMcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(Vec::new())
    }

    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: true,
            content: String::new(),
        })
    }

    async fn shutdown(&self) -> Result<(), McpError> {
        let _guard = DropFlag(Arc::clone(&self.dropped));
        self.entered.notify_one();
        std::future::pending::<()>().await;
        Ok(())
    }
}

#[derive(Debug)]
struct GatedShutdownMcpClient {
    server: String,
    entered_flag: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl McpClient for GatedShutdownMcpClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(Vec::new())
    }

    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: true,
            content: String::new(),
        })
    }

    async fn shutdown(&self) -> Result<(), McpError> {
        self.entered_flag.store(true, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

fn test_pool(sink: Arc<dyn EventSink>, client: Arc<dyn McpClient>) -> McpSessionPool {
    McpSessionPool::from_test_clients(
        McpSessionConfig {
            run_id: "run_unit_deferred_mcp".to_owned(),
            started_at: Instant::now(),
            sink,
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 256,
            metadata_only: false,
        },
        vec![client],
    )
}

#[tokio::test]
async fn drain_aborts_and_joins_stalled_initializer_synchronously_before_returning() {
    let runtime = empty_runtime();
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let sink = Arc::new(SlowShuttingDownSink {
        delay: Duration::ZERO,
        shutdown_seen: AtomicBool::new(false),
        exited_seen: AtomicBool::new(false),
    });
    let pool = test_pool(
        sink,
        Arc::new(ParkedShutdownMcpClient {
            server: "fixture".to_owned(),
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
        }),
    );
    let (_done_tx, done_rx) = watch::channel(None);
    let handle = tokio::spawn(async move {
        pool.shutdown_until(Instant::now() + Duration::from_secs(60))
            .await;
    });
    entered.notified().await;
    assert!(!dropped.load(Ordering::SeqCst));

    let mut owner = owner_with_starting_handle(Arc::clone(&runtime), handle, done_rx);
    let started = Instant::now();
    owner.drain().await;
    let elapsed = started.elapsed();

    assert!(
        dropped.load(Ordering::SeqCst),
        "per-server inline drain future must drop synchronously before drain() returns"
    );
    assert!(
        elapsed >= SHUTDOWN_GRACE.saturating_sub(Duration::from_millis(50)),
        "drain aborted before SHUTDOWN_GRACE elapsed: {elapsed:?}"
    );
    assert!(
        elapsed <= SHUTDOWN_GRACE + Duration::from_secs(1),
        "drain exceeded SHUTDOWN_GRACE: {elapsed:?}"
    );
    assert!(matches!(*runtime.lock_slot(), DeferredSlot::Drained));
}

struct CountingTransport {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl LlmTransport for CountingTransport {
    async fn complete(
        &self,
        req: crate::llm::LlmRequest,
    ) -> Result<crate::llm::LlmResponse, crate::error::LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        crate::llm::DummyTransport.complete(req).await
    }
}

fn minimal_initialized_agent(
    sink: Arc<dyn EventSink>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
) -> Arc<InitializedMcpAgent> {
    let spec: PipelineSpec = serde_json::from_value(serde_json::json!({
        "budget": { "max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30 },
        "agents": { "worker": {
            "model": "m",
            "provider": "openai",
            "allowed_tools": [],
            "policy": {
                "max_iterations": 1,
                "max_total_tokens": 1000,
                "max_tool_calls": 0,
                "max_subagent_depth": 0,
                "allow_mutations": false,
                "allow_network": false,
                "max_parse_retries": 0
            }
        } }
    }))
    .expect("minimal spec");
    let transport: Arc<dyn LlmTransport> = Arc::new(CountingTransport { calls });
    let executor = Arc::new(build_agent_executor(BuildLoopAgentArgs {
        transport,
        builtin_tools: Vec::new(),
        spec: &spec,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        run_deadline: None,
        hooks: None,
    }));
    Arc::new(InitializedMcpAgent {
        executor,
        expanded_allowed_tools: BTreeMap::new(),
    })
}

#[tokio::test]
async fn cancelled_at_final_handshake_transfers_pool_to_owner_without_detaching() {
    let runtime = empty_runtime();
    let sink = Arc::new(SlowShuttingDownSink {
        delay: Duration::ZERO,
        shutdown_seen: AtomicBool::new(false),
        exited_seen: AtomicBool::new(false),
    });
    let entered_flag = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let pool = test_pool(
        Arc::clone(&sink) as Arc<dyn EventSink>,
        Arc::new(GatedShutdownMcpClient {
            server: "fixture".to_owned(),
            entered_flag: Arc::clone(&entered_flag),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        }),
    );
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let initialized =
        minimal_initialized_agent(Arc::clone(&sink) as Arc<dyn EventSink>, Arc::clone(&calls));
    let (done_tx, mut done_rx) = watch::channel(None);
    let gate = Arc::new(Notify::new());
    let handle = {
        let rt = Arc::clone(&runtime);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            gate.notified().await;
            rt.finish_init_ok(initialized, pool, &done_tx).await;
        })
    };
    let mut owner = owner_with_starting_handle(Arc::clone(&runtime), handle, done_rx.clone());
    let (trigger, signal) = crate::agent::cancel_pair();
    let _guard = owner.arm_cancel_forward(&signal);

    trigger.cancel();
    gate.notify_one();
    done_rx.changed().await.expect("outcome published");
    assert!(!entered_flag.load(Ordering::SeqCst));
    assert!(matches!(
        runtime.ensure_initialized(None).await,
        Err(DeferredMcpError::Cancelled)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let drain_task = tokio::spawn(async move {
        owner.drain().await;
    });
    entered.notified().await;
    assert!(!drain_task.is_finished());
    release.notify_one();
    drain_task.await.expect("owner drain finished");
    assert!(sink.exited_seen.load(Ordering::SeqCst));
    assert!(matches!(*runtime.lock_slot(), DeferredSlot::Drained));
}

struct CancelOnHandshakeSink {
    inner: crate::events::InMemorySink,
    trigger: crate::agent::CancelHandle,
}

#[async_trait]
impl EventSink for CancelOnHandshakeSink {
    async fn record(&self, event: Event) {
        if matches!(event, Event::McpServerHandshaked { .. }) {
            self.trigger.cancel();
        }
        self.inner.record(event).await;
    }
}

#[cfg(unix)]
fn minimal_mcp_server_command() -> Value {
    const SCRIPT: &str = r#"import json, sys
for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    mid, method = msg.get("id"), msg.get("method")
    if method == "initialize":
        res = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"t","version":"1"}}
    elif method == "tools/list":
        res = {"tools":[{"name":"ping","description":"ping","inputSchema":{"type":"object","properties":{}}}]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":mid,"result":res}), flush=True)
"#;
    serde_json::json!({
        "transport": "stdio",
        "effect": "read_only",
        "command": ["python3", "-u", "-c", SCRIPT],
    })
}

#[cfg(unix)]
async fn open_empty_resume_tape(
    dir: &std::path::Path,
    spec: &PipelineSpec,
) -> crate::execution::ReplayTape {
    let seed_path = dir.join("seed.ndjson");
    let recorder = crate::execution::TapeRecorder::create(
        &seed_path,
        crate::execution::TapeHeader {
            format_version: crate::execution::TAPE_FORMAT_VERSION,
            host: crate::execution::TapeHost::Cli,
            workflow: None,
            script: Some(crate::execution::ScriptRef {
                path: "pipeline.js".to_owned(),
                blake3: "0".repeat(64),
            }),
            run_id: "run_handshake_cancel".to_owned(),
            clock_ms: 1_700_000_000_000.0,
            env: BTreeMap::new(),
            policy_digest: crate::execution::TapeHeader::policy_digest(spec),
            refused: None,
        },
        Arc::new(crate::events::InMemorySink::new()),
    )
    .await
    .expect("create seed");
    recorder.finish().await.expect("finish seed");
    crate::execution::ReplayTape::load(&seed_path, crate::execution::OnMiss::GoLive)
        .expect("open resume tape")
}

#[cfg(unix)]
async fn start_handshake_cancel_run(
    dir: &std::path::Path,
    sink: Arc<dyn EventSink>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
) -> crate::execution::PreparedRun {
    let plan = serde_json::json!({
        "budget": { "max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30 },
        "mcp_servers": { "fixture": minimal_mcp_server_command() },
        "agents": { "worker": {
            "model": "m",
            "provider": "openai",
            "allowed_tools": ["mcp.fixture.*"],
            "policy": {
                "max_iterations": 1,
                "max_total_tokens": 1000,
                "max_tool_calls": 1,
                "max_subagent_depth": 0,
                "allow_mutations": false,
                "allow_network": false,
                "max_parse_retries": 0
            }
        } }
    });
    let spec = PipelineSpec::from_plan_value(plan, &[]).expect("valid plan");
    let replay = open_empty_resume_tape(dir, &spec).await;
    crate::execution::RunBuilder::new(spec, sink, Arc::new(Redactor::default()))
        .with_transport(Arc::new(CountingTransport { calls }))
        .preflight(&BTreeMap::new())
        .expect("preflight")
        .start(
            crate::execution::RunBindings {
                run_id: "run_handshake_cancel".to_owned(),
                env: BTreeMap::new(),
                clock_ms: 1_700_000_000_000.0,
                started_at: Instant::now(),
                tape: crate::execution::ScriptTape {
                    recorder: None,
                    replay: Some(replay),
                },
            },
            std::future::pending(),
        )
        .await
        .expect("start prepared")
}

#[cfg(unix)]
#[tokio::test]
async fn managed_run_cancel_at_final_handshake_makes_zero_llm_requests_and_drains_before_terminal()
{
    if std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let (trigger, signal) = crate::agent::cancel_pair();
    let sink = Arc::new(CancelOnHandshakeSink {
        inner: crate::events::InMemorySink::new(),
        trigger,
    });
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let prepared = start_handshake_cancel_run(
        dir.path(),
        Arc::clone(&sink) as Arc<dyn EventSink>,
        Arc::clone(&calls),
    )
    .await;
    let script_path = dir.path().join("pipeline.js");
    std::fs::write(
        &script_path,
        "export function plan(){return {};} export async function run(ctx){return await ctx.agent.worker('hi');}",
    )
    .expect("write pipeline");
    let vm = crate::script::ScriptVm::load(&script_path, &crate::script::ScriptLimits::default())
        .expect("load vm");
    let completion = prepared.run(&vm, &signal).await;
    assert!(!completion.outcome.ok);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let events = sink.inner.snapshot();
    let pos = |pred: fn(&Event) -> bool| events.iter().position(|e| pred(&e.event));
    let handshaked = pos(|e| matches!(e, Event::McpServerHandshaked { .. }));
    let shutting = pos(|e| matches!(e, Event::McpServerShuttingDown { .. }));
    let exited = pos(|e| matches!(e, Event::McpServerExited { .. }));
    let finished = pos(|e| matches!(e, Event::RunFinished { .. }));
    assert!(handshaked.is_some() && shutting.is_some() && exited.is_some());
    assert!(
        exited < finished,
        "MCP drain must complete before RunFinished"
    );
}
