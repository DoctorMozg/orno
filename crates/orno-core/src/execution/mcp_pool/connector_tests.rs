//! In-memory unit tests for [`McpSessionPool`] using an injected [`McpConnector`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use super::connector::{ConnectRequest, DiscoveredServer, McpConnector};
use super::{McpSessionConfig, McpSessionPool, McpSessionStartError, McpStartupCancel};
use crate::error::{McpAuthFailure, McpError, McpStartupTimeout};
use crate::events::{Event, EventSink, InMemorySink, Redactor};
use crate::mcp::{McpClient, McpTool, McpToolCallResult};
use crate::pipeline::PipelineSpec;
use crate::tool::ToolEffect;

#[derive(Debug)]
struct FakeClient {
    server: String,
    shutdowns: Arc<AtomicUsize>,
}

#[async_trait]
impl McpClient for FakeClient {
    fn server_name(&self) -> &str {
        &self.server
    }

    async fn initialize(&self) -> Result<Vec<McpTool>, McpError> {
        Ok(Vec::new())
    }

    async fn call_tool(&self, _tool: &str, _args: Value) -> Result<McpToolCallResult, McpError> {
        Ok(McpToolCallResult {
            ok: true,
            content: "ok".into(),
        })
    }

    async fn shutdown(&self) -> Result<(), McpError> {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

type ErrorFactory = Box<dyn Fn(&str) -> McpError + Send + Sync>;

enum Behavior {
    Ok(Vec<McpTool>, Arc<AtomicUsize>),
    Err(ErrorFactory),
    Wait(Arc<Notify>),
}

struct FakeConnector {
    behaviors: Mutex<HashMap<String, Behavior>>,
    connected: Mutex<Vec<String>>,
}

impl FakeConnector {
    fn new(entries: Vec<(&str, Behavior)>) -> Self {
        let map = entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        Self {
            behaviors: Mutex::new(map),
            connected: Mutex::new(Vec::new()),
        }
    }

    fn connected_servers(&self) -> Vec<String> {
        self.connected.lock().unwrap().clone()
    }
}

#[async_trait]
impl McpConnector for FakeConnector {
    async fn connect(&self, req: ConnectRequest<'_>) -> Result<DiscoveredServer, McpError> {
        self.connected.lock().unwrap().push(req.server.to_owned());
        let behavior = self
            .behaviors
            .lock()
            .unwrap()
            .remove(req.server)
            .unwrap_or_else(|| panic!("unexpected connect for `{}`", req.server));
        match behavior {
            Behavior::Ok(tools, shutdowns) => Ok((
                Arc::new(FakeClient {
                    server: req.server.to_owned(),
                    shutdowns,
                }),
                tools,
            )),
            Behavior::Err(make) => Err(make(req.server)),
            Behavior::Wait(entered) => {
                entered.notify_one();
                std::future::pending::<Result<DiscoveredServer, McpError>>().await
            },
        }
    }
}

fn sample_tool(name: &str) -> McpTool {
    McpTool {
        name: name.into(),
        description: format!("{name} tool"),
        schema: json!({ "type": "object" }),
    }
}

fn plan(servers: &Value, allowed: &[&str], timeout_secs: u64) -> PipelineSpec {
    PipelineSpec::from_plan_value(
        json!({
            "budget": { "max_agent_calls": 1, "timeout_secs": timeout_secs },
            "agents": {
                "a": {
                    "provider": "openai",
                    "model": "fixture",
                    "allowed_tools": allowed,
                    "policy": {
                        "max_iterations": 1,
                        "max_total_tokens": 1000,
                        "max_tool_calls": 1,
                        "max_subagent_depth": 0,
                        "allow_mutations": false,
                        "allow_network": true
                    }
                }
            },
            "mcp_servers": servers
        }),
        &[],
    )
    .unwrap()
}

fn session_config(
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    metadata_only: bool,
) -> McpSessionConfig {
    McpSessionConfig {
        run_id: "run_unit".into(),
        started_at: Instant::now(),
        sink,
        redactor,
        body_excerpt_max_bytes: 512,
        metadata_only,
    }
}

fn lifecycle(sink: &InMemorySink) -> Vec<(&'static str, String)> {
    sink.snapshot()
        .into_iter()
        .filter_map(|entry| match entry.event {
            Event::McpServerStarting { server, .. } => Some(("starting", server)),
            Event::McpServerHandshaked { server, .. } => Some(("handshaked", server)),
            Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server)),
            Event::McpServerExited { server, .. } => Some(("exit", server)),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn connector_starts_referenced_servers_expands_wildcards_and_skips_unreferenced() {
    let mut spec = plan(
        &json!({
            "alpha": { "transport": "stdio", "command": ["unused"], "effect": "read_only" },
            "beta": { "transport": "http", "url": "https://example.invalid/mcp", "effect": "network" },
            "unused_srv": { "transport": "stdio", "command": ["unused"], "effect": "read_only" }
        }),
        &["mcp.alpha.*", "mcp.beta.fetch"],
        30,
    );
    let alpha_down = Arc::new(AtomicUsize::new(0));
    let beta_down = Arc::new(AtomicUsize::new(0));
    let connector = FakeConnector::new(vec![
        (
            "alpha",
            Behavior::Ok(
                vec![sample_tool("list"), sample_tool("read")],
                Arc::clone(&alpha_down),
            ),
        ),
        (
            "beta",
            Behavior::Ok(vec![sample_tool("fetch")], Arc::clone(&beta_down)),
        ),
    ]);
    let sink = Arc::new(InMemorySink::new());
    let (_tx, rx) = watch::channel(McpStartupCancel::Active);

    let mut pool = McpSessionPool::start_with_connector(
        &mut spec,
        session_config(sink.clone(), Arc::new(Redactor::default()), false),
        rx,
        &connector,
    )
    .await
    .expect("pool starts cleanly");

    assert_eq!(connector.connected_servers(), ["alpha", "beta"]);
    assert_eq!(
        spec.agents["a"].allowed_tools,
        ["mcp.alpha.list", "mcp.alpha.read", "mcp.beta.fetch"]
    );
    let handlers = pool.take_tool_handlers();
    assert_eq!(handlers.len(), 3);
    assert_eq!(handlers[0].effect(), ToolEffect::ReadOnly);
    assert_eq!(handlers[2].effect(), ToolEffect::Network);

    pool.shutdown().await;
    assert_eq!(alpha_down.load(Ordering::SeqCst), 1);
    assert_eq!(beta_down.load(Ordering::SeqCst), 1);
    assert_eq!(
        lifecycle(&sink),
        [
            ("starting", "alpha".into()),
            ("handshaked", "alpha".into()),
            ("starting", "beta".into()),
            ("handshaked", "beta".into()),
            ("shutdown", "alpha".into()),
            ("exit", "alpha".into()),
            ("shutdown", "beta".into()),
            ("exit", "beta".into()),
        ]
    );
}

#[rstest::rstest]
#[case::auth_redacted(false, "token *** rejected")]
#[case::auth_metadata_only(true, "details omitted by privacy policy")]
#[tokio::test]
async fn connector_failure_drains_initialized_servers_and_protects_auth_errors(
    #[case] metadata_only: bool,
    #[case] expected_detail: &str,
) {
    let mut spec = plan(
        &json!({
            "a_first": { "transport": "stdio", "command": ["unused"], "effect": "read_only" },
            "b_second": { "transport": "http", "url": "https://example.invalid/mcp", "effect": "network" }
        }),
        &["mcp.a_first.*", "mcp.b_second.*"],
        30,
    );
    let first_down = Arc::new(AtomicUsize::new(0));
    let connector = FakeConnector::new(vec![
        (
            "a_first",
            Behavior::Ok(vec![sample_tool("ok")], Arc::clone(&first_down)),
        ),
        (
            "b_second",
            Behavior::Err(Box::new(|server| McpError::HandshakeFailed {
                server: server.to_owned(),
                source: Box::new(McpAuthFailure {
                    phase: "token",
                    detail: "token s3cr3t-auth-val rejected".into(),
                }),
            })),
        ),
    ]);
    let redactor = Arc::new(Redactor::default());
    redactor.register("s3cr3t-auth-val");
    let sink = Arc::new(InMemorySink::new());
    let (_tx, rx) = watch::channel(McpStartupCancel::Active);

    let err = McpSessionPool::start_with_connector(
        &mut spec,
        session_config(sink, redactor, metadata_only),
        rx,
        &connector,
    )
    .await
    .err()
    .expect("second server failure aborts pool startup");

    assert_eq!(first_down.load(Ordering::SeqCst), 1);
    let McpSessionStartError::Server {
        server,
        reason,
        source,
    } = err
    else {
        panic!("expected Server error, got {err:?}");
    };
    assert_eq!(server, "b_second");
    assert!(!reason.contains("s3cr3t-auth-val"), "{reason}");
    let auth = source
        .downcast_ref::<McpError>()
        .and_then(|e| std::error::Error::source(e))
        .and_then(|s| s.downcast_ref::<McpAuthFailure>())
        .expect("typed McpAuthFailure preserved");
    assert_eq!(auth.detail, expected_detail);
}

#[tokio::test]
async fn connector_cancel_drains_initialized_servers() {
    let mut spec = plan(
        &json!({
            "a_ready": { "transport": "stdio", "command": ["unused"], "effect": "read_only" },
            "b_hung": { "transport": "stdio", "command": ["unused"], "effect": "read_only" }
        }),
        &["mcp.a_ready.*", "mcp.b_hung.*"],
        30,
    );
    let ready_down = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let connector = FakeConnector::new(vec![
        (
            "a_ready",
            Behavior::Ok(vec![sample_tool("ping")], Arc::clone(&ready_down)),
        ),
        ("b_hung", Behavior::Wait(Arc::clone(&entered))),
    ]);
    let sink = Arc::new(InMemorySink::new());
    let (tx, rx) = watch::channel(McpStartupCancel::Active);

    let cancel_task = tokio::spawn(async move {
        entered.notified().await;
        let _ = tx.send(McpStartupCancel::Cancelled(Some(
            Instant::now() + Duration::from_secs(5),
        )));
    });

    let err = McpSessionPool::start_with_connector(
        &mut spec,
        session_config(sink, Arc::new(Redactor::default()), false),
        rx,
        &connector,
    )
    .await
    .err()
    .expect("cancel must abort startup");
    cancel_task.await.unwrap();
    assert!(matches!(err, McpSessionStartError::Cancelled));
    assert_eq!(ready_down.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn connector_expired_run_deadline_skips_connect_and_returns_startup_timeout() {
    let mut expired_spec = plan(
        &json!({
            "slow": { "transport": "stdio", "command": ["unused"], "effect": "read_only" }
        }),
        &["mcp.slow.*"],
        1,
    );
    let connector = FakeConnector::new(vec![("slow", Behavior::Wait(Arc::new(Notify::new())))]);
    let mut cfg = session_config(
        Arc::new(InMemorySink::new()),
        Arc::new(Redactor::default()),
        false,
    );
    cfg.started_at = Instant::now() - Duration::from_secs(2);
    let (_tx, rx) = watch::channel(McpStartupCancel::Active);
    let err = McpSessionPool::start_with_connector(&mut expired_spec, cfg, rx, &connector)
        .await
        .err()
        .expect("expired startup budget must fail");
    assert!(
        connector.connected_servers().is_empty(),
        "expired budget must fail before invoking the connector"
    );
    let McpSessionStartError::Server { source, .. } = err else {
        panic!("expected Server timeout, got {err:?}");
    };
    let timeout = source
        .downcast_ref::<McpError>()
        .and_then(|e| std::error::Error::source(e))
        .and_then(|s| s.downcast_ref::<McpStartupTimeout>())
        .expect("typed McpStartupTimeout preserved");
    assert_eq!(timeout.limit, "budget.timeout_secs");
}

#[tokio::test(start_paused = true)]
async fn connector_later_timeout_drains_already_initialized_servers() {
    let mut spec = plan(
        &json!({
            "a_ready": { "transport": "stdio", "command": ["unused"], "effect": "read_only" },
            "b_slow": { "transport": "stdio", "command": ["unused"], "effect": "read_only" }
        }),
        &["mcp.a_ready.*", "mcp.b_slow.*"],
        2,
    );
    let ready_down = Arc::new(AtomicUsize::new(0));
    let connector = FakeConnector::new(vec![
        (
            "a_ready",
            Behavior::Ok(vec![sample_tool("ping")], Arc::clone(&ready_down)),
        ),
        ("b_slow", Behavior::Wait(Arc::new(Notify::new()))),
    ]);
    let cfg = session_config(
        Arc::new(InMemorySink::new()),
        Arc::new(Redactor::default()),
        false,
    );
    let (_tx, rx) = watch::channel(McpStartupCancel::Active);
    let err = McpSessionPool::start_with_connector(&mut spec, cfg, rx, &connector)
        .await
        .err()
        .expect("second server timeout must fail startup");
    assert_eq!(connector.connected_servers(), ["a_ready", "b_slow"]);
    assert_eq!(ready_down.load(Ordering::SeqCst), 1);
    let McpSessionStartError::Server { server, source, .. } = err else {
        panic!("expected Server timeout, got {err:?}");
    };
    assert_eq!(server, "b_slow");
    let timeout = source
        .downcast_ref::<McpError>()
        .and_then(|e| std::error::Error::source(e))
        .and_then(|s| s.downcast_ref::<McpStartupTimeout>())
        .expect("typed McpStartupTimeout preserved");
    assert_eq!(timeout.limit, "budget.timeout_secs");
}
