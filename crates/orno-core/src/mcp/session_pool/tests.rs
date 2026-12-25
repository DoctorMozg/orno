use serde_json::{Value, json};

use super::*;
use crate::events::InMemorySink;
use crate::test_support::sink::HoldingSink;

const SERVER: &str = r#"
import json, signal, sys, time

mode = sys.argv[1]
if mode == "resist":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
waiting = []

def send(mid, result):
    print(json.dumps({"jsonrpc":"2.0","id":mid,"result":result}), flush=True)

for line in sys.stdin:
    msg = json.loads(line)
    method = msg["method"]
    if method == "initialize":
        send(msg["id"], {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                         "serverInfo":{"name":"fixture","version":"1"}})
    elif method == "tools/list":
        send(msg["id"], {"tools":[{"name":"test","description":"fixture",
                                   "inputSchema":{"type":"object"}}]})
    elif method == "tools/call":
        if mode == "barrier":
            waiting.append(msg["id"])
            if len(waiting) == 2:
                for mid in waiting:
                    send(mid, {"content":[{"type":"text","text":str(mid)}]})
        else:
            time.sleep(15)
if mode == "resist":
    time.sleep(60)
"#;

fn python_available() -> bool {
    let found = std::process::Command::new("python3")
        .arg("--version")
        .output()
        .is_ok_and(|output| output.status.success());
    assert!(
        found || std::env::var_os("CI").is_none(),
        "python3 is required in CI"
    );
    found
}

fn server(mode: &str) -> Value {
    json!({
        "transport":"stdio",
        "command":["python3","-c",SERVER,mode],
        "effect":"read_only"
    })
}

fn plan(servers: &Value, allowed: &[&str], budget_secs: u64) -> PipelineSpec {
    PipelineSpec::from_plan_value(
        json!({
            "budget":{"max_agent_calls":1,"timeout_secs":budget_secs},
            "mcp_defaults":{"call_timeout_secs":2},
            "agents":{"a": {
                "provider":"openai", "model":"fixture", "allowed_tools":allowed,
                "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                          "max_subagent_depth":0,"allow_mutations":false,"allow_network":false}
            }},
            "mcp_servers": servers,
        }),
        &[],
    )
    .unwrap()
}

fn config(sink: Arc<dyn EventSink>) -> McpSessionConfig {
    McpSessionConfig {
        run_id: "run_fixture".into(),
        started_at: Instant::now(),
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 1024,
        metadata_only: false,
    }
}

#[tokio::test]
async fn pool_multiplexes_one_session_and_expands_only_referenced_servers() {
    if !python_available() {
        return;
    }
    let mut spec = plan(
        &json!({
            "first":server("barrier"),
            "unreferenced":{"transport":"stdio","command":["false"]}
        }),
        &["mcp.first.*", "mcp.first.test"],
        60,
    );
    let sink = Arc::new(InMemorySink::new());
    let mut pool = McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending())
        .await
        .unwrap();
    assert_eq!(spec.agents["a"].allowed_tools, ["mcp.first.test"]);
    let handlers = pool.take_tool_handlers();
    assert_eq!(handlers.len(), 1);
    assert_eq!(handlers[0].effect(), ToolEffect::ReadOnly);
    let client = &pool.clients[0];
    let (first, second) = tokio::join!(
        client.call_tool("test", json!({})),
        client.call_tool("test", json!({}))
    );
    pool.shutdown().await;
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(first.ok && second.ok);
    assert_ne!(first.content, second.content);
    assert_eq!(
        lifecycle(&sink),
        [
            ("starting", "first".into()),
            ("handshaked", "first".into()),
            ("shutdown", "first".into()),
            ("exit", "first".into()),
        ]
    );
}

#[rstest::rstest]
#[case::failure(false)]
#[case::cancel(true)]
#[tokio::test]
async fn pool_drains_initialized_servers_when_later_startup_stops(#[case] cancel: bool) {
    if !python_available() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let entered = directory.path().join("initializing");
    let later = if cancel {
        json!({"transport":"stdio","effect":"read_only","command":["sh","-c",
            "read -r line && touch \"$1\" && exec sleep 60", "mcp", entered]})
    } else {
        json!({"transport":"stdio","effect":"read_only","command":["false"]})
    };
    let mut spec = plan(
        &json!({"first":server("resist"), "later":later}),
        &["mcp.first.*", "mcp.later.*"],
        60,
    );
    let sink = Arc::new(InMemorySink::new());
    let cancelled = async {
        while !entered.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(7),
        McpSessionPool::start(&mut spec, config(sink.clone()), cancelled),
    )
    .await
    .expect("startup abort and partial drain are bounded");
    if cancel {
        assert!(matches!(outcome, Err(McpSessionStartError::Cancelled)));
    } else {
        assert!(
            matches!(outcome, Err(McpSessionStartError::Server { server, .. }) if server == "later")
        );
    }
    let mut expected = vec![
        ("starting", "first".into()),
        ("handshaked", "first".into()),
        ("starting", "later".into()),
    ];
    if !cancel {
        expected.push(("crashed", "later".into()));
    }
    expected.extend([("shutdown", "first".into()), ("exit", "first".into())]);
    assert_eq!(lifecycle(&sink), expected);
    assert_eq!(
        spec.agents["a"].allowed_tools,
        ["mcp.first.*", "mcp.later.*"]
    );
}

#[rstest::rstest]
#[case::starting(false)]
#[case::handshaked(true)]
#[tokio::test]
async fn startup_deadline_includes_lifecycle_publication(#[case] handshake: bool) {
    if handshake && !python_available() {
        return;
    }
    let command = if handshake {
        server("normal")
    } else {
        json!({"transport":"stdio","command":["false"],"effect":"read_only"})
    };
    let mut spec = plan(&json!({"first":command}), &["mcp.first.*"], 1);
    let sink = Arc::new(HoldingSink::before(move |event| {
        if handshake {
            matches!(event, Event::McpServerHandshaked { .. })
        } else {
            matches!(event, Event::McpServerStarting { .. })
        }
    }));
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending()),
    )
    .await
    .expect("startup respects the run deadline");
    let Err(error) = result else {
        panic!("startup exceeded its deadline")
    };
    let source = std::error::Error::source(&error).unwrap();
    let timeout = source
        .source()
        .unwrap()
        .downcast_ref::<McpStartupTimeout>()
        .unwrap();
    assert_eq!(timeout.limit, "budget.timeout_secs");
    assert_eq!(timeout.limit_secs, 1);
    let events = lifecycle(&sink.events);
    assert!(events.contains(&("crashed", "first".into())));
    assert_eq!(events.contains(&("exit", "first".into())), handshake);
    assert_eq!(spec.agents["a"].allowed_tools, ["mcp.first.*"]);
}

#[rstest::rstest]
#[case::default(false)]
#[case::metadata_only(true)]
#[test]
fn pool_start_error_has_a_safe_typed_chain(#[case] metadata_only: bool) {
    const CANARY: &str = "fixture-local-credential";
    let mut config = config(Arc::new(InMemorySink::new()));
    config.metadata_only = metadata_only;
    config.redactor.register(CANARY);
    let pool = McpSessionPool {
        config,
        clients: Vec::new(),
        handlers: Vec::new(),
    };
    let error = pool.start_error(
        "first",
        &McpError::SpawnFailed {
            server: "first".into(),
            source: Box::new(std::io::Error::new(std::io::ErrorKind::NotFound, CANARY)),
        },
    );
    let source = std::error::Error::source(&error).unwrap();
    assert!(matches!(
        source.downcast_ref::<McpError>(),
        Some(McpError::SpawnFailed { .. })
    ));
    let io = source
        .source()
        .unwrap()
        .downcast_ref::<std::io::Error>()
        .unwrap();
    assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
    assert!(!format!("{error:?}").contains(CANARY));
    for err in [source, io] {
        assert!(!err.to_string().contains(CANARY));
    }
}

#[tokio::test]
async fn pool_drains_started_servers_even_when_crash_record_stalls() {
    if !python_available() {
        return;
    }
    let mut spec = plan(
        &json!({
            "first":server("normal"),
            "later":{"transport":"stdio","effect":"read_only","command":["false"]}
        }),
        &["mcp.first.*", "mcp.later.*"],
        60,
    );
    let sink = Arc::new(HoldingSink::before(|event| {
        matches!(event, Event::McpServerCrashed { .. })
    }));
    let result = tokio::time::timeout(
        SHUTDOWN_GRACE + Duration::from_secs(2),
        McpSessionPool::start(&mut spec, config(sink.clone()), std::future::pending()),
    )
    .await
    .expect("crash publication and partial cleanup must complete within the grace period");
    assert!(matches!(result, Err(McpSessionStartError::Server { .. })));
    assert_crash_record_was_held(&sink).await;
    assert_eq!(
        lifecycle(&sink.events).last(),
        Some(&("exit", "first".into()))
    );
}

async fn assert_crash_record_was_held(sink: &HoldingSink) {
    tokio::time::timeout(Duration::ZERO, sink.entered.notified())
        .await
        .expect("the crash event reached the sink");
    let recorded = lifecycle(&sink.events);
    assert!(
        recorded.iter().all(|(kind, _)| *kind != "crashed"),
        "{recorded:?}"
    );
}

fn lifecycle(sink: &InMemorySink) -> Vec<(&'static str, String)> {
    sink.snapshot()
        .into_iter()
        .filter_map(|entry| match entry.event {
            Event::McpServerStarting { server, .. } => Some(("starting", server)),
            Event::McpServerHandshaked { server, .. } => Some(("handshaked", server)),
            Event::McpServerCrashed { server, .. } => Some(("crashed", server)),
            Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server)),
            Event::McpServerExited { server, .. } => Some(("exit", server)),
            _ => None,
        })
        .collect()
}

#[rstest::rstest]
#[case::plan_default(60, 2)]
#[case::run_deadline(1, 1)]
#[tokio::test]
async fn pool_applies_call_defaults_and_run_deadline(#[case] budget: u64, #[case] limit: u64) {
    if !python_available() {
        return;
    }
    let mut spec = plan(&json!({"first":server("slow")}), &["mcp.first.*"], budget);
    let sink = Arc::new(InMemorySink::new());
    let pool = McpSessionPool::start(&mut spec, config(sink), std::future::pending())
        .await
        .unwrap();
    let result = pool.clients[0].call_tool("test", json!({})).await;
    pool.shutdown().await;
    assert!(
        matches!(result, Err(McpError::CallTimedOut { after_secs, .. }) if after_secs == limit)
    );
}

#[tokio::test]
async fn server_failure_drain_observes_deadline_upgrade_after_unbounded_cancel() {
    if !python_available() {
        return;
    }
    let mut spec = plan(
        &json!({
            "first": server("resist"),
            "later": {"transport": "stdio", "command": ["false"], "effect": "read_only"}
        }),
        &["mcp.first.*", "mcp.later.*"],
        60,
    );
    let sink = Arc::new(HoldingSink::before(|event| {
        matches!(event, Event::McpServerCrashed { .. })
    }));
    let (cancel_tx, cancel_rx) = watch::channel(McpStartupCancel::Active);
    let trigger = {
        let sink = Arc::clone(&sink);
        tokio::spawn(async move {
            while !lifecycle(&sink.events)
                .iter()
                .any(|(kind, srv)| *kind == "shutdown" && srv == "first")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = cancel_tx.send(McpStartupCancel::Cancelled(None));
            tokio::time::sleep(Duration::from_millis(50)).await;
            let _ = cancel_tx.send(McpStartupCancel::Cancelled(Some(
                Instant::now() + Duration::from_millis(800),
            )));
        })
    };
    let started = Instant::now();
    let result = McpSessionPool::start_with_cancel_watch(
        &mut spec,
        config(Arc::clone(&sink) as Arc<dyn EventSink>),
        cancel_rx,
    )
    .await;
    trigger.await.unwrap();
    let elapsed = started.elapsed();

    assert!(matches!(result, Err(McpSessionStartError::Cancelled)));
    assert!(
        elapsed < Duration::from_secs(3),
        "deadline upgrade after Cancelled(None) must shorten failure drain: {elapsed:?}"
    );
    assert_crash_record_was_held(&sink).await;
    assert_eq!(
        lifecycle(&sink.events).last(),
        Some(&("exit", "first".into()))
    );
}

#[rstest::rstest]
#[case::empty_pool(false)]
#[case::referenced_server(true)]
#[tokio::test]
async fn start_with_ready_cancellation_returns_cancelled_without_starting_servers(
    #[case] with_server: bool,
) {
    let mut spec = if with_server {
        plan(&json!({"first": server("normal")}), &["mcp.first.*"], 30)
    } else {
        plan(&json!({}), &[], 30)
    };
    let sink = Arc::new(InMemorySink::new());
    let result = McpSessionPool::start(
        &mut spec,
        config(Arc::clone(&sink) as Arc<dyn EventSink>),
        std::future::ready(()),
    )
    .await;
    assert!(matches!(result, Err(McpSessionStartError::Cancelled)));
    assert!(lifecycle(&sink).is_empty());
}
