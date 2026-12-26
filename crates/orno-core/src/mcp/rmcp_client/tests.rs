use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::task::JoinHandle;

use super::super::McpClient;
use super::RmcpClient;
use super::config::missing_mcp_auth_message;
use super::process::StderrReader;
use crate::error::McpError;

/// In-memory MCP JSON-RPC responder over duplex streams, needing no subprocesses.
fn spawn_duplex_mcp_server(
    calls_seen: Arc<Mutex<Vec<Value>>>,
) -> (
    tokio::io::DuplexStream,
    tokio::io::DuplexStream,
    JoinHandle<()>,
) {
    let (client_read, mut server_write) = tokio::io::duplex(8192);
    let (server_read, client_write) = tokio::io::duplex(8192);
    let handle = tokio::spawn(async move {
        let mut lines = BufReader::new(server_read).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(msg) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let Some(id) = msg.get("id").cloned() else {
                continue;
            };
            let result = match msg["method"].as_str() {
                Some("initialize") => json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": { "name": "in-memory", "version": "1" }
                }),
                Some("tools/list") => json!({
                    "tools": [{
                        "name": "echo",
                        "description": "echoes args",
                        "inputSchema": { "type": "object" }
                    }]
                }),
                Some("tools/call") => {
                    calls_seen.lock().unwrap().push(msg["params"].clone());
                    let args = msg["params"]["arguments"].clone();
                    json!({
                        "content": [{ "type": "text", "text": args.to_string() }],
                        "structuredContent": { "echoed": args },
                        "isError": false
                    })
                },
                _ => json!({}),
            };
            let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            let mut payload = reply.to_string();
            payload.push('\n');
            if server_write.write_all(payload.as_bytes()).await.is_err() {
                break;
            }
            if server_write.flush().await.is_err() {
                break;
            }
        }
    });
    (client_read, client_write, handle)
}

#[tokio::test]
async fn shutdown_joins_or_aborts_stderr_reader() {
    for hung in [false, true] {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finished, mut dropped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _finish_on_drop = finished;
            entered.send(()).unwrap();
            if hung {
                std::future::pending::<()>().await;
            }
        });
        started.await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), StderrReader(task).join())
            .await
            .expect("reader teardown is bounded");
        assert!(matches!(
            dropped.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
    }
}

// Runs in the default build, where the refusal itself is compiled out.
#[rstest::rstest]
#[case::client_secret("oauth_client_secret")]
#[case::private_key_jwt("oauth_private_key_jwt")]
fn missing_mcp_auth_message_names_server_kind_and_feature(#[case] auth_kind: &str) {
    let message = missing_mcp_auth_message("search-api", auth_kind);

    assert!(message.contains("search-api"), "{message}");
    assert!(message.contains(auth_kind), "{message}");
    assert!(message.contains("mcp-auth"), "{message}");
    assert!(
        !message.to_lowercase().contains("rmcp"),
        "the refusal must not leak the transport crate: {message}"
    );
}

#[tokio::test]
async fn call_tool_with_content_rejects_disconnected_client() {
    let (r, w) = tokio::io::duplex(64);
    let client = RmcpClient::from_pipes("demo".into(), r, w);
    let Err(err) = client.call_tool_with_content("echo", json!({})).await else {
        panic!("uninitialized client must reject calls");
    };
    let McpError::CallFailed {
        server,
        tool,
        source,
    } = err
    else {
        panic!("expected CallFailed, got {err:?}");
    };
    assert_eq!(server, "demo");
    assert_eq!(tool, "echo");
    assert!(source.to_string().contains("not connected"), "{source}");
}

#[tokio::test]
async fn pipes_client_validates_args_and_shuts_down() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (r, w, server) = spawn_duplex_mcp_server(Arc::clone(&calls));
    let client = RmcpClient::from_pipes("mem".into(), r, w);

    let tools = client.initialize().await.expect("pipes initialize");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "echo");
    // Repeat initialize returns cached tools.
    assert_eq!(client.initialize().await.unwrap().len(), 1);
    assert!(client.has_time_left().await);

    // Non-object arguments fail locally with InvalidInput without hitting the server.
    for (bad, expected_kind) in [(json!(["x"]), "an array"), (json!(42), "a number")] {
        let Err(err) = client.call_tool_with_content("echo", bad).await else {
            panic!("non-object args must be rejected");
        };
        let McpError::CallFailed { source, .. } = err else {
            panic!("expected CallFailed, got {err:?}");
        };
        let io = source
            .downcast_ref::<std::io::Error>()
            .expect("invalid-args source is std::io::Error");
        assert_eq!(io.kind(), std::io::ErrorKind::InvalidInput);
        assert!(
            io.to_string()
                .contains(&format!("must be a JSON object, got {expected_kind}")),
            "{io}"
        );
    }

    // Object arguments reach the server and preserve structured content; null omits `arguments`.
    let reply = client
        .call_tool_with_content("echo", json!({ "k": "v" }))
        .await
        .expect("object args succeed");
    assert!(reply.ok);
    assert_eq!(
        reply.structured_content,
        Some(json!({ "echoed": { "k": "v" } }))
    );
    let null_res = client
        .call_tool("echo", Value::Null)
        .await
        .expect("null args succeed");
    assert!(null_res.ok);

    // Shutdown transitions to Disconnected; re-initializing fails cleanly.
    client.shutdown().await.expect("shutdown succeeds");
    server.await.expect("duplex server exits cleanly");
    let recorded = calls.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0]["arguments"], json!({ "k": "v" }));
    assert!(
        recorded[1].get("arguments").is_none(),
        "null args must omit `arguments`: {}",
        recorded[1]
    );
    let reinit = client
        .initialize()
        .await
        .expect_err("re-initialize after shutdown must fail");
    assert!(matches!(reinit, McpError::SpawnFailed { .. }));
}

#[tokio::test]
async fn expired_run_deadline_refuses_call_without_sending() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (r, w, server) = spawn_duplex_mcp_server(Arc::clone(&calls));
    let client = RmcpClient::from_pipes("expired".into(), r, w).with_run_deadline(
        Instant::now()
            .checked_sub(Duration::from_secs(1))
            .unwrap_or_else(Instant::now),
    );
    client.initialize().await.expect("initialize succeeds");

    assert!(!client.has_time_left().await);
    let Err(err) = client.call_tool_with_content("echo", json!({})).await else {
        panic!("expired deadline must refuse call");
    };
    assert!(matches!(
        err,
        McpError::CallTimedOut {
            ref server,
            ref tool,
            after_secs: 0
        } if server == "expired" && tool == "echo"
    ));
    client.shutdown().await.expect("shutdown succeeds");
    server.await.expect("duplex server exits cleanly");
    assert!(
        calls.lock().unwrap().is_empty(),
        "expired call must never be written to the transport"
    );
}

#[test]
fn config_helpers_cover_variants_and_bounds() {
    use std::collections::BTreeMap;

    use rmcp::model::ContentBlock;

    use super::config::{
        call_timeout, content_text, expose_all, json_kind, non_zero, startup_timeout,
        whole_secs_rounded_up,
    };
    use crate::pipeline::schema::McpDefaults;
    use crate::pipeline::secret::SecretString;

    assert_eq!(json_kind(&Value::Null), "null");
    assert_eq!(json_kind(&json!(true)), "a boolean");
    assert_eq!(json_kind(&json!(1)), "a number");
    assert_eq!(json_kind(&json!("a")), "a string");
    assert_eq!(json_kind(&json!([])), "an array");
    assert_eq!(json_kind(&json!({})), "an object");

    assert_eq!(content_text(ContentBlock::text("hi")), "hi");
    assert_eq!(
        content_text(ContentBlock::image("AA==", "image/png")),
        "[image content omitted]"
    );
    assert_eq!(
        content_text(ContentBlock::audio("AA==", "audio/wav")),
        "[audio content omitted]"
    );

    assert_eq!(whole_secs_rounded_up(Duration::from_millis(1)), 1);
    assert_eq!(whole_secs_rounded_up(Duration::from_secs(2)), 2);
    assert!(non_zero(Some(Duration::ZERO), "call_timeout").is_err());
    assert_eq!(
        non_zero(Some(Duration::from_secs(3)), "call_timeout").expect("ok"),
        Some(Duration::from_secs(3))
    );
    assert_eq!(non_zero(None, "call_timeout").expect("none"), None);
    let defaults = McpDefaults {
        call_timeout_secs: Some(12),
    };
    assert_eq!(call_timeout(None, Some(&defaults)), Duration::from_secs(12));
    assert_eq!(startup_timeout(Some(7)), Duration::from_secs(7));

    let unresolved = BTreeMap::from([("K".into(), SecretString::secret("MISSING"))]);
    assert!(matches!(
        expose_all("srv", &unresolved),
        Err(McpError::HandshakeFailed { .. })
    ));
}

#[tokio::test]
async fn stdio_builder_validation_paths() {
    use std::collections::BTreeMap;

    use crate::events::Redactor;
    use crate::pipeline::schema::{DeclaredEffect, McpStdioConfig};

    let stdio = RmcpClient::new_stdio(
        "s".into(),
        &McpStdioConfig {
            command: vec![],
            env: BTreeMap::new(),
            startup_timeout_secs: Some(2),
            call_timeout_secs: Some(3),
            effect: DeclaredEffect::default(),
        },
        None,
    )
    .expect("stdio")
    .with_stderr_policy(Arc::new(Redactor::default()), true)
    .with_metadata_only_tracing(true)
    .with_call_timeout(None)
    .expect("off")
    .with_startup_timeout(None)
    .expect("off");
    let dbg = format!("{stdio:?}");
    assert!(dbg.contains("stdio") && dbg.contains("off"), "{dbg}");
    assert!(matches!(
        stdio.initialize().await,
        Err(McpError::SpawnFailed { .. })
    ));

    let missing_bin = RmcpClient::new_stdio(
        "missing".into(),
        &McpStdioConfig {
            command: vec!["/definitely-missing-orno-mcp-binary-xyz".into()],
            env: BTreeMap::new(),
            startup_timeout_secs: Some(2),
            call_timeout_secs: None,
            effect: DeclaredEffect::default(),
        },
        None,
    )
    .expect("stdio");
    assert!(matches!(
        missing_bin.initialize().await,
        Err(McpError::SpawnFailed { .. })
    ));
}

fn assert_handshake_source_eq(err: McpError, expected: &str) {
    match err {
        McpError::HandshakeFailed { source, .. } => {
            assert_eq!(source.to_string(), expected);
        },
        other => panic!("expected HandshakeFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn http_builder_validation_paths() {
    use std::collections::BTreeMap;

    use crate::events::Redactor;
    use crate::pipeline::schema::{DeclaredEffect, McpAuthConfig, McpHttpConfig};
    use crate::pipeline::secret::SecretString;

    let bad_hdr = RmcpClient::new_http(
        "h".into(),
        &McpHttpConfig {
            url: "http://127.0.0.1:1/mcp".into(),
            headers: BTreeMap::from([("bad header".into(), SecretString::Literal("v".into()))]),
            auth: Some(McpAuthConfig::Bearer {
                token: SecretString::Literal("tok".into()),
            }),
            startup_timeout_secs: Some(2),
            call_timeout_secs: None,
            effect: DeclaredEffect::default(),
        },
        None,
    )
    .expect("http")
    .with_redactor(Arc::new(Redactor::default()));
    assert!(format!("{bad_hdr:?}").contains("http"));
    assert_handshake_source_eq(
        bad_hdr.initialize().await.expect_err("invalid header name"),
        "invalid http header name `bad header`: invalid HTTP header name",
    );

    let bad_val = RmcpClient::new_http(
        "h2".into(),
        &McpHttpConfig {
            url: "http://127.0.0.1:1/mcp".into(),
            headers: BTreeMap::from([("x-ok".into(), SecretString::Literal("bad\r\nval".into()))]),
            auth: Some(McpAuthConfig::Basic {
                user: "u".into(),
                password: SecretString::Literal("p".into()),
            }),
            startup_timeout_secs: Some(2),
            call_timeout_secs: None,
            effect: DeclaredEffect::default(),
        },
        None,
    )
    .expect("http");
    assert_handshake_source_eq(
        bad_val
            .initialize()
            .await
            .expect_err("invalid header value"),
        "invalid http header value for `x-ok`: failed to parse header value",
    );
}
