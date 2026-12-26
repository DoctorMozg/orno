use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rmcp::transport::JwtSigningAlgorithm;
use rmcp::transport::auth::ClientCredentialsConfig;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use super::protect::{protect_failure, protect_reply, protect_tools};
use super::{OauthGuard, authorize, credentials};
use crate::error::{McpAuthFailure, McpError};
use crate::events::Redactor;
use crate::mcp::{McpTool, McpToolReply};
use crate::pipeline::schema::{JwtAlgorithm, McpAuthConfig};
use crate::pipeline::secret::SecretString;

const SECRET_TOKEN: &str = "oauth-unit-token-99887766";

pub(super) async fn redactor_with_oauth(token: &str) -> (Arc<Redactor>, Arc<()>) {
    let redactor = Arc::new(Redactor::default());
    let lease = redactor
        .register_oauth_bounded(token)
        .await
        .expect("token registers with redactor");
    (redactor, lease)
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    while let Ok(n) = stream.read(&mut chunk).await {
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..pos]);
            let content_len = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if buf.len() >= pos + 4 + content_len {
                break;
            }
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

pub(super) fn spawn_http_server<F>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(&str) -> String + Send + Sync + 'static,
{
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    std_listener.set_nonblocking(true).expect("nonblocking");
    let addr = std_listener.local_addr().expect("local_addr");
    let listener = TcpListener::from_std(std_listener).expect("tokio listener");
    let handler = Arc::new(handler);
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let req = read_http_request(&mut stream).await;
                let resp = handler(&req);
                drop(stream.write_all(resp.as_bytes()).await);
                drop(stream.shutdown().await);
            });
        }
    });
    (format!("http://{addr}"), task)
}

fn spawn_async_http_server<F, Fut>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = String> + Send + 'static,
{
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    std_listener.set_nonblocking(true).expect("nonblocking");
    let addr = std_listener.local_addr().expect("local_addr");
    let listener = TcpListener::from_std(std_listener).expect("tokio listener");
    let handler = Arc::new(handler);
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let req = read_http_request(&mut stream).await;
                let resp = handler(req).await;
                drop(stream.write_all(resp.as_bytes()).await);
                drop(stream.shutdown().await);
            });
        }
    });
    (format!("http://{addr}"), task)
}

fn json_response(status: &str, body: &Value) -> String {
    let text = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
        text.len()
    )
}

#[test]
fn credentials_builds_client_secret_and_all_jwt_algorithms() {
    let secret_cfg = McpAuthConfig::OauthClientSecret {
        client_id: "cid".into(),
        client_secret: SecretString::Literal("csec".into()),
        scopes: vec!["read".into()],
        resource: None,
    };
    assert!(matches!(
        credentials("srv", "https://mcp.example/v1", &secret_cfg).expect("ok"),
        Some(ClientCredentialsConfig::ClientSecret { resource: Some(r), .. })
            if r == "https://mcp.example/v1"
    ));

    for (alg, expected_alg) in [
        (JwtAlgorithm::Rs256, JwtSigningAlgorithm::RS256),
        (JwtAlgorithm::Rs384, JwtSigningAlgorithm::RS384),
        (JwtAlgorithm::Rs512, JwtSigningAlgorithm::RS512),
        (JwtAlgorithm::Es256, JwtSigningAlgorithm::ES256),
        (JwtAlgorithm::Es384, JwtSigningAlgorithm::ES384),
    ] {
        let jwt_cfg = McpAuthConfig::OauthPrivateKeyJwt {
            client_id: "cid".into(),
            private_key: SecretString::Literal("pem-bytes".into()),
            algorithm: alg,
            audience: Some("https://auth.example/token".into()),
            scopes: vec![],
            resource: Some("https://custom.resource".into()),
        };
        assert!(matches!(
            credentials("srv", "https://mcp.example", &jwt_cfg).expect("ok"),
            Some(ClientCredentialsConfig::PrivateKeyJwt {
                signing_algorithm,
                resource: Some(r),
                ..
            }) if std::mem::discriminant(&signing_algorithm)
                == std::mem::discriminant(&expected_alg)
                && r == "https://custom.resource"
        ));
    }
    assert!(
        credentials("srv", "https://x", &McpAuthConfig::None)
            .expect("none")
            .is_none()
    );
    let unresolved = McpAuthConfig::OauthClientSecret {
        client_id: "cid".into(),
        client_secret: SecretString::secret("MISSING_SECRET"),
        scopes: vec![],
        resource: None,
    };
    assert!(matches!(
        credentials("srv", "https://x", &unresolved),
        Err(McpError::HandshakeFailed { .. })
    ));
}

#[tokio::test]
async fn protect_tools_reply_and_failure_redact_oauth_tokens() {
    let (redactor, _lease) = redactor_with_oauth(SECRET_TOKEN).await;

    let poisoned_name = vec![McpTool {
        name: format!("tool-{SECRET_TOKEN}"),
        description: String::new(),
        schema: json!({}),
    }];
    assert!(matches!(
        protect_tools(poisoned_name, "srv", &redactor),
        Err(McpError::HandshakeFailed { .. })
    ));

    let clean_tools = protect_tools(
        vec![McpTool {
            name: "safe".into(),
            description: format!("uses {SECRET_TOKEN}"),
            schema: json!({"default": SECRET_TOKEN}),
        }],
        "srv",
        &redactor,
    )
    .expect("redacted tools");
    assert!(!clean_tools[0].description.contains(SECRET_TOKEN));
    assert!(!clean_tools[0].schema.to_string().contains(SECRET_TOKEN));

    let reply = protect_reply(
        McpToolReply {
            ok: true,
            text_blocks: vec![format!("bearer {SECRET_TOKEN}")],
            structured_content: Some(json!({"tok": SECRET_TOKEN})),
        },
        &redactor,
    );
    assert!(!reply.text_blocks[0].contains(SECRET_TOKEN));
    assert!(
        !reply
            .structured_content
            .expect("structured")
            .to_string()
            .contains(SECRET_TOKEN)
    );
}

#[tokio::test]
async fn protect_failure_handles_mcp_error_generic_chain_and_passthrough() {
    let (redactor, _lease) = redactor_with_oauth(SECRET_TOKEN).await;

    let mcp_err = McpError::CallFailed {
        server: "srv".into(),
        tool: "t".into(),
        source: Box::new(rmcp::ServiceError::McpError(rmcp::model::ErrorData::new(
            rmcp::model::ErrorCode::INTERNAL_ERROR,
            format!("msg {SECRET_TOKEN}"),
            Some(json!({"leak": SECRET_TOKEN})),
        ))),
    };
    let sanitized = protect_failure(mcp_err, &redactor);
    assert!(!format!("{sanitized:?}").contains(SECRET_TOKEN));

    let generic = McpError::HandshakeFailed {
        server: "srv".into(),
        source: Box::new(std::io::Error::other(format!("leaked {SECRET_TOKEN}"))),
    };
    let sanitized_generic = protect_failure(generic, &redactor);
    assert!(!format!("{sanitized_generic:?}").contains(SECRET_TOKEN));

    let passthrough = McpError::CallTimedOut {
        server: "srv".into(),
        tool: "x".into(),
        after_secs: 5,
    };
    assert!(matches!(
        protect_failure(passthrough, &redactor),
        McpError::CallTimedOut { .. }
    ));
}

fn spawn_oauth_token_server(
    token_hits: Arc<AtomicUsize>,
    token_type: &'static str,
    allow_renewal: Arc<Notify>,
    renewed_sent: Arc<Notify>,
) -> (String, tokio::task::JoinHandle<()>) {
    let base_holder = Arc::new(Mutex::new(String::new()));
    let base_for_srv = Arc::clone(&base_holder);
    let (base, task) = spawn_async_http_server(move |req| {
        let token_hits = Arc::clone(&token_hits);
        let allow_renewal = Arc::clone(&allow_renewal);
        let renewed_sent = Arc::clone(&renewed_sent);
        let base_url = base_for_srv.lock().unwrap().clone();
        async move {
            let path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("/");
            if path == "/.well-known/oauth-authorization-server" {
                json_response(
                    "200 OK",
                    &json!({
                        "issuer": base_url,
                        "authorization_endpoint": format!("{base_url}/authorize"),
                        "token_endpoint": format!("{base_url}/token"),
                        "response_types_supported": ["code"],
                        "grant_types_supported": ["client_credentials"],
                        "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic"]
                    }),
                )
            } else if path == "/token" {
                let n = token_hits.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json_response(
                        "200 OK",
                        &json!({"access_token": "oauth-first-token-00112233", "token_type": token_type, "expires_in": 2}),
                    )
                } else {
                    allow_renewal.notified().await;
                    renewed_sent.notify_one();
                    json_response(
                        "200 OK",
                        &json!({"access_token": "oauth-second-token-44556677", "token_type": token_type, "expires_in": 60}),
                    )
                }
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into()
            }
        }
    });
    *base_holder.lock().unwrap() = base.clone();
    (base, task)
}

fn assert_auth_phase(err: McpError, expected_phase: &str) {
    match err {
        McpError::HandshakeFailed { source, .. } => {
            let auth_err = source
                .downcast_ref::<McpAuthFailure>()
                .expect("McpAuthFailure");
            assert_eq!(auth_err.phase, expected_phase);
        },
        other => panic!("expected HandshakeFailed, got {other:?}"),
    }
}

fn text_reply(text: &str) -> McpToolReply {
    McpToolReply {
        ok: true,
        text_blocks: vec![text.into()],
        structured_content: None,
    }
}

fn secret_cfg(url: &str) -> ClientCredentialsConfig {
    ClientCredentialsConfig::ClientSecret {
        client_id: "cid".into(),
        client_secret: "csec".into(),
        scopes: vec![],
        resource: Some(url.to_owned()),
    }
}

#[tokio::test]
async fn authorize_driver_acquires_renews_and_stops_cleanly() {
    use std::mem::ManuallyDrop;

    let token_hits = Arc::new(AtomicUsize::new(0));
    let allow_renewal = Arc::new(Notify::new());
    let renewed_sent = Arc::new(Notify::new());
    let (base, srv_task) = spawn_oauth_token_server(
        Arc::clone(&token_hits),
        "Bearer",
        Arc::clone(&allow_renewal),
        Arc::clone(&renewed_sent),
    );
    // Avoid blocking on RenewalTask::drop's synchronous thread join if a timeout panics.
    let mut guard = ManuallyDrop::new(OauthGuard::none());
    assert!(guard.protect_tools(vec![], "srv").is_ok());
    assert_eq!(
        guard
            .call_guard()
            .protect_reply(text_reply("plain"))
            .text_blocks,
        vec!["plain"]
    );

    let url = format!("{base}/mcp");
    let client = tokio::time::timeout(
        Duration::from_secs(5),
        authorize(
            "srv",
            &url,
            secret_cfg(&url),
            Arc::new(Redactor::default()),
            &mut guard,
        ),
    )
    .await
    .expect("authorize timeout")
    .expect("authorize succeeds");
    assert_eq!(
        client.installed.current().expect("first token").0,
        "oauth-first-token-00112233"
    );

    allow_renewal.notify_one();
    tokio::time::timeout(Duration::from_secs(5), renewed_sent.notified())
        .await
        .expect("renewal request arrived");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while client
        .installed
        .current()
        .map_or(true, |(tok, _)| tok != "oauth-second-token-44556677")
    {
        assert!(tokio::time::Instant::now() < deadline, "renewal timed out");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let redacted = guard
        .call_guard()
        .protect_reply(text_reply("tok oauth-second-token-44556677"));
    assert!(!redacted.text_blocks[0].contains("oauth-second-token-44556677"));
    let _history = tokio::time::timeout(Duration::from_secs(5), guard.stop_protecting_history())
        .await
        .expect("stop_protecting_history timed out");
    drop(ManuallyDrop::into_inner(guard));
    srv_task.abort();
}

#[tokio::test]
async fn authorize_rejects_missing_metadata_and_non_bearer_tokens() {
    use std::mem::ManuallyDrop;

    let (no_meta_base, t1) = spawn_http_server(|_| {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into()
    });
    let no_meta_url = format!("{no_meta_base}/mcp");
    let mut guard = ManuallyDrop::new(OauthGuard::none());
    let Err(err) = tokio::time::timeout(
        Duration::from_secs(5),
        authorize(
            "srv",
            &no_meta_url,
            secret_cfg(&no_meta_url),
            Arc::new(Redactor::default()),
            &mut guard,
        ),
    )
    .await
    .expect("discovery failure timeout") else {
        panic!("missing metadata fails");
    };
    assert_auth_phase(err, "discovery");
    tokio::time::timeout(Duration::from_secs(5), guard.stop())
        .await
        .expect("guard.stop timed out");
    drop(ManuallyDrop::into_inner(guard));
    t1.abort();

    let hits = Arc::new(AtomicUsize::new(0));
    let (bad_tok_base, t2) = spawn_oauth_token_server(
        Arc::clone(&hits),
        "DPoP",
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );
    let bad_tok_url = format!("{bad_tok_base}/mcp");
    let mut guard2 = ManuallyDrop::new(OauthGuard::none());
    let Err(err2) = tokio::time::timeout(
        Duration::from_secs(5),
        authorize(
            "srv",
            &bad_tok_url,
            secret_cfg(&bad_tok_url),
            Arc::new(Redactor::default()),
            &mut guard2,
        ),
    )
    .await
    .expect("non-bearer failure timeout") else {
        panic!("non-bearer token fails");
    };
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_auth_phase(err2, "token exchange");
    tokio::time::timeout(Duration::from_secs(5), guard2.stop())
        .await
        .expect("guard2.stop timed out");
    drop(ManuallyDrop::into_inner(guard2));
    t2.abort();
}
