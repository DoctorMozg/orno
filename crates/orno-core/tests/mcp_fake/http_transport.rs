//! Requests and config errors of the HTTP transport.
//!
//! `wiremock` cannot fake the full streamable-HTTP handshake, so these tests
//! pin the wire-level contract instead: the right URL and headers go out and
//! config errors surface as `HandshakeFailed`. Wiremock returns 500, which
//! fails the handshake right after the first POST. End-to-end coverage lives
//! in `mcp_real.rs`.

use orno_core::mcp::{McpClient, RmcpClient};
use orno_core::pipeline::schema::{McpAuthConfig, McpHttpConfig};
use std::collections::BTreeMap;
use std::error::Error as _;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// A 500 response is the simplest way to short-circuit the rmcp
/// streamable-HTTP handshake: the transport bails with `OtherStatus`
/// before content-type negotiation, which propagates up to
/// `HandshakeFailed`. That's exactly the failure mode we want — we
/// only care that the request was sent, not that the handshake
/// completed.
fn fail_with_500() -> ResponseTemplate {
    ResponseTemplate::new(500)
}

#[tokio::test]
async fn http_initialize_posts_to_configured_url() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(fail_with_500())
        .expect(1u64..)
        .mount(&server)
        .await;

    let cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));

    let client =
        RmcpClient::new_http("http-server".to_string(), &cfg, None).expect("client builds");
    let err = client
        .initialize()
        .await
        .expect_err("500 from server must surface as a handshake error");

    let msg = err.to_string();
    assert!(
        msg.contains("handshake failed") && msg.contains("http-server"),
        "expected HandshakeFailed naming the server, got: {msg}"
    );
}

#[tokio::test]
async fn http_initialize_sends_bearer_auth_header() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("authorization", "Bearer test-token-abc"))
        .respond_with(fail_with_500())
        .expect(1u64..)
        .mount(&server)
        .await;

    let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
    cfg.auth = Some(McpAuthConfig::Bearer {
        token: "test-token-abc".into(),
    });

    let client =
        RmcpClient::new_http("http-bearer".to_string(), &cfg, None).expect("client builds");
    // We expect the handshake to fail (server returned 500). The real
    // assertion is on `MockServer::drop` — the `.expect(1u64..)` matcher
    // panics if no request with the right Authorization header arrived.
    assert!(
        client.initialize().await.is_err(),
        "500 from server must surface as an error"
    );
}

#[tokio::test]
async fn http_initialize_forwards_custom_headers() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("x-orno-test", "demo-123"))
        .respond_with(fail_with_500())
        .expect(1u64..)
        .mount(&server)
        .await;

    let mut headers = BTreeMap::new();
    headers.insert("X-Orno-Test".to_string(), "demo-123".into());

    let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
    cfg.headers = headers;

    let client =
        RmcpClient::new_http("http-headers".to_string(), &cfg, None).expect("client builds");
    assert!(
        client.initialize().await.is_err(),
        "500 from server must surface as an error"
    );
}

#[tokio::test]
async fn http_initialize_sends_basic_auth_header() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("authorization", "Basic dTpw"))
        .respond_with(fail_with_500())
        .expect(1u64..)
        .mount(&server)
        .await;

    let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
    cfg.auth = Some(McpAuthConfig::Basic {
        user: "u".to_string(),
        password: "p".into(),
    });

    let client = RmcpClient::new_http("http-basic".to_string(), &cfg, None).expect("client builds");
    assert!(
        client.initialize().await.is_err(),
        "500 from server must surface as an error"
    );
}

#[tokio::test]
async fn http_invalid_header_name_returns_handshake_failed() {
    // A space inside the header name is invalid per RFC 7230 and
    // `HeaderName::try_from` will reject it before we ever spawn a
    // request.
    let mut headers = BTreeMap::new();
    headers.insert("Bad Header".to_string(), "value".into());

    let mut cfg = McpHttpConfig::new("http://127.0.0.1:1/mcp".to_string());
    cfg.headers = headers;

    let client =
        RmcpClient::new_http("http-bad-header".to_string(), &cfg, None).expect("client builds");
    let err = client
        .initialize()
        .await
        .expect_err("invalid header name must surface as a HandshakeFailed");

    let top = err.to_string();
    assert!(
        top.contains("handshake failed") && top.contains("http-bad-header"),
        "top-level error should be HandshakeFailed naming the server: {top}"
    );

    let source = err
        .source()
        .expect("HandshakeFailed should carry the validation error as its source");
    let inner = source.to_string();
    assert!(
        inner.contains("invalid http header name") && inner.contains("Bad Header"),
        "source error should name the offending header: {inner}"
    );
}
