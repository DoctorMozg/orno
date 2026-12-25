//! `OAuth` client credentials for http MCP servers, end to end through
//! `RmcpClient`: a fake identity provider and a fake streamable-HTTP MCP
//! endpoint run on loopback.
#![cfg(feature = "mcp-auth")]

#[path = "../src/test_support/scoped_dispatch.rs"]
mod scoped_dispatch;

use std::collections::BTreeMap;
use std::error::Error as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use orno_core::events::{DeltaRedactor, Redactor};
use orno_core::mcp::{McpClient, RmcpClient};
use orno_core::pipeline::schema::{JwtAlgorithm, McpAuthConfig, McpHttpConfig};
use orno_core::{McpAuthFailure, McpError};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing::instrument::WithSubscriber as _;
use wiremock::matchers::{body_partial_json, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use scoped_dispatch::scoped_dispatch;

const WAIT: Duration = Duration::from_secs(5);

const CLIENT_ID: &str = "client-1";
const SECRET: &str = "s3cret-value";
const ES256_PRIVATE: &str = include_str!("fixtures/oauth/es256.pem");
const ES256_PUBLIC: &str = include_str!("fixtures/oauth/es256.pub.pem");
const RS256_PRIVATE: &str = include_str!("fixtures/oauth/rs256.pem");
const RS256_PUBLIC: &str = include_str!("fixtures/oauth/rs256.pub.pem");

/// How the fake identity provider authenticates the client.
#[derive(Clone)]
enum Verify {
    Secret(&'static str),
    Jwt {
        algorithm: Algorithm,
        public_pem: &'static str,
    },
}

impl Verify {
    fn methods(&self) -> Value {
        match self {
            Self::Secret(_) => json!(["client_secret_post"]),
            Self::Jwt { .. } => json!(["private_key_jwt"]),
        }
    }
}

#[derive(Default)]
struct Observed {
    /// Form fields of every token request, valid or not.
    token_forms: Vec<BTreeMap<String, String>>,
    /// `jti` of every assertion that verified.
    jtis: Vec<String>,
    /// JSON-RPC method and `Authorization` header of every MCP POST.
    mcp_posts: Vec<(String, Option<String>)>,
}

struct Fake {
    server: MockServer,
    seen: Arc<Mutex<Observed>>,
}

impl Fake {
    async fn start(verify: Verify, expires_in: u64) -> Self {
        Self::with_renewal(verify, expires_in, |response| response).await
    }

    async fn with_renewal(
        verify: Verify,
        expires_in: u64,
        renew: impl Fn(ResponseTemplate) -> ResponseTemplate + Send + Sync + 'static,
    ) -> Self {
        Self::with_endpoint(verify, expires_in, renew, None).await
    }

    async fn with_endpoint(
        verify: Verify,
        expires_in: u64,
        renew: impl Fn(ResponseTemplate) -> ResponseTemplate + Send + Sync + 'static,
        token_endpoint: Option<&str>,
    ) -> Self {
        let server = MockServer::start().await;
        let seen = Arc::new(Mutex::new(Observed::default()));
        let base = server.uri();

        let metadata = json!({
            "issuer": base,
            "authorization_endpoint": format!("{base}/authorize"),
            "token_endpoint": token_endpoint.map_or_else(|| format!("{base}/token"), str::to_owned),
            "response_types_supported": ["code"],
            "token_endpoint_auth_methods_supported": verify.methods(),
            "token_endpoint_auth_signing_alg_values_supported": ["ES256", "RS256"],
        });
        Mock::given(method("GET"))
            .and(path("/.well-known/oauth-authorization-server"))
            .respond_with(ResponseTemplate::new(200).set_body_json(metadata))
            .mount(&server)
            .await;

        let observed = Arc::clone(&seen);
        let issuer = base.clone();
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(move |req: &Request| {
                let mut seen = observed.lock().expect("lock");
                let renewal = !seen.token_forms.is_empty();
                let response = token_response(req, &verify, &issuer, expires_in, &mut seen);
                if renewal { renew(response) } else { response }
            })
            .mount(&server)
            .await;

        let observed = Arc::clone(&seen);
        Mock::given(method("POST"))
            .and(path("/mcp"))
            .respond_with(move |req: &Request| mcp_response(req, &observed))
            .mount(&server)
            .await;
        for verb in ["GET", "DELETE"] {
            Mock::given(method(verb))
                .and(path("/mcp"))
                .respond_with(ResponseTemplate::new(if verb == "GET" { 405 } else { 200 }))
                .mount(&server)
                .await;
        }
        Self { server, seen }
    }

    fn url(&self) -> String {
        format!("{}/mcp", self.server.uri())
    }

    fn token_requests(&self) -> usize {
        self.seen.lock().expect("lock").token_forms.len()
    }

    async fn wait_for_renewal(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.token_requests() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("provider received a renewal request");
    }

    /// The first request of an MCP session with this HTTP method, once it arrives.
    /// `OAuth` discovery also probes the endpoint, without a session.
    async fn session_request(&self, verb: &str) -> Request {
        tokio::time::timeout(WAIT, async {
            loop {
                let requests = self.server.received_requests().await.expect("recorded");
                let found = requests.into_iter().find(|req| {
                    req.method.as_str() == verb && req.headers.contains_key("mcp-session-id")
                });
                if let Some(request) = found {
                    return request;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the client never sent {verb} /mcp"))
    }

    /// The `Authorization` header of each MCP POST with this JSON-RPC method.
    fn authorizations(&self, rpc_method: &str) -> Vec<Option<String>> {
        let seen = self.seen.lock().expect("lock");
        seen.mcp_posts
            .iter()
            .filter(|(m, _)| m == rpc_method)
            .map(|(_, auth)| auth.clone())
            .collect()
    }
}

fn form(req: &Request) -> BTreeMap<String, String> {
    reqwest::Url::parse(&format!(
        "http://form.invalid/?{}",
        String::from_utf8_lossy(&req.body)
    ))
    .expect("form body parses")
    .query_pairs()
    .map(|(k, v)| (k.into_owned(), v.into_owned()))
    .collect()
}

fn token_response(
    req: &Request,
    verify: &Verify,
    issuer: &str,
    expires_in: u64,
    seen: &mut Observed,
) -> ResponseTemplate {
    let fields = form(req);
    seen.token_forms.push(fields.clone());
    let rejected = || {
        ResponseTemplate::new(401).set_body_json(json!({
            "error": "invalid_client",
            "error_description": "client authentication failed",
        }))
    };
    if fields.get("grant_type").map(String::as_str) != Some("client_credentials") {
        return rejected();
    }
    match verify {
        Verify::Secret(expected) => {
            let ok = fields.get("client_id").map(String::as_str) == Some(CLIENT_ID)
                && fields.get("client_secret").map(String::as_str) == Some(*expected);
            if !ok {
                return rejected();
            }
        },
        Verify::Jwt {
            algorithm,
            public_pem,
        } => {
            let Some(assertion) = fields.get("client_assertion") else {
                return rejected();
            };
            let key = match algorithm {
                Algorithm::ES256 => DecodingKey::from_ec_pem(public_pem.as_bytes()),
                _ => DecodingKey::from_rsa_pem(public_pem.as_bytes()),
            }
            .expect("fixture public key parses");
            let mut validation = Validation::new(*algorithm);
            validation.set_audience(&[issuer]);
            validation.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
            let Ok(data) = decode::<Value>(assertion, &key, &validation) else {
                return rejected();
            };
            let claims = &data.claims;
            let lifetime =
                claims["exp"].as_u64().unwrap_or(0) - claims["iat"].as_u64().unwrap_or(0);
            if claims["iss"] != CLIENT_ID || claims["sub"] != CLIENT_ID || lifetime > 300 {
                return rejected();
            }
            seen.jtis
                .push(claims["jti"].as_str().unwrap_or_default().to_string());
        },
    }
    ResponseTemplate::new(200).set_body_json(json!({
        "access_token": format!("tok-{}", seen.token_forms.len()),
        "token_type": "Bearer",
        "expires_in": expires_in,
    }))
}

fn mcp_response(req: &Request, observed: &Mutex<Observed>) -> ResponseTemplate {
    let body: Value = serde_json::from_slice(&req.body).expect("json-rpc body");
    let rpc_method = body["method"].as_str().unwrap_or_default().to_string();
    let auth = req
        .headers
        .get("authorization")
        .map(|v| v.to_str().expect("ascii header").to_string());
    observed
        .lock()
        .expect("lock")
        .mcp_posts
        .push((rpc_method.clone(), auth));

    let Some(id) = body.get("id") else {
        return ResponseTemplate::new(202);
    };
    let result = match rpc_method.as_str() {
        "initialize" => json!({
            "protocolVersion": body["params"]["protocolVersion"],
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "fake", "version": "1" },
        }),
        "tools/list" => json!({ "tools": [{
            "name": "echo", "description": "", "inputSchema": { "type": "object" },
        }]}),
        "tools/call" => json!({ "content": [{ "type": "text", "text": "ok" }] }),
        other => panic!("fake MCP endpoint got unexpected method `{other}`"),
    };
    let message = json!({ "jsonrpc": "2.0", "id": id, "result": result });
    if rpc_method == "tools/call" {
        let reply = ResponseTemplate::new(200).set_body_raw(
            format!("event: message\ndata: {message}\n\n"),
            "text/event-stream",
        );
        if body["params"]["arguments"]["hold"] == true {
            return reply.set_delay(Duration::from_secs(60));
        }
        return reply;
    }
    ResponseTemplate::new(200).set_body_json(message)
}

struct GatedProvider {
    endpoint: String,
    waiting: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
    finished: JoinHandle<bool>,
}

impl GatedProvider {
    async fn start(expires_in: u64) -> Self {
        let server = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind provider");
        let endpoint = format!(
            "http://{}/token",
            server.local_addr().expect("provider address")
        );
        let (received, waiting) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let finished = tokio::spawn(async move {
            let mut initial = accept_exchange(&server).await;
            send_token(&mut initial, "tok-1", expires_in).await;
            let mut renewal = accept_exchange(&server).await;
            received.send(()).expect("test is waiting for renewal");
            let mut byte = [0];
            tokio::select! {
                result = renewal.read(&mut byte) => {
                    assert_eq!(result.expect("read renewal connection"), 0, "client closes socket");
                    false
                },
                Ok(()) = released => {
                    send_token(&mut renewal, "tok-2", expires_in).await;
                    true
                },
                else => false,
            }
        });
        Self {
            endpoint,
            waiting,
            release,
            finished,
        }
    }
}

async fn accept_exchange(server: &TcpListener) -> TcpStream {
    let (socket, _) = server.accept().await.expect("accept exchange");
    let mut request = BufReader::new(socket);
    let mut line = String::new();
    request.read_line(&mut line).await.expect("request line");
    assert!(line.starts_with("POST /token HTTP/1.1"));
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(
            request.read_line(&mut line).await.expect("request header"),
            0
        );
        if line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
            length = Some(value.trim().parse().expect("body length"));
        }
    }
    let mut body = vec![0; length.expect("content length header")];
    request.read_exact(&mut body).await.expect("request body");
    assert!(String::from_utf8_lossy(&body).contains("grant_type=client_credentials"));
    request.into_inner()
}

async fn send_token(socket: &mut TcpStream, token: &str, expires_in: u64) {
    let body = json!({"access_token": token, "token_type": "Bearer", "expires_in": expires_in});
    let body = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len(),
    );
    socket
        .write_all(response.as_bytes())
        .await
        .expect("token reply");
    socket.shutdown().await.expect("close token response");
}

fn client(url: String, auth: McpAuthConfig) -> RmcpClient {
    let mut cfg = McpHttpConfig::new(url);
    cfg.auth = Some(auth);
    cfg.startup_timeout_secs = Some(10);
    RmcpClient::new_http("oauth-server".to_string(), &cfg, None).expect("client builds")
}

fn secret_auth(secret: &str) -> McpAuthConfig {
    McpAuthConfig::OauthClientSecret {
        client_id: CLIENT_ID.to_string(),
        client_secret: secret.into(),
        scopes: vec!["read".to_string(), "write".to_string()],
        resource: None,
    }
}

fn jwt_auth(algorithm: JwtAlgorithm, private_key: &str) -> McpAuthConfig {
    McpAuthConfig::OauthPrivateKeyJwt {
        client_id: CLIENT_ID.to_string(),
        private_key: private_key.into(),
        algorithm,
        audience: None,
        scopes: vec![],
        resource: None,
    }
}

fn capture_traces(level: tracing::Level) -> (tempfile::NamedTempFile, tracing::Dispatch) {
    let trace = tempfile::NamedTempFile::new().expect("trace capture file");
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(level)
        .with_writer(Mutex::new(trace.reopen().expect("trace writer")))
        .finish();
    (trace, scoped_dispatch(subscriber))
}

async fn find_trace_line(
    trace: &tempfile::NamedTempFile,
    matches: impl Fn(&str) -> bool,
) -> String {
    loop {
        let logs = std::fs::read_to_string(trace.path()).expect("trace output");
        if let Some(line) = logs.lines().find(|line| matches(line)) {
            return line.to_string();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Every message in the error chain, for leak checks.
fn chain(err: &McpError) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(e) = source {
        out.push_str(" | ");
        out.push_str(&e.to_string());
        source = e.source();
    }
    out
}

fn auth_failure(err: &McpError) -> &McpAuthFailure {
    err.source()
        .and_then(|s| s.downcast_ref::<McpAuthFailure>())
        .unwrap_or_else(|| panic!("expected McpAuthFailure source, got: {}", chain(err)))
}

#[tokio::test]
async fn client_secret_token_is_sent_on_every_mcp_request() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let url = fake.url();
    let mcp = client(url.clone(), secret_auth(SECRET));

    let tools = mcp.initialize().await.expect("handshake succeeds");
    let reply = mcp
        .call_tool("echo", json!({}))
        .await
        .expect("call succeeds");
    mcp.shutdown().await.expect("shutdown");

    assert_eq!(tools.len(), 1);
    assert_eq!(reply.content, "ok");
    for rpc_method in ["initialize", "tools/list", "tools/call"] {
        assert_eq!(
            fake.authorizations(rpc_method),
            [Some("Bearer tok-1".to_string())],
            "{rpc_method}"
        );
    }
    let seen = fake.seen.lock().expect("lock");
    let form = &seen.token_forms[0];
    assert_eq!(form["client_id"], CLIENT_ID);
    assert_eq!(form["scope"], "read write");
    assert_eq!(form["resource"], url, "resource defaults to the server url");
    assert_eq!(
        seen.token_forms.len(),
        1,
        "one exchange for a long-lived token"
    );
}

/// A session also has an event stream to open and an end to announce, outside the usual POSTs.
#[tokio::test]
async fn session_requests_carry_the_token_too() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    // Protocol 2026-07-28 removed sessions, so the server settles on the one before it.
    let handshake = json!({ "jsonrpc": "2.0", "id": 0, "result": {
        "protocolVersion": "2025-11-25",
        "capabilities": { "tools": {} },
        "serverInfo": { "name": "fake", "version": "1" },
    }});
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(body_partial_json(json!({ "method": "initialize" })))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("mcp-session-id", "session-1")
                .set_body_json(handshake),
        )
        .with_priority(1)
        .mount(&fake.server)
        .await;
    let mcp = client(fake.url(), secret_auth(SECRET));

    mcp.initialize().await.expect("handshake succeeds");
    let stream = fake.session_request("GET").await;
    mcp.shutdown().await.expect("shutdown");
    let end = fake.session_request("DELETE").await;

    for request in [stream, end] {
        assert_eq!(request.headers["authorization"], "Bearer tok-1");
        assert_eq!(request.headers["mcp-session-id"], "session-1");
        assert_eq!(request.url.path(), "/mcp");
    }
}

#[rstest]
#[case::es256(JwtAlgorithm::Es256, Algorithm::ES256, ES256_PRIVATE, ES256_PUBLIC)]
#[case::rs256(JwtAlgorithm::Rs256, Algorithm::RS256, RS256_PRIVATE, RS256_PUBLIC)]
#[tokio::test]
async fn private_key_jwt_assertion_is_accepted(
    #[case] algorithm: JwtAlgorithm,
    #[case] verified_as: Algorithm,
    #[case] private_pem: &str,
    #[case] public_pem: &'static str,
) {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: verified_as,
            public_pem,
        },
        3600,
    )
    .await;
    let mcp = client(fake.url(), jwt_auth(algorithm, private_pem));

    mcp.initialize().await.expect("handshake succeeds");
    mcp.shutdown().await.expect("shutdown");

    let initialize_auth = fake.authorizations("initialize");
    let seen = fake.seen.lock().expect("lock");
    let form = &seen.token_forms[0];
    assert_eq!(
        form["client_assertion_type"],
        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
    );
    assert!(
        !form.contains_key("client_secret"),
        "no shared secret is sent"
    );
    assert_eq!(seen.jtis.len(), 1, "the signed assertion verified");
    assert_eq!(initialize_auth, [Some("Bearer tok-1".to_string())]);
}

#[tokio::test]
async fn short_lived_token_is_renewed_before_it_expires() {
    let lifetime_secs = 3;
    let fake = Fake::start(Verify::Secret(SECRET), lifetime_secs).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(lifetime_secs);
    mcp.initialize().await.expect("handshake succeeds");

    tokio::time::timeout_at(deadline, async {
        fake.wait_for_renewal().await;
        loop {
            mcp.call_tool("echo", json!({}))
                .await
                .expect("call succeeds");
            let auth = fake.authorizations("tools/call");
            if auth.last().and_then(Option::as_deref) == Some("Bearer tok-2") {
                assert!(tokio::time::Instant::now() < deadline);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a successful call uses the replacement before the original token expires");
    mcp.shutdown().await.expect("shutdown");

    assert!(fake.token_requests() >= 2);
}

#[tokio::test]
async fn reissued_bearer_refreshes_expiry_without_consuming_history_slots() {
    let fake = Fake::with_renewal(Verify::Secret(SECRET), 5, |_| {
        ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "tok-1",
            "token_type": "Bearer",
            "expires_in": 5,
        }))
    })
    .await;
    let (trace, dispatch) = capture_traces(tracing::Level::DEBUG);
    let _capture = tracing::dispatcher::set_default(&dispatch);
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    let mut history = DeltaRedactor::new(redactor);
    let mut output = history.push("seen tok-");

    for renewals in 1..=65 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::time::resume();
        tokio::time::timeout(WAIT, async {
            loop {
                let logs = std::fs::read_to_string(trace.path()).expect("trace output");
                assert!(!logs.contains("capacity exhausted"), "reissue refused");
                if logs.matches("oauth token renewed").count() >= renewals {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("same bearer is renewed each time");
    }
    mcp.call_tool("echo", json!({}))
        .await
        .expect("the reissued bearer is still valid past its original expiry");
    output.push_str(&history.push("1 here"));
    output.push_str(&history.finish());
    assert_eq!(output, "seen *** here");
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn startup_reclaims_slots_retired_by_prior_clients() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let redactor = Arc::new(Redactor::default());
    for _ in 0..65 {
        let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
        mcp.initialize()
            .await
            .expect("shared redactor can register the next token");
        mcp.shutdown().await.expect("shutdown");
    }
    assert_eq!(fake.token_requests(), 65);
    assert_eq!(redactor.redact("tok-65"), "***");
}

#[rstest]
#[case::unauthorized(401)]
#[case::forbidden(403)]
#[tokio::test]
async fn resource_auth_challenge_is_redacted_and_bounded(#[case] status: u16) {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let challenge = format!(
        "Bearer scope=\"{SECRET}\" error_description=\"tok-1 {}\"",
        "X".repeat(8192)
    );
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(ResponseTemplate::new(status).insert_header("www-authenticate", challenge))
        .with_priority(1)
        .mount(&fake.server)
        .await;
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "client_secret".to_string(),
        SECRET.to_string(),
    )])));
    let (trace, dispatch) = capture_traces(tracing::Level::DEBUG);
    let _capture = tracing::dispatcher::set_default(&dispatch);
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(redactor);
    let error = mcp
        .initialize()
        .await
        .expect_err("MCP resource rejected the bearer");
    let diagnostic = format!("{} {error:?}", chain(&error));
    let logged = tokio::time::timeout(
        WAIT,
        find_trace_line(&trace, |line| line.contains("worker quit")),
    )
    .await
    .expect("worker logged the failed handshake");

    for (surface, text, cap) in [("error", diagnostic, 4096), ("trace", logged, 2048)] {
        assert!(!text.contains("tok-1"), "bearer leaked in {surface}");
        assert!(!text.contains(SECRET), "static secret leaked in {surface}");
        assert!(text.len() < cap, "oversized auth challenge in {surface}");
    }
}

#[rstest]
#[case::unauthorized(401, "HTTP 401 Unauthorized")]
#[case::forbidden(403, "HTTP 403 Forbidden")]
#[tokio::test]
async fn resource_auth_denial_without_challenge_is_status_only(
    #[case] status: u16,
    #[case] expected_status: &str,
) {
    const BODY_EXCERPT: &str = "gateway denial body";
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .respond_with(move |req: &Request| {
            let auth = req.headers["authorization"]
                .to_str()
                .expect("bearer header");
            ResponseTemplate::new(status)
                .set_body_string(format!("{BODY_EXCERPT}: {auth} {}", "X".repeat(8192)))
        })
        .with_priority(1)
        .mount(&fake.server)
        .await;

    let (trace, dispatch) = capture_traces(tracing::Level::ERROR);
    let _capture = tracing::dispatcher::set_default(&dispatch);
    let mcp = client(fake.url(), secret_auth(SECRET));
    let error = mcp
        .initialize()
        .await
        .expect_err("MCP resource denied access");
    tokio::time::timeout(
        WAIT,
        find_trace_line(&trace, |line| line.contains("worker quit with fatal")),
    )
    .await
    .expect("worker logged the failed handshake");
    let logs = std::fs::read_to_string(trace.path()).expect("trace output");
    let diagnostic = format!("{} {error:?}", chain(&error));

    assert_eq!(
        (
            diagnostic.contains("tok-1"),
            diagnostic.contains(BODY_EXCERPT),
            logs.contains("tok-1"),
            logs.contains(BODY_EXCERPT),
        ),
        (false, false, false, false),
        "bearer and response body must be absent from the error and worker logs"
    );
    for (surface, text) in [("error", diagnostic), ("trace", logs)] {
        assert!(
            text.contains(expected_status),
            "missing denial status in {surface}"
        );
        assert!(
            text.len() < 2048,
            "oversized denial diagnostic in {surface}"
        );
    }
}

#[rstest]
#[case::clean("call rejected", "call rejected", "safe detail", "safe detail")]
#[case::bearer("rejected tok-1", "rejected ***", "tok-1", "***")]
#[tokio::test]
async fn oauth_protocol_error_preserves_redacted_structured_data(
    #[case] message: &str,
    #[case] expected_message: &str,
    #[case] detail: &str,
    #[case] expected_detail: &str,
) {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let padding = "diagnostic ".repeat(100);
    let rejection = json!({
        "code": -32602,
        "message": message,
        "data": { "detail": [detail, &padding] },
    });
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(|req: &Request| {
            req.body_json::<Value>().expect("JSON-RPC request")["method"] == "tools/call"
        })
        .respond_with(move |req: &Request| {
            let request: Value = req.body_json().expect("JSON-RPC request");
            ResponseTemplate::new(200).set_body_json(json!({
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": rejection,
            }))
        })
        .with_priority(1)
        .mount(&fake.server)
        .await;

    let mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    let error = mcp
        .call_tool("echo", json!({}))
        .await
        .expect_err("MCP tool rejected the call");
    mcp.shutdown().await.expect("shutdown");

    let diagnostic = format!("{} {error:?}", chain(&error));
    assert!(!diagnostic.contains("tok-1"), "bearer leaked in the error");
    let source = error.source().expect("MCP call failure source");
    let Some(rmcp::ServiceError::McpError(protocol)) = source.downcast_ref() else {
        panic!("expected a typed MCP protocol rejection");
    };
    assert_eq!(protocol.code.0, -32602);
    assert_eq!(protocol.message, expected_message);
    let expected_data = json!({ "detail": [expected_detail, padding] });
    assert!(
        protocol.data.as_ref() == Some(&expected_data),
        "protocol data changed"
    );
}

struct RenewalGate {
    registrations: AtomicUsize,
    entered: Mutex<Option<oneshot::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RenewalGate {
    type Writer = &'a Self;

    fn make_writer(&'a self) -> Self::Writer {
        self
    }
}

impl std::io::Write for &RenewalGate {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if String::from_utf8_lossy(bytes).contains("registering oauth access token")
            && self.registrations.fetch_add(1, Ordering::Relaxed) == 1
        {
            self.entered
                .lock()
                .expect("lock")
                .take()
                .expect("gate armed")
                .send(())
                .expect("test waiting");
            self.release
                .lock()
                .expect("lock")
                .recv_timeout(WAIT)
                .expect("test releases renewal");
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn startup_timeout_joins_in_flight_renewal_before_returning() {
    let fake = Fake::start(Verify::Secret(SECRET), 1).await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(|req: &Request| {
            serde_json::from_slice::<Value>(&req.body).expect("MCP request")["method"]
                == "tools/list"
        })
        .respond_with(ResponseTemplate::new(500).set_delay(Duration::from_secs(60)))
        .with_priority(1)
        .mount(&fake.server)
        .await;
    let (entered, waiting) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let dispatch = scoped_dispatch(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(RenewalGate {
                registrations: AtomicUsize::new(0),
                entered: Mutex::new(Some(entered)),
                release: Mutex::new(released),
            })
            .finish(),
    );
    let mcp = client(fake.url(), secret_auth(SECRET));
    let startup = mcp.initialize().with_subscriber(dispatch);
    tokio::pin!(startup);
    tokio::select! {
        result = &mut startup => panic!("startup finished before renewal: {result:?}"),
        result = tokio::time::timeout(WAIT, waiting) => {
            result.expect("renewal reaches registration").expect("driver is waiting");
        },
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    let early = tokio::time::timeout(Duration::from_millis(100), &mut startup).await;
    release.send(()).expect("renewal still at the gate");
    assert!(
        early.is_err(),
        "startup returned before its renewal driver exited"
    );
    let error = startup.await.expect_err("startup timed out");
    assert!(chain(&error).contains("startup_timeout_secs"));
}

#[tokio::test]
async fn pending_token_exchange_does_not_delay_mcp_calls() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal before its deadline")
        .expect("provider holds exchange open");

    let call = tokio::time::timeout(Duration::from_secs(1), mcp.call_tool("echo", json!({}))).await;
    let auth = fake.authorizations("tools/call");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );

    let reply = call
        .expect("MCP receives SSE before token exchange is released")
        .expect("the installed token is still valid");
    assert_eq!(reply.content, "ok");
    assert_eq!(auth, [Some("Bearer tok-1".to_string())]);
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn configured_mcp_timeout_applies_during_pending_token_exchange() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let mcp = client(fake.url(), secret_auth(SECRET))
        .with_call_timeout(Some(Duration::from_secs(1)))
        .expect("configure tool timeout");
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");

    let error = tokio::time::timeout(WAIT, mcp.call_tool("echo", json!({"hold": true})))
        .await
        .expect("configured timeout bounds the MCP call")
        .expect_err("tool response remains pending");
    let auth = fake.authorizations("tools/call");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );

    assert!(
        matches!(error, McpError::CallTimedOut { after_secs: 1, .. }),
        "{error}"
    );
    assert_eq!(auth, [Some("Bearer tok-1".to_string())]);
    mcp.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn transport_cannot_use_a_token_while_its_redaction_registration_is_pending() {
    let fake = Fake::start(Verify::Secret(SECRET), 20).await;
    let redactor = Arc::new(Redactor::default());
    let (trace, subscriber) = capture_traces(tracing::Level::DEBUG);
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize()
        .with_subscriber(subscriber)
        .await
        .expect("handshake succeeds");

    let registration_attempts = || {
        std::fs::read_to_string(trace.path())
            .expect("trace output")
            .matches("registering oauth access token")
            .count()
    };
    let initial_attempts = registration_attempts();
    let (ready, snapshot_held) = oneshot::channel();
    let (release, wait_for_release) = std::sync::mpsc::channel();
    let snapshot = std::thread::spawn({
        let redactor = Arc::clone(&redactor);
        move || {
            redactor.with_snapshot(|_| {
                ready.send(()).expect("snapshot reader is waiting");
                let _ = wait_for_release.recv();
            });
        }
    });
    tokio::time::timeout(WAIT, snapshot_held)
        .await
        .expect("redactor reader starts")
        .expect("snapshot acquired");
    fake.wait_for_renewal().await;
    let probes = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let registering = registration_attempts() > initial_attempts;
            mcp.call_tool("echo", json!({}))
                .await
                .expect("probe succeeds");
            let auth = fake.authorizations("tools/call");
            assert_eq!(
                auth.last().and_then(Option::as_deref),
                Some("Bearer tok-1"),
                "MCP must not send an unregistered replacement"
            );
            if registering {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    release.send(()).expect("snapshot reader is alive");
    snapshot.join().expect("snapshot reader released");
    probes.expect("a probe succeeds after renewal reaches the held registration lock");
    tokio::time::timeout(WAIT, wait_for_registered_token(&redactor, &mcp, &fake))
        .await
        .expect("registered replacement becomes available");
    mcp.shutdown().await.expect("shutdown");
}

async fn wait_for_registered_token(redactor: &Redactor, mcp: &RmcpClient, fake: &Fake) {
    while redactor.redact("tok-2") != "***" {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    loop {
        mcp.call_tool("echo", json!({}))
            .await
            .expect("call succeeds");
        if fake
            .authorizations("tools/call")
            .last()
            .and_then(Option::as_deref)
            == Some("Bearer tok-2")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn shutdown_cancels_a_pending_renewal_without_registering_its_late_reply() {
    let provider = GatedProvider::start(20).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");

    tokio::time::timeout(WAIT, mcp.shutdown())
        .await
        .expect("shutdown does not wait for the provider")
        .expect("shutdown succeeds");
    let mut finished = provider.finished;
    let closed = tokio::time::timeout(Duration::from_secs(1), &mut finished).await;
    if closed.is_err() {
        provider.release.send(()).expect("exchange still pending");
        tokio::time::timeout(WAIT, finished)
            .await
            .expect("provider finishes")
            .expect("provider task");
    }
    assert!(
        !closed
            .expect("shutdown closes the pending exchange socket")
            .expect("provider task")
    );
    assert_eq!(
        redactor.redact("tok-2"),
        "tok-2",
        "a late reply must not cause redaction registration after shutdown"
    );
}

#[tokio::test]
async fn renewal_does_not_publish_when_redaction_capacity_is_full() {
    let provider = GatedProvider::start(120).await;
    let fake =
        Fake::with_endpoint(Verify::Secret(SECRET), 20, |r| r, Some(&provider.endpoint)).await;
    let serial = AtomicUsize::new(0);
    let holders = Fake::with_renewal(Verify::Secret(SECRET), 3600, move |_| {
        let index = serial.fetch_add(1, Ordering::Relaxed);
        ResponseTemplate::new(200).set_body_json(json!({
            "access_token": format!("retained-holder-{index:06}"),
            "token_type": "Bearer",
            "expires_in": 3600,
        }))
    })
    .await;
    let (trace, subscriber) = capture_traces(tracing::Level::WARN);
    let _capture = tracing::dispatcher::set_default(&subscriber);
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));
    mcp.initialize().await.expect("handshake succeeds");
    let (live, refused) = fill_capacity(&holders, &redactor).await;

    // Trigger renewal while the installed token is still usable.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(55)).await;
    tokio::time::resume();
    tokio::time::timeout(WAIT + WAIT, provider.waiting)
        .await
        .expect("provider receives renewal")
        .expect("provider holds exchange open");
    provider.release.send(()).expect("exchange still pending");
    assert!(
        tokio::time::timeout(WAIT, provider.finished)
            .await
            .expect("provider finishes")
            .expect("provider task")
    );
    let warning = tokio::time::timeout(
        Duration::from_secs(1),
        find_trace_line(&trace, |line| {
            line.contains("renewal") && line.contains("capacity")
        }),
    )
    .await;
    mcp.call_tool("echo", json!({}))
        .await
        .expect("installed credential still works");
    assert_eq!(
        fake.authorizations("tools/call"),
        [Some("Bearer tok-1".to_string())],
        "MCP must not send the replacement when registration has failed"
    );
    assert!(
        refused,
        "active holders fill a finite registration capacity"
    );
    warning.expect("renewal reports capacity refusal before the call");
    assert_eq!(redactor.redact("tok-1 and tok-2"), "*** and tok-2");
    mcp.shutdown().await.expect("shutdown");
    for holder in live {
        holder.shutdown().await.expect("holder shuts down");
    }
}

async fn fill_capacity(holders: &Fake, redactor: &Arc<Redactor>) -> (Vec<RmcpClient>, bool) {
    let mut live = Vec::new();
    let mut refused = false;
    for _ in 0..=256 {
        let holder = client(holders.url(), secret_auth(SECRET)).with_redactor(Arc::clone(redactor));
        match holder.initialize().await {
            Ok(_) => live.push(holder),
            Err(error) => {
                assert!(chain(&error).contains("capacity"), "{error}");
                refused = true;
                break;
            },
        }
    }
    (live, refused)
}

#[rstest]
#[case::provider_error(false)]
#[case::provider_timeout(true)]
#[tokio::test]
async fn renewal_warning_does_not_leak_credentials_or_an_unbounded_provider_reply(
    #[case] timeout: bool,
) {
    let description = format!("rejected {SECRET} and tok-1 {}", "X".repeat(16_384));
    let fake = Fake::with_renewal(Verify::Secret(SECRET), 3, move |response| {
        if timeout {
            response.set_delay(Duration::from_secs(4))
        } else {
            ResponseTemplate::new(400).set_body_json(json!({
                "error": "invalid_client",
                "error_description": description,
            }))
        }
    })
    .await;
    let (trace, subscriber) = capture_traces(tracing::Level::WARN);
    let _capture = tracing::dispatcher::set_default(&subscriber);

    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "test_client_secret".to_string(),
        SECRET.to_string(),
    )])));
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(redactor);
    mcp.initialize().await.expect("handshake succeeds");
    fake.wait_for_renewal().await;
    if timeout {
        // Wiremock uses a separate clock, so its reply is still pending.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::time::resume();
    }
    let warning = tokio::time::timeout(
        Duration::from_millis(750),
        find_trace_line(&trace, |line| line.contains("renewal")),
    )
    .await
    .expect("a failed renewal emits a warning");
    mcp.shutdown().await.expect("shutdown");
    assert!(warning.contains("WARN"));
    assert!(
        !warning.contains(SECRET),
        "client secret leaked into the warning"
    );
    assert!(
        !warning.contains("tok-1"),
        "active token leaked into the warning"
    );
    assert!(
        warning.len() < 2048,
        "warning includes an unbounded provider reply"
    );
}

#[tokio::test]
async fn jwt_renewal_signs_a_fresh_assertion() {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: Algorithm::ES256,
            public_pem: ES256_PUBLIC,
        },
        3,
    )
    .await;
    let mcp = client(fake.url(), jwt_auth(JwtAlgorithm::Es256, ES256_PRIVATE));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::timeout(WAIT, async {
        while fake.seen.lock().expect("lock").jtis.len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the provider verifies a second signed assertion");
    mcp.shutdown().await.expect("shutdown");

    let seen = fake.seen.lock().expect("lock");
    assert!(
        seen.jtis.len() >= 2,
        "renewal exchanged again: {:?}",
        seen.jtis
    );
    assert_ne!(
        seen.jtis[0], seen.jtis[1],
        "a replayed jti would be rejected"
    );
}

#[tokio::test]
async fn renewal_stops_when_the_server_is_shut_down() {
    let fake = Fake::start(Verify::Secret(SECRET), 3).await;
    let mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    mcp.shutdown().await.expect("shutdown");

    let after_shutdown = fake.token_requests();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(fake.token_requests(), after_shutdown);
}

#[tokio::test]
async fn rejected_client_secret_fails_startup_without_leaking_it() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let mcp = client(fake.url(), secret_auth("wrong-secret-value"));

    let err = mcp.initialize().await.expect_err("bad credentials");

    assert_eq!(auth_failure(&err).phase, "token exchange");
    assert!(
        !chain(&err).contains("wrong-secret-value"),
        "{}",
        chain(&err)
    );
    assert!(
        fake.authorizations("initialize").is_empty(),
        "no MCP request without a token"
    );
}

#[tokio::test]
async fn unparsable_private_key_fails_startup_without_leaking_it() {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: Algorithm::ES256,
            public_pem: ES256_PUBLIC,
        },
        3600,
    )
    .await;
    let mcp = client(
        fake.url(),
        jwt_auth(JwtAlgorithm::Es256, "not-a-pem-key-material"),
    );

    let err = mcp.initialize().await.expect_err("key cannot sign");

    assert_eq!(auth_failure(&err).phase, "token exchange");
    assert!(
        !chain(&err).contains("not-a-pem-key-material"),
        "{}",
        chain(&err)
    );
}

#[tokio::test]
async fn key_of_the_wrong_type_for_the_algorithm_is_rejected() {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: Algorithm::RS256,
            public_pem: RS256_PUBLIC,
        },
        3600,
    )
    .await;
    let mcp = client(fake.url(), jwt_auth(JwtAlgorithm::Rs256, ES256_PRIVATE));

    let err = mcp
        .initialize()
        .await
        .expect_err("EC key cannot sign RS256");

    assert_eq!(auth_failure(&err).phase, "token exchange");
}

#[tokio::test]
async fn server_without_oauth_metadata_fails_in_discovery() {
    let bare = MockServer::start().await;
    let mcp = client(format!("{}/mcp", bare.uri()), secret_auth(SECRET));

    let err = mcp.initialize().await.expect_err("nothing to discover");

    assert_eq!(auth_failure(&err).phase, "discovery");
    let received = bare
        .received_requests()
        .await
        .expect("requests are recorded");
    assert!(
        received
            .iter()
            .all(|r| r.method != wiremock::http::Method::POST),
        "credentials must not go to a guessed token endpoint: {received:?}"
    );
}

#[tokio::test]
async fn auth_method_the_server_does_not_offer_fails_in_discovery() {
    let fake = Fake::start(
        Verify::Jwt {
            algorithm: Algorithm::ES256,
            public_pem: ES256_PUBLIC,
        },
        3600,
    )
    .await;
    // The server offers only private_key_jwt; the pipeline asks for a secret.
    let mcp = client(fake.url(), secret_auth(SECRET));

    let err = mcp.initialize().await.expect_err("method mismatch");

    assert_eq!(auth_failure(&err).phase, "discovery");
    assert_eq!(fake.token_requests(), 0);
}

#[tokio::test]
async fn every_issued_token_is_registered_with_the_redactor() {
    let fake = Fake::start(Verify::Secret(SECRET), 3).await;
    let redactor = Arc::new(Redactor::default());
    let mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));

    mcp.initialize().await.expect("handshake succeeds");
    assert_eq!(redactor.redact("seen tok-1 here"), "seen *** here");

    tokio::time::timeout(WAIT, async {
        while redactor.redact("tok-2") != "***" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the replacement token is registered");
    mcp.shutdown().await.expect("shutdown");
    assert_eq!(
        redactor.redact("tok-1 and tok-2"),
        "*** and ***",
        "a renewed token is registered and the old one stays covered"
    );
}
