//! `OAuth` client credentials for http MCP servers, end to end through
//! `RmcpClient`: a fake identity provider and a fake streamable-HTTP MCP
//! endpoint run on loopback.
#![cfg(feature = "mcp-auth")]

mod denials;
mod renewal;
#[path = "../../src/test_support/scoped_dispatch.rs"]
mod scoped_dispatch;
mod startup_failures;
mod tokens;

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
const ES256_PRIVATE: &str = include_str!("../fixtures/oauth/es256.pem");
const ES256_PUBLIC: &str = include_str!("../fixtures/oauth/es256.pub.pem");

const RS256_PUBLIC: &str = include_str!("../fixtures/oauth/rs256.pub.pem");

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
