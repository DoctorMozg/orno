//! `OAuth` client credentials for http MCP servers, end to end through
//! `RmcpClient`: a fake identity provider and a fake streamable-HTTP MCP
//! endpoint share one loopback wiremock server.
#![cfg(feature = "mcp-auth")]

use std::collections::BTreeMap;
use std::error::Error as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use orno_core::events::Redactor;
use orno_core::mcp::{McpClient, RmcpClient};
use orno_core::pipeline::schema::{DeclaredEffect, JwtAlgorithm, McpAuthConfig, McpHttpConfig};
use orno_core::{McpAuthFailure, McpError};
use rstest::rstest;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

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
        let server = MockServer::start().await;
        let seen = Arc::new(Mutex::new(Observed::default()));
        let base = server.uri();

        let metadata = json!({
            "issuer": base,
            "authorization_endpoint": format!("{base}/authorize"),
            "token_endpoint": format!("{base}/token"),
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
                token_response(req, &verify, &issuer, expires_in, &observed)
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
    observed: &Mutex<Observed>,
) -> ResponseTemplate {
    let fields = form(req);
    let mut seen = observed.lock().expect("lock");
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
    ResponseTemplate::new(200)
        .set_body_json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn client(url: String, auth: McpAuthConfig) -> RmcpClient {
    let cfg = McpHttpConfig {
        url,
        auth: Some(auth),
        headers: BTreeMap::new(),
        call_timeout_secs: None,
        startup_timeout_secs: Some(10),
        effect: DeclaredEffect::default(),
    };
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
    let mut mcp = client(url.clone(), secret_auth(SECRET));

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
    let mut mcp = client(fake.url(), jwt_auth(algorithm, private_pem));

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
    let fake = Fake::start(Verify::Secret(SECRET), 3).await;
    let mut mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");

    // Renewal runs at 40% of the 3s lifetime.
    tokio::time::sleep(Duration::from_secs(2)).await;
    mcp.call_tool("echo", json!({}))
        .await
        .expect("call succeeds");
    mcp.shutdown().await.expect("shutdown");

    let call = fake.authorizations("tools/call");
    assert_ne!(
        call,
        [Some("Bearer tok-1".to_string())],
        "token was renewed"
    );
    assert!(fake.token_requests() >= 2);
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
    let mut mcp = client(fake.url(), jwt_auth(JwtAlgorithm::Es256, ES256_PRIVATE));
    mcp.initialize().await.expect("handshake succeeds");
    tokio::time::sleep(Duration::from_secs(2)).await;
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
    let mut mcp = client(fake.url(), secret_auth(SECRET));
    mcp.initialize().await.expect("handshake succeeds");
    mcp.shutdown().await.expect("shutdown");

    let after_shutdown = fake.token_requests();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(fake.token_requests(), after_shutdown);
}

#[tokio::test]
async fn rejected_client_secret_fails_startup_without_leaking_it() {
    let fake = Fake::start(Verify::Secret(SECRET), 3600).await;
    let mut mcp = client(fake.url(), secret_auth("wrong-secret-value"));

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
    let mut mcp = client(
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
    let mut mcp = client(fake.url(), jwt_auth(JwtAlgorithm::Rs256, ES256_PRIVATE));

    let err = mcp
        .initialize()
        .await
        .expect_err("EC key cannot sign RS256");

    assert_eq!(auth_failure(&err).phase, "token exchange");
}

#[tokio::test]
async fn server_without_oauth_metadata_fails_in_discovery() {
    let bare = MockServer::start().await;
    let mut mcp = client(format!("{}/mcp", bare.uri()), secret_auth(SECRET));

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
    let mut mcp = client(fake.url(), secret_auth(SECRET));

    let err = mcp.initialize().await.expect_err("method mismatch");

    assert_eq!(auth_failure(&err).phase, "discovery");
    assert_eq!(fake.token_requests(), 0);
}

#[tokio::test]
async fn every_issued_token_is_registered_with_the_redactor() {
    let fake = Fake::start(Verify::Secret(SECRET), 3).await;
    let redactor = Arc::new(Redactor::default());
    let mut mcp = client(fake.url(), secret_auth(SECRET)).with_redactor(Arc::clone(&redactor));

    mcp.initialize().await.expect("handshake succeeds");
    assert_eq!(redactor.redact("seen tok-1 here"), "seen *** here");

    tokio::time::sleep(Duration::from_secs(2)).await;
    mcp.shutdown().await.expect("shutdown");
    assert_eq!(
        redactor.redact("tok-1 and tok-2"),
        "*** and ***",
        "a renewed token is registered and the old one stays covered"
    );
}
