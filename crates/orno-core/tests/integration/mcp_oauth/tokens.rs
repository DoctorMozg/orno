//! Tokens requested at startup and sent with every request.

use super::*;

const RS256_PRIVATE: &str = include_str!("../../fixtures/oauth/rs256.pem");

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
