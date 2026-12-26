//! Credentials and providers that fail at startup.

use super::*;

fn auth_failure(err: &McpError) -> &McpAuthFailure {
    err.source()
        .and_then(|s| s.downcast_ref::<McpAuthFailure>())
        .unwrap_or_else(|| panic!("expected McpAuthFailure source, got: {}", chain(err)))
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
