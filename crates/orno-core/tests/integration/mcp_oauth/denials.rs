//! Requests the MCP server refuses.

use super::*;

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
