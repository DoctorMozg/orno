//! Arguments and defaults of the tool.

use super::*;

#[tokio::test]
async fn missing_url_arg_returns_invalid_args() {
    let handler = WebFetchHandler::default();
    let err = handler
        .invoke(ToolInvocation::for_test("call-1"), json!({}))
        .await
        .unwrap_err();
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "WebFetch");
            assert!(message.contains("url"), "unexpected message: {message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[tokio::test]
async fn non_string_url_returns_invalid_args() {
    let handler = WebFetchHandler::default();
    let err = handler
        .invoke(ToolInvocation::for_test("call-1"), json!({ "url": 42 }))
        .await
        .unwrap_err();
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "WebFetch");
            assert!(message.contains("url"), "unexpected message: {message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[test]
fn schema_contains_expected_fields() {
    let schema = WebFetchHandler::default().schema();

    assert_eq!(
        schema["type"].as_str(),
        Some("object"),
        "schema root must be an object: {schema}"
    );

    let properties = schema["properties"]
        .as_object()
        .expect("schema must expose a properties object");
    assert!(
        properties.contains_key("url"),
        "properties missing url: {schema}"
    );
    assert!(
        properties.contains_key("timeout_secs"),
        "properties missing timeout_secs: {schema}"
    );

    let required: Vec<&str> = schema["required"]
        .as_array()
        .expect("schema must expose a required array")
        .iter()
        .map(|v| v.as_str().expect("required entries are strings"))
        .collect();
    assert!(
        required.contains(&"url"),
        "`url` must be required: {required:?}"
    );
    assert!(
        !required.contains(&"timeout_secs"),
        "timeout_secs must be optional: {required:?}"
    );
}

#[test]
fn default_timeout_used_when_unset() {
    let args: WebFetchArgs = serde_json::from_value(json!({ "url": "https://example.com" }))
        .expect("WebFetchArgs must accept a body without timeout_secs");
    assert_eq!(args.url, "https://example.com");
    assert!(
        args.timeout_secs.is_none(),
        "timeout_secs must default to None when omitted"
    );
}

#[test]
fn new_with_custom_default_timeout_is_retained() {
    let handler = WebFetchHandler::new(Some(Duration::from_secs(7)));
    assert_eq!(handler.default_timeout, Duration::from_secs(7));
}

#[test]
fn new_with_none_falls_back_to_30_seconds() {
    let handler = WebFetchHandler::new(None);
    assert_eq!(
        handler.default_timeout,
        Duration::from_secs(DEFAULT_TIMEOUT_SECS)
    );
}

#[tokio::test]
async fn invalid_url_returns_invocation_error() {
    let handler = WebFetchHandler::default();
    let err = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "url": "not-a-url" }),
        )
        .await
        .unwrap_err();
    match err {
        ToolError::Invocation { name, .. } => assert_eq!(name, "WebFetch"),
        other => panic!("expected Invocation, got {other:?}"),
    }
}

#[rstest]
#[case::zero(0)]
#[case::above_max(601)]
#[case::u64_max(u64::MAX)]
#[tokio::test]
async fn timeout_secs_out_of_range_is_invalid_args(#[case] timeout_secs: u64) {
    // Port 9 on loopback refuses fast, so a missing range check fails
    // with a transport error rather than hanging.
    let err = loopback_handler()
        .invoke(
            ToolInvocation::for_test("call-timeout"),
            json!({ "url": "http://x.test:9/", "timeout_secs": timeout_secs }),
        )
        .await
        .expect_err("out-of-range timeout must be rejected");
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "WebFetch");
            assert!(message.contains("between 1 and 600"), "got: {message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[rstest]
#[case::min(1)]
#[case::max(600)]
#[tokio::test]
async fn timeout_secs_bounds_are_accepted(#[case] timeout_secs: u64) {
    let err = WebFetchHandler::default()
        .invoke(
            ToolInvocation::for_test("call-timeout"),
            json!({ "url": "not-a-url", "timeout_secs": timeout_secs }),
        )
        .await
        .expect_err("a malformed URL still fails");
    assert!(
        matches!(err, ToolError::Invocation { .. }),
        "a boundary timeout must pass validation and fail on the URL, got {err:?}",
    );
}
