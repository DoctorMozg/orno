//! Cache breakpoints without a top-level marker.

use super::*;
use crate::llm::GenAiTransportOptions;

#[tokio::test]
async fn stream_without_top_level_cache_marker_keeps_the_explicit_breakpoints() {
    let server = MockServer::start().await;
    mount_stream(&server, hello_stream(), 1).await;
    let secrets = BTreeMap::from([("ANTHROPIC_API_KEY".to_string(), "loopback-key".to_string())]);
    let options = GenAiTransportOptions {
        top_level_cache_marker: false,
        ..GenAiTransportOptions::default()
    };
    let transport =
        GenAiTransport::from_providers_with_options(["anthropic"], &secrets, options).unwrap();
    let mut req = request(&server);
    cached_agent(&mut req);

    transport
        .stream(req, &RecordingObserver::default())
        .await
        .expect("the mock streams a full message");

    let body = body_without_stream(&completion_request(&server).await);
    let expected = json!({"type": "ephemeral"});
    assert_eq!(
        body.pointer("/system/0/cache_control"),
        Some(&expected),
        "{body}"
    );
    assert_eq!(
        body.pointer("/tools/1/cache_control"),
        Some(&expected),
        "{body}"
    );
    assert!(body.get("cache_control").is_none(), "{body}");
}
