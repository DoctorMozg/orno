use std::sync::Arc;

use async_trait::async_trait;
use rstest::rstest;
use serde_json::json;

use crate::error::{AgentError, LlmError};
use crate::llm::{
    DestinationPolicy, Effort, EffortResolution, LlmRequest, LlmResponse, LlmTransport,
    OrnoChatMessage, OrnoChatTool, OrnoChatToolCall,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::budget::wire_input_bytes;
use crate::middleware::privacy::{BlockReason, Disposition};

fn blocking(pattern: &str) -> DestinationPolicy {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [
            {"id": "route_fixture", "kind": "regex", "pattern": pattern, "action": "redact"}
        ]}
    }))
    .unwrap();
    DestinationPolicy::from_middleware(Arc::new(config.resolve(None)))
}

fn blocked_reason(result: Result<(), AgentError>) -> Disposition {
    match result {
        Err(AgentError::PrivacyBlocked { decision }) => decision.disposition,
        other => panic!("expected PrivacyBlocked, got {other:?}"),
    }
}

#[test]
fn unrestricted_policy_allows_unprepared_probes() {
    assert!(DestinationPolicy::unrestricted().allows_unprepared_probe());
    assert!(DestinationPolicy::default().allows_unprepared_probe());
    assert!(
        DestinationPolicy::from_middleware(Arc::new(ResolvedMiddleware::default()))
            .allows_unprepared_probe()
    );
}

#[test]
fn pii_policy_forbids_unprepared_probes() {
    assert!(!blocking("never-matching-fixture").allows_unprepared_probe());
}

#[rstest]
#[case::https("https://api.example/v1")]
#[case::http_with_port_and_query("http://127.0.0.1:8080/v1?api-version=2024-06-01")]
fn well_formed_destination_passes(#[case] url: &str) {
    DestinationPolicy::unrestricted()
        .check_destination(url)
        .expect("a well-formed http(s) destination");
    blocking("blocked\\.example")
        .check_destination(url)
        .expect("the policy does not match this host");
}

#[rstest]
#[case::ftp("ftp://api.example/v1")]
#[case::file("file:///etc/passwd")]
#[case::userinfo("https://user:pw@api.example/v1")]
#[case::user_only("https://user@api.example/v1")]
#[case::missing_host("http://")]
#[case::not_a_url("not a url")]
fn malformed_destination_is_refused(#[case] url: &str) {
    assert_eq!(
        blocked_reason(DestinationPolicy::unrestricted().check_destination(url)),
        Disposition::Blocked(BlockReason::Malformed),
        "{url}"
    );
}

#[test]
fn host_blocked_by_the_privacy_policy_is_refused() {
    let result = blocking("blocked\\.example").check_destination("https://blocked.example/v1");

    assert_eq!(
        blocked_reason(result),
        Disposition::Blocked(BlockReason::Identity)
    );
}

/// An embedder's transport that overrides only `complete`.
struct CustomTransport;

#[async_trait]
impl LlmTransport for CustomTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Ok(LlmResponse::text(format!("{} says hi", req.provider)))
    }
}

fn rich_request(provider: &str) -> LlmRequest {
    let mut request =
        LlmRequest::from_prompt(provider, "house-model", "Task").with_tools(vec![OrnoChatTool {
            name: "Read".into(),
            description: "read a file".into(),
            schema: json!({"type": "object"}),
        }]);
    request.system = Some(Arc::from("System"));
    request.messages = Arc::new(vec![
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "c1".into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "a"}),
            }],
            Vec::new(),
        ),
        OrnoChatMessage::tool_result("c1", "contents"),
    ]);
    request
}

#[rstest]
#[case::custom("mycorp")]
#[case::anthropic_name("anthropic")]
fn custom_transport_estimate_defaults_to_the_generic_wire_estimate(#[case] provider: &str) {
    let request = rich_request(provider);

    assert_eq!(
        CustomTransport.estimate_input_bytes(&request),
        wire_input_bytes(&request)
    );
}

#[tokio::test]
async fn custom_transport_defaults_serve_a_pii_policy() {
    let policy = blocking("never-matching-fixture");
    let mut request = rich_request("mycorp");
    request.effort = Some(Effort::High);

    let resolution = CustomTransport.resolve_effort(&request, &policy).await;
    let reply = CustomTransport
        .prepare_protected(request, &policy)
        .await
        .expect("an in-process transport has no destination")
        .await
        .expect("the completion runs");

    assert_eq!(
        resolution,
        Some(EffortResolution {
            requested: Effort::High,
            resolved: None,
        })
    );
    assert_eq!(reply.content, "mycorp says hi");
}
