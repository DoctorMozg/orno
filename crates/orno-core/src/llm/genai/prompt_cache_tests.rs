use super::request::with_prompt_cache;
use super::*;
use crate::llm::{EndpointOverride, OrnoChatTool};
use crate::middleware::cache::{CacheTtl, PromptCacheSettings};
use genai::chat::ChatOptions;
use rstest::rstest;
use serde_json::{Value, json};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn answer(provider: &str) -> Value {
    if provider == "anthropic" {
        json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
            "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 5, "output_tokens": 2},
        })
    } else {
        json!({
            "model": "m",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7},
        })
    }
}

fn request(provider: &str, model: &str, cache: Option<PromptCacheSettings>) -> LlmRequest {
    let mut req = LlmRequest::from_prompt(provider, model, "hi");
    req.prompt_cache = cache;
    req
}

fn tool(name: &str) -> OrnoChatTool {
    OrnoChatTool {
        name: name.to_string(),
        description: format!("{name} a file"),
        schema: json!({"type": "object", "properties": {"path": {"type": "string"}}}),
    }
}

fn agent_request(
    provider: &str,
    model: &str,
    cache: Option<PromptCacheSettings>,
    system: Option<&str>,
    tools: &[&str],
) -> LlmRequest {
    let mut req = request(provider, model, cache);
    req.system = system.map(Arc::from);
    req.tools = Arc::new(tools.iter().copied().map(tool).collect());
    req
}

fn has_cache_control(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            map.contains_key("cache_control") || map.values().any(has_cache_control)
        },
        Value::Array(items) => items.iter().any(has_cache_control),
        _ => false,
    }
}

async fn sent_body(mut req: LlmRequest) -> Value {
    let provider = req.provider.clone();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(answer(&provider)))
        .expect(1)
        .mount(&server)
        .await;
    let secrets = provider_api_key_env(&provider)
        .map(|key| (key.to_string(), "loopback-key".to_string()))
        .into_iter()
        .collect();
    let transport = GenAiTransport::from_providers([&*provider], &secrets).unwrap();
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));
    transport.complete(req).await.expect("mock answers");
    let seen = server.received_requests().await.unwrap();
    serde_json::from_slice(&seen[0].body).unwrap()
}

const ON: Option<PromptCacheSettings> = Some(PromptCacheSettings { ttl: None });
const HOUR: Option<PromptCacheSettings> = Some(PromptCacheSettings {
    ttl: Some(CacheTtl::OneHour),
});

#[rstest]
#[case::anthropic("anthropic", "claude-sonnet-4-6", ON, Some(json!({"type": "ephemeral"})))]
#[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4.6", HOUR, Some(json!({"type": "ephemeral", "ttl": "1h"})))]
#[case::openrouter_alias("openrouter", "~anthropic/claude-sonnet-latest", ON, Some(json!({"type": "ephemeral"})))]
#[case::openrouter_automatic("openrouter", "openai/gpt-5", ON, None)]
#[case::openai_automatic("openai", "gpt-5", ON, None)]
#[case::off("anthropic", "claude-sonnet-4-6", None, None)]
#[tokio::test]
async fn cache_control_is_sent_only_where_caching_is_opt_in(
    #[case] provider: &str,
    #[case] model: &str,
    #[case] cache: Option<PromptCacheSettings>,
    #[case] expected: Option<Value>,
) {
    let body = sent_body(request(provider, model, cache)).await;
    assert_eq!(body.get("cache_control"), expected.as_ref(), "{body}");
}

const FIVE_MINUTES: Option<PromptCacheSettings> = Some(PromptCacheSettings {
    ttl: Some(CacheTtl::FiveMinutes),
});

// Anthropic prefixes are cumulative (tools, then system); the tool breakpoint keeps a
// shorter prefix reusable when the system prompt differs.
#[rstest]
#[case::default_ttl(ON, json!({"type": "ephemeral"}))]
#[case::one_hour(HOUR, json!({"type": "ephemeral", "ttl": "1h"}))]
#[case::five_minutes(FIVE_MINUTES, json!({"type": "ephemeral", "ttl": "5m"}))]
#[tokio::test]
async fn anthropic_marks_the_system_prompt_and_the_last_tool(
    #[case] cache: Option<PromptCacheSettings>,
    #[case] expected: Value,
) {
    let req = agent_request(
        "anthropic",
        "claude-sonnet-4-6",
        cache,
        Some("be brief"),
        &["Read", "Edit"],
    );

    let body = sent_body(req).await;

    assert_eq!(body["system"][0]["text"], "be brief", "{body}");
    assert_eq!(
        body["system"][0].get("cache_control"),
        Some(&expected),
        "{body}"
    );
    assert_eq!(body["tools"][1]["name"], "Edit", "{body}");
    assert_eq!(
        body["tools"][1].get("cache_control"),
        Some(&expected),
        "{body}"
    );
    assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
    assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
}

#[tokio::test]
async fn anthropic_with_an_empty_system_prompt_marks_only_the_last_tool() {
    let req = agent_request(
        "anthropic",
        "claude-sonnet-4-6",
        ON,
        Some(""),
        &["Read", "Edit"],
    );

    let body = sent_body(req).await;

    let expected = json!({"type": "ephemeral"});
    assert_eq!(body["system"], "", "{body}");
    assert!(!has_cache_control(&body["system"]), "{body}");
    assert_eq!(
        body["tools"][1].get("cache_control"),
        Some(&expected),
        "{body}"
    );
    assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
    assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
}

#[tokio::test]
async fn anthropic_without_a_system_prompt_marks_only_the_last_tool() {
    let req = agent_request(
        "anthropic",
        "claude-sonnet-4-6",
        ON,
        None,
        &["Read", "Edit"],
    );

    let body = sent_body(req).await;

    let expected = json!({"type": "ephemeral"});
    assert!(body.get("system").is_none(), "{body}");
    assert_eq!(
        body["tools"][1].get("cache_control"),
        Some(&expected),
        "{body}"
    );
    assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
    assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
}

#[tokio::test]
async fn anthropic_without_tools_marks_only_the_system_prompt() {
    let req = agent_request("anthropic", "claude-sonnet-4-6", ON, Some("be brief"), &[]);

    let body = sent_body(req).await;

    let expected = json!({"type": "ephemeral"});
    assert_eq!(body["system"][0]["text"], "be brief", "{body}");
    assert_eq!(
        body["system"][0].get("cache_control"),
        Some(&expected),
        "{body}"
    );
    assert!(body.get("tools").is_none(), "{body}");
    assert_eq!(body.get("cache_control"), Some(&expected), "{body}");
}

#[tokio::test]
async fn openrouter_claude_keeps_only_the_top_level_breakpoint() {
    let req = agent_request(
        "openrouter",
        "anthropic/claude-sonnet-4.6",
        ON,
        Some("be brief"),
        &["Read", "Edit"],
    );

    let mut body = sent_body(req).await;

    let top_level = body.as_object_mut().unwrap().remove("cache_control");
    assert_eq!(top_level, Some(json!({"type": "ephemeral"})), "{body}");
    assert!(!has_cache_control(&body), "{body}");
    assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
    assert!(
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "system"),
        "{body}"
    );
}

#[tokio::test]
async fn caching_off_sends_no_breakpoints_and_a_plain_system_string() {
    let req = agent_request(
        "anthropic",
        "claude-sonnet-4-6",
        None,
        Some("be brief"),
        &["Read", "Edit"],
    );

    let body = sent_body(req).await;

    assert!(!has_cache_control(&body), "{body}");
    assert_eq!(body["system"], "be brief", "{body}");
    assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
}

#[test]
fn cache_control_joins_an_existing_extra_body() {
    let mut req = LlmRequest::from_prompt("openrouter", "anthropic/claude-opus-4.6", "hi");
    req.prompt_cache = ON;
    let options = ChatOptions::default().with_extra_body(json!({"reasoning_effort": "high"}));

    let body = with_prompt_cache(&req, options, true).extra_body.unwrap();

    assert_eq!(
        body,
        json!({"reasoning_effort": "high", "cache_control": {"type": "ephemeral"}})
    );
}

mod without_top_level_marker {
    use super::*;
    use crate::llm::GenAiTransportOptions;

    async fn sent_body_without_marker(mut req: LlmRequest) -> Value {
        let provider = req.provider.clone();
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(answer(&provider)))
            .expect(1)
            .mount(&server)
            .await;
        let secrets = provider_api_key_env(&provider)
            .map(|key| (key.to_string(), "loopback-key".to_string()))
            .into_iter()
            .collect();
        let options = GenAiTransportOptions {
            top_level_cache_marker: false,
            ..GenAiTransportOptions::default()
        };
        let transport =
            GenAiTransport::from_providers_with_options([&*provider], &secrets, options).unwrap();
        req.endpoint = Some(Arc::new(EndpointOverride {
            base_url: Some(format!("{}/v1", server.uri())),
            headers: BTreeMap::new(),
        }));
        transport.complete(req).await.expect("mock answers");
        let seen = server.received_requests().await.unwrap();
        serde_json::from_slice(&seen[0].body).unwrap()
    }

    #[tokio::test]
    async fn top_level_cache_marker_off_keeps_the_anthropic_explicit_breakpoints() {
        let req = agent_request(
            "anthropic",
            "claude-sonnet-4-6",
            HOUR,
            Some("be brief"),
            &["Read", "Edit"],
        );

        let body = sent_body_without_marker(req).await;

        let expected = json!({"type": "ephemeral", "ttl": "1h"});
        assert_eq!(
            body["system"][0].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert_eq!(
            body["tools"][1].get("cache_control"),
            Some(&expected),
            "{body}"
        );
        assert!(body["tools"][0].get("cache_control").is_none(), "{body}");
        assert!(body.get("cache_control").is_none(), "{body}");
    }

    #[rstest]
    #[case::openrouter_claude("openrouter", "anthropic/claude-sonnet-4.6")]
    #[case::openrouter_alias("openrouter", "~anthropic/claude-sonnet-latest")]
    #[tokio::test]
    async fn top_level_cache_marker_off_sends_openrouter_claude_no_cache_control(
        #[case] provider: &str,
        #[case] model: &str,
    ) {
        let req = agent_request(provider, model, ON, Some("be brief"), &["Read", "Edit"]);

        let body = sent_body_without_marker(req).await;

        assert!(!has_cache_control(&body), "{body}");
        assert_eq!(body["tools"].as_array().map(Vec::len), Some(2), "{body}");
    }

    #[test]
    fn transport_options_default_keeps_both_behaviors_on() {
        let options = GenAiTransportOptions::default();
        assert!(options.env_key_fallback);
        assert!(options.top_level_cache_marker);
    }
}
