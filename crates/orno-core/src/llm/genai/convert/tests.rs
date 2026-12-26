use std::collections::BTreeMap;

use genai::ModelIden;
use genai::adapter::AdapterKind;
use genai::chat::{ChatMessage, ContentPart};
use genai::resolver::{AuthData, Endpoint};
use serde_json::json;

use super::client::{override_target, provider_target, resolve_auth, warn_if_ollama_remote};
use super::errors::{MAX_API_ERR_BODY_BYTES, missing_api_key, status_to_error};
use super::messages::reasoning_format;
use super::*;
use crate::error::LlmError;
use crate::llm::{OrnoChatMessage, OrnoChatTool, RawBlock, ReasoningPart};

#[test]
fn resolve_auth_prefers_cli_secret_over_env_lookup() {
    // Secrets-file ergonomics: a `--secrets-file` value reaches
    // genai as a literal `AuthData::Key`, not as a deferred env
    // lookup. Without this, the adapter's request-time
    // `std::env::var` call would still fail even though the user
    // handed orno the credential explicitly.
    let mut secrets = BTreeMap::new();
    secrets.insert("OPENROUTER_API_KEY".into(), "cli-resolved-value".into());

    match resolve_auth("OPENROUTER_API_KEY", &secrets) {
        AuthData::Key(value) => assert_eq!(value, "cli-resolved-value"),
        other => panic!("expected AuthData::Key, got {other:?}"),
    }
}

#[test]
fn resolve_auth_falls_back_to_env_when_secret_absent() {
    // The env path stays reachable so CI runners that `export` the
    // key in the shell — and replay tapes that don't thread secrets
    // through at all — keep working without a CLI flag.
    let secrets = BTreeMap::new();
    match resolve_auth("OPENROUTER_API_KEY", &secrets) {
        AuthData::FromEnv(name) => assert_eq!(name, "OPENROUTER_API_KEY"),
        other => panic!("expected AuthData::FromEnv, got {other:?}"),
    }
}

#[test]
fn provider_target_uses_cli_secret_else_env() {
    // A `--secrets-file` value must reach genai as a literal key; only an
    // absent secret may defer to the request-time env lookup.
    let secrets = BTreeMap::from([("OPENROUTER_API_KEY".to_string(), "cli-val".to_string())]);
    let (endpoint, auth, adapter) =
        provider_target("openrouter", &secrets, None, true).expect("openrouter is known");
    assert_eq!(endpoint.base_url(), "https://openrouter.ai/api/v1/");
    assert_eq!(adapter, AdapterKind::OpenAI);
    match auth {
        AuthData::Key(value) => assert_eq!(value, "cli-val"),
        other => panic!("expected AuthData::Key, got {other:?}"),
    }

    let (_, auth, _) =
        provider_target("openrouter", &BTreeMap::new(), None, true).expect("openrouter is known");
    match auth {
        AuthData::FromEnv(name) => assert_eq!(name, "OPENROUTER_API_KEY"),
        other => panic!("expected AuthData::FromEnv, got {other:?}"),
    }
}

#[rstest::rstest]
#[case::unset(None, "http://localhost:11434/")]
#[case::empty(Some(""), "http://localhost:11434/")]
#[case::blank_quoted(Some(" \"\" "), "http://localhost:11434/")]
#[case::bare_host(Some("ollama.internal:11434"), "http://ollama.internal:11434/")]
#[case::bare_host_no_port(Some("ollama.internal"), "http://ollama.internal:11434/")]
#[case::bare_host_path(Some("gpu-box/v1"), "http://gpu-box:11434/")]
#[case::bare_ipv6(Some("[::1]"), "http://[::1]:11434/")]
#[case::bare_ipv6_port(Some("[::1]:9000"), "http://[::1]:9000/")]
#[case::unbracketed_ipv6(Some("fd00::5"), "http://[fd00::5]:11434/")]
#[case::http_no_port_is_80(Some("http://ollama.local"), "http://ollama.local/")]
#[case::https_kept(Some("https://ollama.example.com"), "https://ollama.example.com/")]
#[case::v1_stripped(Some("http://ollama.local:11434/v1"), "http://ollama.local:11434/")]
#[case::v1_slash_stripped(Some("http://ollama.local:11434/v1/"), "http://ollama.local:11434/")]
#[case::extra_slashes(Some("http://ollama.local:11434///"), "http://ollama.local:11434/")]
#[case::path_kept(
    Some("https://gw.example.com/ollama/v1"),
    "https://gw.example.com/ollama/"
)]
fn ollama_endpoint_normalizes(#[case] host: Option<&str>, #[case] expected: &str) {
    // The native Ollama adapter appends `api/chat` to the base URL, so a
    // `/v1/` suffix would route to the OpenAI-compat path and 404.
    assert_eq!(ollama_endpoint(host), expected);
}

#[test]
fn remote_ollama_warning_omits_the_unchecked_destination() {
    use crate::test_support::trace_capture::{
        TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
    };
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buf = install_global_capture();

    warn_if_ollama_remote(&ollama_endpoint(Some(
        "http://user:s3cret@gpu.example:11434",
    )));

    let logs = capture_drain(&buf);
    assert!(
        logs.contains("OLLAMA_HOST points to a non-loopback address"),
        "{logs}"
    );
    assert!(
        !logs.contains("gpu.example") && !logs.contains("s3cret") && !logs.contains("user:"),
        "{logs}"
    );
}

#[test]
fn build_client_ollama_succeeds_with_default_and_explicit_host() {
    assert!(build_client("ollama", &BTreeMap::new(), true, None).is_ok());
    assert!(
        build_client(
            "ollama",
            &BTreeMap::new(),
            true,
            Some("http://127.0.0.1:11434")
        )
        .is_ok()
    );
}

fn assert_status_maps_to_typed_error(status: u16, err: &LlmError) {
    match (status, err) {
        (401, LlmError::AuthFailed { provider }) | (429, LlmError::RateLimited { provider }) => {
            assert_eq!(provider, "openai");
        },
        (404, LlmError::ModelNotFound { model, .. }) => assert_eq!(model, "gpt-5"),
        (
            500,
            LlmError::ApiError {
                status: 500, body, ..
            },
        ) => assert_eq!(body, "boom"),
        _ => panic!("HTTP {status} mapped to {err:?}"),
    }
}

#[rstest::rstest]
#[case::unauthorized(reqwest::StatusCode::UNAUTHORIZED, "bad key")]
#[case::not_found(reqwest::StatusCode::NOT_FOUND, "model not found")]
#[case::rate_limited(reqwest::StatusCode::TOO_MANY_REQUESTS, "slow down")]
#[case::server_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR, "boom")]
fn web_model_call_status_maps_to_typed_error(
    #[case] status: reqwest::StatusCode,
    #[case] body: &str,
) {
    // genai reports non-2xx responses as `WebModelCall`, not `HttpError`.
    let err = genai::Error::WebModelCall {
        model_iden: ModelIden::new(AdapterKind::OpenAI, "gpt-5"),
        webc_error: genai::webc::Error::ResponseFailedStatus {
            status,
            body: body.to_string(),
            headers: Box::default(),
        },
    };
    let mapped = map_genai_error("openai", "gpt-5", err);
    assert_status_maps_to_typed_error(status.as_u16(), &mapped);
}

#[rstest::rstest]
#[case::unauthorized(401, "bad key")]
#[case::not_found(404, "model not found")]
#[case::rate_limited(429, "slow down")]
#[case::server_error(500, "boom")]
#[tokio::test]
async fn openai_http_errors_map_through_real_client(#[case] status: u16, #[case] body: &str) {
    use genai::chat::ChatRequest;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(status).set_body_string(body))
        .mount(&server)
        .await;
    let client = pinned_client(
        &Endpoint::from_owned(format!("{}/v1/", server.uri())),
        &AuthData::from_single("k"),
        AdapterKind::OpenAI,
    )
    .unwrap();

    let err = client
        .exec_chat(
            "gpt-5",
            ChatRequest::new(vec![ChatMessage::user("hi")]),
            None,
        )
        .await
        .expect_err("mock server answers with an error status");
    assert_status_maps_to_typed_error(status, &map_genai_error("openai", "gpt-5", err));
}

#[test]
fn status_401_maps_to_auth_failed() {
    match status_to_error("openai", "gpt-5", 401, "bad key") {
        LlmError::AuthFailed { provider } => assert_eq!(provider, "openai"),
        other => panic!("expected AuthFailed, got {other:?}"),
    }
}

#[test]
fn status_403_maps_to_auth_failed() {
    assert!(matches!(
        status_to_error("x", "m", 403, ""),
        LlmError::AuthFailed { .. }
    ));
}

#[test]
fn status_404_with_model_body_maps_to_model_not_found() {
    let body =
        r#"{"type":"error","error":{"type":"not_found_error","message":"model: claude-9001"}}"#;
    match status_to_error("anthropic", "claude-9001", 404, body) {
        LlmError::ModelNotFound { provider, model } => {
            assert_eq!(provider, "anthropic");
            assert_eq!(model, "claude-9001");
        },
        other => panic!("expected ModelNotFound, got {other:?}"),
    }
}

#[test]
fn status_404_without_model_body_is_an_api_error() {
    // A wrong `OLLAMA_HOST` answers 404 from some unrelated server.
    match status_to_error("ollama", "llama3", 404, "404 page not found") {
        LlmError::ApiError { status, body, .. } => {
            assert_eq!(status, 404);
            assert_eq!(body, "404 page not found");
        },
        other => panic!("expected ApiError, got {other:?}"),
    }
}

fn api_error_body(body: &str) -> String {
    match status_to_error("x", "m", 500, body) {
        LlmError::ApiError { body, .. } => body,
        other => panic!("expected ApiError, got {other:?}"),
    }
}

#[test]
fn api_error_body_keeps_a_bounded_head_with_a_marker() {
    let body = format!("{}{}", "a".repeat(MAX_API_ERR_BODY_BYTES), "b".repeat(100));
    assert_eq!(
        api_error_body(&body),
        format!(
            "{}…[100 bytes truncated]",
            "a".repeat(MAX_API_ERR_BODY_BYTES)
        ),
    );
}

#[test]
fn api_error_body_cuts_on_a_char_boundary() {
    // 'é' is two bytes, so byte 512 falls inside the last kept character.
    let body = format!(
        "{}é{}",
        "a".repeat(MAX_API_ERR_BODY_BYTES - 1),
        "z".repeat(10)
    );
    assert_eq!(
        api_error_body(&body),
        format!(
            "{}…[12 bytes truncated]",
            "a".repeat(MAX_API_ERR_BODY_BYTES - 1)
        ),
    );
}

#[test]
fn missing_api_key_names_the_env_var() {
    let msg = missing_api_key("anthropic", None).to_string();
    assert!(msg.contains("ANTHROPIC_API_KEY"), "{msg}");
    let msg = missing_api_key("custom", Some("MY_KEY")).to_string();
    assert!(msg.contains("MY_KEY"), "{msg}");
}

#[test]
fn status_429_maps_to_rate_limited() {
    assert!(matches!(
        status_to_error("x", "m", 429, ""),
        LlmError::RateLimited { .. }
    ));
}

#[test]
fn status_503_falls_through_to_api_error() {
    match status_to_error("x", "m", 503, "upstream boom") {
        LlmError::ApiError {
            provider,
            status,
            body,
        } => {
            assert_eq!(provider, "x");
            assert_eq!(status, 503);
            assert_eq!(body, "upstream boom");
        },
        other => panic!("expected ApiError, got {other:?}"),
    }
}

#[test]
fn convert_usage_handles_none_and_negative() {
    let u = genai::chat::Usage {
        prompt_tokens: Some(10),
        completion_tokens: None,
        total_tokens: Some(-1),
        prompt_tokens_details: None,
        completion_tokens_details: None,
    };
    let out = convert_usage(&u).expect("non-zero prompt_tokens must yield Some");
    assert_eq!(out.input_tokens, 10);
    assert_eq!(out.output_tokens, 0);
    assert_eq!(
        out.total_tokens, 10,
        "a negative total falls back to the split"
    );
}

#[rstest::rstest]
#[case::missing_total(Some(100), Some(25), None, 125)]
#[case::total_below_split(Some(100), Some(25), Some(50), 125)]
#[case::total_above_split(Some(100), Some(25), Some(130), 130)]
#[case::split_near_u32_max(Some(i32::MAX), Some(i32::MAX), None, u32::MAX - 1)]
fn convert_usage_total_is_at_least_the_split(
    #[case] prompt: Option<i32>,
    #[case] completion: Option<i32>,
    #[case] total: Option<i32>,
    #[case] expected: u32,
) {
    let u = genai::chat::Usage {
        prompt_tokens: prompt,
        completion_tokens: completion,
        total_tokens: total,
        prompt_tokens_details: None,
        completion_tokens_details: None,
    };
    assert_eq!(convert_usage(&u).unwrap().total_tokens, expected);
}

#[test]
fn convert_usage_carries_cached_prompt_tokens() {
    let u = genai::chat::Usage {
        prompt_tokens: Some(100),
        completion_tokens: Some(5),
        total_tokens: Some(105),
        prompt_tokens_details: Some(genai::chat::PromptTokensDetails {
            cached_tokens: Some(80),
            ..Default::default()
        }),
        completion_tokens_details: None,
    };
    assert_eq!(convert_usage(&u).unwrap().cache_read_tokens, Some(80));
}

#[rstest::rstest]
#[case::both_ttls(Some(50), Some((Some(10), Some(40))), (Some(50), Some(40)))]
#[case::five_minute_only(Some(50), Some((Some(50), None)), (Some(50), None))]
#[case::no_ttl_split(Some(50), None, (Some(50), None))]
#[case::no_writes(None, None, (None, None))]
#[case::zero_writes(Some(0), Some((None, Some(0))), (None, None))]
fn cache_write_counts_come_from_prompt_tokens_details(
    #[case] creation: Option<i32>,
    #[case] split: Option<(Option<i32>, Option<i32>)>,
    #[case] expected: (Option<u32>, Option<u32>),
) {
    let u = genai::chat::Usage {
        prompt_tokens: Some(100),
        completion_tokens: Some(5),
        total_tokens: Some(105),
        prompt_tokens_details: Some(genai::chat::PromptTokensDetails {
            cached_tokens: Some(30),
            cache_creation_tokens: creation,
            cache_creation_details: split.map(|(five_minute, one_hour)| {
                genai::chat::CacheCreationDetails {
                    ephemeral_5m_tokens: five_minute,
                    ephemeral_1h_tokens: one_hour,
                }
            }),
            ..Default::default()
        }),
        completion_tokens_details: None,
    };
    let usage = convert_usage(&u).unwrap();
    assert_eq!(
        (
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.cache_write_1h_tokens
        ),
        (Some(30), expected.0, expected.1)
    );
    assert_eq!(usage.input_tokens, 100);
}

#[test]
fn convert_usage_returns_none_when_provider_reports_no_counts() {
    // genai's zero-as-None normalization plus a provider that never
    // populates totals would surface as 0/0/0 here. Returning `None`
    // is what the loop agent's degraded-enforcement branch depends
    // on — without it, the budget enforcer would silently bump
    // `total_tokens` by zero on every iteration and the warn that
    // tells the operator "your provider returned no usage" would
    // never fire.
    let u = genai::chat::Usage {
        prompt_tokens: None,
        completion_tokens: None,
        total_tokens: None,
        prompt_tokens_details: None,
        completion_tokens_details: None,
    };
    assert!(convert_usage(&u).is_none());
}

#[test]
fn test_orno_msg_user_converts_to_genai() {
    let msg = OrnoChatMessage::user("hi there");
    let genai_msg = orno_msg_to_genai(&msg, "openai", false);
    assert_eq!(genai_msg.role, genai::chat::ChatRole::User);
}

// Stock OpenAI never returns `reasoning_details`, even for a turn whose raw blocks it tagged.
#[test]
fn stock_openai_gets_no_reasoning_details() {
    let details_sent = |raw: Vec<RawBlock>| {
        let msg = OrnoChatMessage::Assistant {
            content: "plain".into(),
            reasoning: vec![ReasoningPart::Block {
                data: json!({"type": "reasoning.encrypted", "data": "gAAAAB", "index": 0}),
            }],
            raw,
        };
        let genai_msg = orno_msg_to_genai(&msg, "openai", false);
        genai_msg
            .content
            .parts()
            .iter()
            .filter(|part| matches!(part, ContentPart::Custom(c) if reasoning_format(&c.data).is_some()))
            .count()
    };
    let tagged = RawBlock {
        provider: "openai".into(),
        model: "gpt-5".into(),
        data: json!({"type": "web_search_call", "id": "ws_1"}),
    };
    assert_eq!(details_sent(Vec::new()), 0);
    assert_eq!(details_sent(vec![tagged]), 0);
}

#[test]
fn test_orno_tool_converts_to_genai() {
    let tool = OrnoChatTool {
        name: "get_weather".to_string(),
        description: "Looks up the current weather".to_string(),
        schema: serde_json::json!({"type": "object"}),
    };
    let genai_tool = orno_tool_to_genai(&tool);
    assert_eq!(genai_tool.name.as_str(), "get_weather");
    assert_eq!(
        genai_tool.description.as_deref(),
        Some("Looks up the current weather"),
    );
}

fn endpoint_of(provider: &str, base_url: &str, env_key: Option<&str>) -> (String, AuthData) {
    let lookup = |_: &str| env_key.map(str::to_string);
    let (endpoint, auth, _) = override_target(provider, base_url, &BTreeMap::new(), true, lookup)
        .expect("known provider");
    (endpoint.base_url().to_string(), auth)
}

#[rstest::rstest]
#[case::bare("openai", "https://proxy.example/v1", "https://proxy.example/v1/")]
#[case::trailing_slash("openrouter", "https://proxy.example/v1/", "https://proxy.example/v1/")]
#[case::many_slashes(
    "anthropic",
    "https://proxy.example/v1///",
    "https://proxy.example/v1/"
)]
#[case::ollama_keeps_native_root("ollama", "http://localhost:9000", "http://localhost:9000/")]
#[case::ollama_strips_openai_prefix("ollama", "http://localhost:9000/v1", "http://localhost:9000/")]
fn base_url_is_normalized_for_genai_route_joining(
    #[case] provider: &str,
    #[case] base_url: &str,
    #[case] expected: &str,
) {
    assert_eq!(endpoint_of(provider, base_url, None).0, expected);
}

#[test]
fn base_url_replaces_ollama_host_env() {
    let host = Some("remote-box:11434");
    let default = provider_target("ollama", &BTreeMap::new(), host, true)
        .unwrap()
        .0;
    assert_eq!(default.base_url(), "http://remote-box:11434/");

    assert_eq!(
        endpoint_of("ollama", "http://localhost:9000", None).0,
        "http://localhost:9000/"
    );
}

#[test]
fn vendor_key_is_optional_when_base_url_is_set() {
    match endpoint_of("openai", "https://proxy.example", None).1 {
        AuthData::Key(key) => assert!(key.is_empty(), "no key anywhere falls back to empty"),
        other => panic!("expected AuthData::Key, got {other:?}"),
    }
    match endpoint_of("openai", "https://proxy.example", Some("sk-env")).1 {
        AuthData::Key(key) => assert_eq!(key, "sk-env"),
        other => panic!("expected AuthData::Key, got {other:?}"),
    }
}

#[test]
fn declared_secret_beats_env_for_an_overridden_endpoint() {
    let secrets = BTreeMap::from([("OPENAI_API_KEY".to_string(), "sk-secret".to_string())]);
    let (_, auth, _) = override_target("openai", "https://p.example", &secrets, true, |_| {
        Some("sk-env".to_string())
    })
    .unwrap();
    match auth {
        AuthData::Key(key) => assert_eq!(key, "sk-secret"),
        other => panic!("expected AuthData::Key, got {other:?}"),
    }
}

#[test]
fn override_for_unknown_provider_is_a_config_error() {
    let err = override_target("nope", "https://p.example", &BTreeMap::new(), true, |_| {
        None
    })
    .expect_err("unknown provider");
    assert!(matches!(err, LlmError::ConfigError(msg) if msg.contains("nope")));
}

#[rstest::rstest]
#[case::openai_lowercase("openai", "authorization", "Authorization")]
#[case::openrouter_upper("openrouter", "AUTHORIZATION", "Authorization")]
#[case::anthropic_mixed("anthropic", "X-Api-Key", "x-api-key")]
#[case::unrelated_header_untouched("openai", "x-api-key", "x-api-key")]
#[case::ollama_untouched("ollama", "authorization", "authorization")]
fn auth_header_is_renamed_so_it_replaces_the_key_header(
    #[case] provider: &str,
    #[case] given: &str,
    #[case] sent: &str,
) {
    let headers = BTreeMap::from([(given.to_string(), "v".to_string())]);
    assert_eq!(
        request_headers(provider, &headers),
        vec![(sent.to_string(), "v".to_string())]
    );
}

#[test]
fn error_mapping_covers_non_sse_http_and_redacted_variants() {
    use reqwest::StatusCode;
    use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};

    let redactor =
        crate::events::Redactor::new(&BTreeMap::from([("S".into(), "secret-val".into())]));

    // HttpError with x-should-retry: false is non-transient; retry-after parses float & date & rejects garbage.
    let mut forbid = HeaderMap::new();
    forbid.insert("x-should-retry", HeaderValue::from_static("FALSE"));
    forbid.insert(RETRY_AFTER, HeaderValue::from_static("not-a-date"));
    let http_err = genai::Error::HttpError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        canonical_reason: String::new(),
        body: "secret-val down".into(),
        headers: Box::new(forbid),
    };
    assert!(!is_transient_genai_error(&http_err));
    assert!(retry_after(&http_err).is_none());

    let mapped = map_genai_error_redacted("openai", "m", http_err, &redactor);
    assert!(matches!(mapped, LlmError::ApiError { status: 503, body, .. } if body == "*** down"));

    // StreamResponseNotSse: 200 drops body, 429 spend-limit is non-transient, 503 is transient.
    let ok_not_sse = genai::Error::StreamResponseNotSse {
        status: StatusCode::OK,
        content_type: "text/html secret-val".into(),
        body: "<html>secret-val</html>".into(),
    };
    assert!(!is_transient_genai_error(&ok_not_sse));
    let mapped_ok = map_genai_error_redacted("openai", "m", ok_not_sse, &redactor);
    assert!(
        matches!(mapped_ok, LlmError::Transport(e) if e.to_string().contains("***") && !e.to_string().contains("html>"))
    );

    let spend_429 = genai::Error::StreamResponseNotSse {
        status: StatusCode::TOO_MANY_REQUESTS,
        content_type: "application/json".into(),
        body: r#"{"error":{"error_code":"enforced_spend_limit_reached"}}"#.into(),
    };
    assert!(!is_transient_genai_error(&spend_429));

    let cut_503 = genai::Error::StreamResponseNotSse {
        status: StatusCode::SERVICE_UNAVAILABLE,
        content_type: "text/plain".into(),
        body: "err secret-val\n[truncated]".into(),
    };
    assert!(is_transient_genai_error(&cut_503));
    let mapped_cut = map_genai_error_redacted("openai", "m", cut_503, &redactor);
    assert!(
        matches!(mapped_cut, LlmError::ApiError { status: 503, body, .. } if !body.contains("secret-val"))
    );

    // Missing API key hint for unknown provider falls back to generic guidance.
    assert!(matches!(
        missing_api_key("custom-unknown", None),
        LlmError::ConfigError(msg) if msg.contains("provide credentials for it")
    ));

    // SerdeJson and NoChatResponse map to ParseError.
    let json_err = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
    assert!(matches!(
        map_genai_error("openai", "m", genai::Error::SerdeJson(json_err)),
        LlmError::ParseError(_)
    ));
}
