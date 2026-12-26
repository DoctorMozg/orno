use super::request::{build_chat, chat_response_to_llm_response};
use super::*;
use crate::llm::{EndpointOverride, OrnoChatMessage};
use genai::chat::{ChatMessage, ChatRequest, ChatResponse, ChatRole, StopReason};

pub(super) fn default_policy() -> crate::pipeline::AgentPolicy {
    crate::pipeline::AgentPolicy {
        max_iterations: 1,
        max_total_tokens: 0,
        max_output_tokens: None,
        max_cost_usd: None,
        max_tool_calls: 0,
        max_subagent_depth: 0,
        max_tool_output_bytes: None,
        allow_mutations: false,
        allow_network: false,
        allow_context_writes: false,
        allowed_domains: Vec::new(),
        blocked_domains: Vec::new(),
        max_parse_retries: 0,
        on_tool_denied: Default::default(),
        on_unknown_tool: Default::default(),
        max_output_corrections: None,
        on_iteration_limit: Default::default(),
        roots: Vec::new(),
        search: Default::default(),
        bash_env: Default::default(),
        max_message_history_bytes: None,
        on_history_overflow: crate::pipeline::OnHistoryOverflow::Truncate,
        unconfined_shell: false,
        sandbox: None,
    }
}

#[test]
fn unknown_provider_rejected_at_construction() {
    let err = GenAiTransport::from_providers(["not-a-real-provider"], &BTreeMap::new())
        .expect_err("must reject unknown provider");
    assert!(
        matches!(err, LlmError::ConfigError(msg) if msg.contains("not-a-real-provider")),
        "expected ConfigError naming the bad provider",
    );
}

#[tokio::test]
async fn stalled_call_maps_to_transport_failure() {
    let err = within(
        Duration::from_millis(20),
        std::future::pending::<Result<(), genai::Error>>(),
    )
    .await
    .expect_err("a call that never completes must time out");

    match &err {
        LlmError::Transport(source) => {
            let io = source.downcast_ref::<std::io::Error>().expect("io error");
            assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
        },
        other => panic!("expected Transport, got {other:?}"),
    }
    assert!(matches!(
        crate::events::LlmFailure::from_llm_error(&err, &crate::events::Redactor::default(), 64),
        crate::events::LlmFailure::Transport { .. }
    ));
}

#[tokio::test]
async fn call_finishing_in_time_passes_through() {
    let out = within(Duration::from_secs(5), async { 7 }).await.unwrap();
    assert_eq!(out, 7);
}

fn chat_response(content: genai::chat::MessageContent) -> ChatResponse {
    let model_iden = genai::ModelIden::new(genai::adapter::AdapterKind::Ollama, "llama3");
    ChatResponse {
        content,
        reasoning_content: None,
        model_iden: model_iden.clone(),
        provider_model_iden: model_iden,
        stop_reason: Some(StopReason::from("stop".to_string())),
        usage: genai::chat::Usage::default(),
        captured_raw_body: None,
        response_id: None,
    }
}

fn ollama_request() -> LlmRequest {
    LlmRequest::from_prompt("ollama", "llama3", "hi")
}

#[tokio::test]
async fn ollama_native_tool_call_with_stop_reason_is_kept() {
    // Ollama reports `done_reason: "stop"` even when the turn is a tool
    // call, so the tool-call branch must key off the calls themselves.
    use genai::adapter::AdapterKind;
    use genai::resolver::{AuthData, Endpoint};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::convert::{ollama_endpoint, pinned_client};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/chat"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "model": "llama3",
            "message": {
                "role": "assistant",
                "content": "",
                "tool_calls": [{"function": {"name": "Read", "arguments": {"path": "a.txt"}}}],
            },
            "done": true,
            "done_reason": "stop",
            "prompt_eval_count": 5,
            "eval_count": 3,
        })))
        .mount(&server)
        .await;
    let client = pinned_client(
        &Endpoint::from_owned(ollama_endpoint(Some(&server.uri()))),
        &AuthData::None,
        AdapterKind::Ollama,
    )
    .unwrap();

    let response = client
        .exec_chat(
            "llama3",
            ChatRequest::new(vec![ChatMessage::user("hi")]),
            None,
        )
        .await
        .expect("native /api/chat is served");
    let out =
        chat_response_to_llm_response(response, &ollama_request()).expect("tool call converts");

    assert_eq!(out.tool_calls.len(), 1);
    assert_eq!(out.tool_calls[0].fn_name, "Read");
    assert_eq!(
        out.tool_calls[0].fn_arguments,
        serde_json::json!({"path": "a.txt"})
    );
    assert_eq!(out.usage.map(|u| u.total_tokens), Some(8));
    assert_eq!(out.finish_reason.as_deref(), Some("stop"));
}

fn openai_transport(secrets: &BTreeMap<String, String>) -> GenAiTransport {
    GenAiTransport::from_providers(["openai"], secrets).unwrap()
}

#[tokio::test]
async fn base_url_and_headers_reach_the_proxy_without_a_vendor_key() {
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("authorization", "Bearer proxy-key"))
        .and(header("x-tenant", "acme"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "model": "gpt-5",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "via proxy"},
                "finish_reason": "stop",
            }],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
        })))
        .expect(1)
        .mount(&server)
        .await;
    let transport = openai_transport(&BTreeMap::new());
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    // Lowercase on purpose: it must replace genai's `Authorization`, not sit beside it.
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::from([
            ("authorization".to_string(), "Bearer proxy-key".to_string()),
            ("x-tenant".to_string(), "acme".to_string()),
        ]),
    }));

    let out = transport.complete(req).await.expect("proxy answers");

    assert_eq!(out.content, "via proxy");
    let seen = server.received_requests().await.unwrap();
    assert_eq!(seen[0].headers.get_all("authorization").iter().count(), 1);
}

#[tokio::test]
async fn headers_without_base_url_use_the_default_client() {
    // No `base_url`, so the request would go to the real provider; the
    // failure to reach a key-less default endpoint must not be a
    // config error about a missing client.
    let transport = openai_transport(&BTreeMap::new());
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: None,
        headers: BTreeMap::new(),
    }));

    assert!(transport.client_for(&req).is_ok());
}

#[test]
fn same_base_url_shares_one_client() {
    let transport = openai_transport(&BTreeMap::new());
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some("https://proxy.example/v1".into()),
        headers: BTreeMap::new(),
    }));

    let first = transport.client_for(&req).unwrap();
    let second = transport.client_for(&req).unwrap();

    assert!(Arc::ptr_eq(&first, &second));
    assert!(!Arc::ptr_eq(&first, &transport.clients["openai"]));
}

#[tokio::test]
async fn base_url_for_an_unregistered_provider_is_refused_without_a_request() {
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let transport = GenAiTransport::from_providers(["anthropic"], &BTreeMap::new()).unwrap();
    let default_err = transport
        .complete(LlmRequest::from_prompt("openai", "gpt-5", "hi"))
        .await
        .expect_err("openai was not registered");
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", "hi");
    req.retry = RetryPolicy {
        max_attempts: 1,
        ..RetryPolicy::default()
    };
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));

    let err = transport
        .complete(req)
        .await
        .expect_err("a base_url does not register a provider");

    match (&err, &default_err) {
        (LlmError::ConfigError(msg), LlmError::ConfigError(default_msg)) => {
            assert_eq!(msg, default_msg);
            assert!(msg.contains("`openai` was not registered"), "{msg}");
        },
        other => panic!("expected the default path's ConfigError, got {other:?}"),
    }
    let seen = server.received_requests().await.expect("recording is on");
    assert!(seen.is_empty(), "the mock was called: {seen:?}");
}

#[test]
fn transport_debug_does_not_print_secrets() {
    let secrets = BTreeMap::from([("OPENAI_API_KEY".to_string(), "sk-debug-leak".to_string())]);
    let transport = openai_transport(&secrets);
    assert!(!format!("{transport:?}").contains("sk-debug-leak"));
}

#[test]
fn text_only_response_converts() {
    let out = chat_response_to_llm_response(
        chat_response(genai::chat::MessageContent::from_text("hi")),
        &ollama_request(),
    )
    .expect("text reply converts");
    assert_eq!(out.content, "hi");
    assert!(out.tool_calls.is_empty());
    assert_eq!(out.finish_reason.as_deref(), Some("stop"));
}

#[test]
fn empty_response_reaches_the_loop_with_its_usage() {
    let mut response = chat_response(genai::chat::MessageContent::default());
    response.usage.prompt_tokens = Some(40);
    response.usage.completion_tokens = Some(900);
    response.stop_reason = Some(StopReason::from("length".to_string()));

    let out =
        chat_response_to_llm_response(response, &ollama_request()).expect("empty reply converts");

    assert!(out.content.is_empty());
    assert!(out.tool_calls.is_empty());
    assert_eq!(out.finish_reason.as_deref(), Some("length"));
    assert_eq!(out.usage.map(|u| u.output_tokens), Some(900));
}

#[test]
fn tool_calls_finish_reason_without_calls_is_an_empty_reply() {
    // The branch keys off the calls, not `finish_reason`, so a
    // `tool_calls` stop with nothing to run must not invent a call.
    let mut response = chat_response(genai::chat::MessageContent::default());
    response.stop_reason = Some(StopReason::from("tool_calls".to_string()));
    let out =
        chat_response_to_llm_response(response, &ollama_request()).expect("empty reply converts");
    assert!(out.content.is_empty());
    assert!(out.tool_calls.is_empty());
}

#[rstest::rstest]
#[case::zero_random_hits_floor(500, 0, 250, 250)]
#[case::max_offset_hits_ceiling(500, 250, 500, 500)]
#[case::huge_random_wraps_into_band(500, u64::MAX, 250, 500)]
#[case::zero_base(0, 7, 0, 0)]
fn jittered_delay_stays_in_half_open_band(
    #[case] base_ms: u64,
    #[case] random: u64,
    #[case] lo: u64,
    #[case] hi: u64,
) {
    let delay = jittered_delay_ms(base_ms, random);
    assert!(
        (lo..=hi).contains(&delay),
        "delay {delay} outside [{lo}, {hi}]"
    );
}

fn chat_turns(prompt: &str, messages: Vec<OrnoChatMessage>) -> Vec<(ChatRole, String)> {
    let mut req = LlmRequest::from_prompt("openai", "gpt-5", prompt);
    req.messages = Arc::new(messages);
    build_chat(&req)
        .messages
        .iter()
        .map(|m| {
            let text = m.content.first_text().unwrap_or_default().to_string();
            (m.role.clone(), text)
        })
        .collect()
}

#[test]
fn build_chat_skips_the_leading_user_message_for_an_empty_prompt() {
    let turns = chat_turns(
        "",
        vec![OrnoChatMessage::user("a"), OrnoChatMessage::assistant("b")],
    );
    assert_eq!(
        turns,
        [
            (ChatRole::User, "a".to_string()),
            (ChatRole::Assistant, "b".to_string())
        ],
    );
}

#[test]
fn build_chat_opens_with_a_non_empty_prompt() {
    let turns = chat_turns("hello", vec![OrnoChatMessage::assistant("b")]);
    assert_eq!(
        turns,
        [
            (ChatRole::User, "hello".to_string()),
            (ChatRole::Assistant, "b".to_string())
        ],
    );
}
