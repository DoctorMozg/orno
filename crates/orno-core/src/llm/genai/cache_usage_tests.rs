use super::*;
use crate::agent::loop_agent::tests::helpers;
use crate::agent::{Agent, AgentRequest, LoopAgent};
use crate::events::{Event, InMemorySink};
use crate::llm::{ScriptedTransport, Usage};
use crate::middleware::cache::ReportedUsage;
use crate::pipeline::Price;
use rstest::rstest;
use serde_json::{Value, json};
use std::io::{self, Write};
use tracing::instrument::WithSubscriber;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

type ReportedCounts = (Option<u32>, Option<u32>, Option<u32>, Option<u32>);
type LegacyCounts = (u32, u32, u32);

const PRICE: Price = Price {
    input_usd_per_mtok: 10.0,
    output_usd_per_mtok: 20.0,
    cache_read_usd_per_mtok: None,
    cache_write_usd_per_mtok: None,
    cache_write_1h_usd_per_mtok: None,
};
const STANDARD_LEGACY: Option<LegacyCounts> = Some((50, 7, 57));
const MAX_ADAPTER_TOKENS: u32 = 2_147_483_647;

fn reported_counts(usage: &ReportedUsage) -> ReportedCounts {
    (
        usage.input_tokens,
        usage.output_tokens,
        usage.cache_read_tokens,
        usage.cache_write_tokens,
    )
}

fn legacy_counts(usage: &Usage) -> LegacyCounts {
    (usage.input_tokens, usage.output_tokens, usage.total_tokens)
}

fn transport(provider: &str) -> GenAiTransport {
    let secrets = provider_api_key_env(provider)
        .map(|key| (key.to_string(), "loopback-key".to_string()))
        .into_iter()
        .collect();
    GenAiTransport::from_providers([provider], &secrets).unwrap()
}

fn request(server: &MockServer, provider: &str, model: &str) -> LlmRequest {
    let mut request = LlmRequest::from_prompt(provider, model, "hi");
    request.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some(format!("{}/v1", server.uri())),
        headers: BTreeMap::new(),
    }));
    request
}

async fn mount(server: &MockServer, route: &str, reply: ResponseTemplate, count: u64) {
    Mock::given(method("POST"))
        .and(path(route))
        .respond_with(reply)
        .expect(count)
        .mount(server)
        .await;
}

fn openai_answer(usage: Option<Value>) -> Value {
    let mut response = json!({
        "model": "gpt-5",
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "hello"},
            "finish_reason": "stop",
        }],
    });
    if let Some(usage) = usage {
        response["usage"] = usage;
    }
    response
}

fn openai_usage(details: Value) -> Value {
    let mut usage = json!({
        "prompt_tokens": 50,
        "completion_tokens": 7,
        "total_tokens": 57,
    });
    usage["prompt_tokens_details"] = details;
    usage
}

fn anthropic_usage(uncached: u32, details: Value) -> Value {
    let mut usage = json!({"input_tokens": uncached, "output_tokens": 7});
    let Value::Object(details) = details else {
        panic!("expected an object of usage fields");
    };
    usage.as_object_mut().unwrap().extend(details);
    usage
}

fn anthropic_answer(usage: Value) -> Value {
    let mut answer = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude",
        "content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn",
        "stop_sequence": null,
    });
    if !usage.is_null() {
        answer["usage"] = usage;
    }
    answer
}

fn ollama_answer(prompt: u32, read: Option<u32>) -> Value {
    let mut answer = json!({
        "model": "local", "message": {"role": "assistant", "content": "hello"},
        "done": true, "done_reason": "stop", "prompt_eval_count": prompt, "eval_count": 7,
    });
    if let Some(count) = read {
        answer["prompt_eval_cached_count"] = json!(count);
    }
    answer
}

async fn complete_openai(answer: Value) -> LlmResponse {
    complete_openai_template(ResponseTemplate::new(200).set_body_json(answer), 1)
        .await
        .unwrap()
}

async fn complete_openai_template(
    reply: ResponseTemplate,
    count: u64,
) -> Result<LlmResponse, LlmError> {
    let server = MockServer::start().await;
    mount(&server, "/v1/chat/completions", reply, count).await;
    transport("openai")
        .complete(request(&server, "openai", "gpt-5"))
        .await
}

async fn assert_usage_and_charge(
    response: LlmResponse,
    expected_reported: Option<ReportedCounts>,
    expected_legacy: Option<LegacyCounts>,
) {
    assert_eq!(
        response.reported_usage.as_ref().map(reported_counts),
        expected_reported
    );
    assert_eq!(response.usage.as_ref().map(legacy_counts), expected_legacy);
    let priced = response.usage.as_ref().map(|usage| PRICE.cost_usd(usage));
    let (prompt, output, total) = expected_legacy.unwrap_or_default();
    let expected_price = f64::from(prompt + 2 * output) / 100_000.0;
    if expected_legacy.is_some() {
        assert!((priced.unwrap() - expected_price).abs() < 1e-9);
    } else {
        assert!(priced.is_none());
    }

    // Replay this exact transport result so the production agent charges it against tight caps.
    let request = budget_request(!response.tool_calls.is_empty(), total, expected_price);
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(
        Arc::new(ScriptedTransport::new(vec![response])),
        sink.clone(),
    );
    let out = agent
        .run("run_test", "cache_usage", request)
        .await
        .result
        .expect("legacy token and cost charges fit their caps");
    assert_eq!(out.input_tokens, u64::from(prompt));
    assert_eq!(out.output_tokens, u64::from(output));
    assert_eq!(out.total_tokens, u64::from(total));
    assert!((out.total_cost_usd.unwrap() - expected_price).abs() < 1e-9);
    let recorded = sink
        .snapshot()
        .into_iter()
        .find_map(|event| match event.event {
            Event::LlmResponseReceived { cost_usd, .. } => Some(cost_usd),
            _ => None,
        });
    assert_eq!(recorded, Some(priced));
}

fn budget_request(tool_call: bool, total: u32, price: f64) -> AgentRequest {
    let mut policy = tests::default_policy();
    policy.max_total_tokens = u64::from(total.max(1));
    policy.max_cost_usd = Some(price.max(1e-9));
    if tool_call {
        policy.max_tool_calls = 1;
    }
    let mut req = helpers::request();
    req.agent_name = "cache_usage".into();
    req.initial_prompt = "hi".into();
    req.policy = policy;
    req.output_schema = tool_call.then(|| json!({"type": "object"}));
    req.price = Some(PRICE);
    req
}

#[rstest]
#[case::warm(json!({"cached_tokens": 30}), Some(30), None, STANDARD_LEGACY)]
#[case::cold(json!({"cached_tokens": 0}), Some(0), None, STANDARD_LEGACY)]
#[case::writes(json!({"cache_write_tokens": 10}), None, Some(10), STANDARD_LEGACY)]
#[case::zero_writes(json!({"cached_tokens": 30, "cache_write_tokens": 0}), Some(30), Some(0), STANDARD_LEGACY)]
#[case::canonical_write(json!({"cache_creation_tokens": 10}), None, Some(10), STANDARD_LEGACY)]
#[case::canonical_zero_write(json!({"cache_creation_tokens": 0}), None, Some(0), STANDARD_LEGACY)]
#[case::both(json!({"cached_tokens": 30, "cache_write_tokens": 10}), Some(30), Some(10), STANDARD_LEGACY)]
#[case::omitted(json!({}), None, None, STANDARD_LEGACY)]
#[case::negative(json!({"cached_tokens": -2, "cache_write_tokens": -1}), None, None, STANDARD_LEGACY)]
#[case::string(json!({"cached_tokens": "30", "cache_write_tokens": 10}), None, Some(10), None)]
#[case::fraction(json!({"cached_tokens": 30, "cache_write_tokens": 0.5}), Some(30), None, None)]
#[case::out_of_range(json!({"cached_tokens": 4_294_967_296_u64}), None, None, None)]
#[tokio::test]
async fn openai_usage_preserves_wire_detail_presence_and_legacy_billing(
    #[case] details: Value,
    #[case] read: Option<u32>,
    #[case] write: Option<u32>,
    #[case] legacy: Option<LegacyCounts>,
) {
    let response = complete_openai(openai_answer(Some(openai_usage(details)))).await;
    assert_eq!(response.content, "hello");
    assert_usage_and_charge(response, Some((Some(50), Some(7), read, write)), legacy).await;
}

#[rstest]
#[case::partial(Some(json!({"completion_tokens": 7, "total_tokens": 7})), Some((None, Some(7), None, None)), Some((0, 7, 7)))]
#[case::omitted_total(Some(json!({"prompt_tokens": 50, "completion_tokens": 7})), Some((Some(50), Some(7), None, None)), Some((50, 7, 57)))]
#[case::zero(Some(json!({"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})), Some((Some(0), Some(0), None, None)), None)]
#[case::invalid_input(Some(json!({"prompt_tokens": "50", "completion_tokens": 7, "total_tokens": 57, "prompt_tokens_details": {"cached_tokens": 30}})), Some((None, Some(7), Some(30), None)), None)]
#[case::invalid_output(Some(json!({"prompt_tokens": 50, "completion_tokens": 0.5, "total_tokens": 57, "prompt_tokens_details": {"cached_tokens": 30}})), Some((Some(50), None, Some(30), None)), None)]
#[case::absent(None, None, None)]
#[tokio::test]
async fn openai_legacy_absence_and_reported_zero_are_independent(
    #[case] usage: Option<Value>,
    #[case] reported: Option<ReportedCounts>,
    #[case] legacy: Option<LegacyCounts>,
) {
    let response = complete_openai(openai_answer(usage)).await;
    assert_usage_and_charge(response, reported, legacy).await;
}

#[rstest]
#[case::both(anthropic_usage(10, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10})), Some((Some(50), Some(7), Some(30), Some(10))), STANDARD_LEGACY)]
#[case::cold(anthropic_usage(40, json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 10})), Some((Some(50), Some(7), Some(0), Some(10))), STANDARD_LEGACY)]
#[case::warm(anthropic_usage(20, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0})), Some((Some(50), Some(7), Some(30), Some(0))), STANDARD_LEGACY)]
#[case::both_zero(anthropic_usage(50, json!({"cache_read_input_tokens": 0, "cache_creation_input_tokens": 0})), Some((Some(50), Some(7), Some(0), Some(0))), STANDARD_LEGACY)]
#[case::omitted_read(anthropic_usage(40, json!({"cache_creation_input_tokens": 10})), Some((Some(50), Some(7), None, Some(10))), STANDARD_LEGACY)]
#[case::omitted_write(anthropic_usage(20, json!({"cache_read_input_tokens": 30})), Some((Some(50), Some(7), Some(30), None)), STANDARD_LEGACY)]
#[case::omitted_details(anthropic_usage(50, json!({})), Some((Some(50), Some(7), None, None)), STANDARD_LEGACY)]
#[case::omitted_output(json!({"input_tokens": 50}), Some((Some(50), None, None, None)), Some((50, 0, 50)))]
#[case::invalid_output(json!({"input_tokens": 50, "output_tokens": "7"}), Some((Some(50), None, None, None)), Some((50, 0, 50)))]
#[case::zero_output(json!({"input_tokens": 50, "output_tokens": 0}), Some((Some(50), Some(0), None, None)), Some((50, 0, 50)))]
#[case::negative_read(anthropic_usage(40, json!({"cache_read_input_tokens": -2, "cache_creation_input_tokens": 10})), Some((None, Some(7), None, Some(10))), Some((48, 7, 55)))]
#[case::fractional_write(anthropic_usage(20, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 0.5})), Some((None, Some(7), Some(30), None)), STANDARD_LEGACY)]
#[case::string_read(anthropic_usage(40, json!({"cache_read_input_tokens": "0", "cache_creation_input_tokens": 10})), Some((None, Some(7), None, Some(10))), STANDARD_LEGACY)]
#[case::partial(json!({"output_tokens": 7}), Some((None, Some(7), None, None)), Some((0, 7, 7)))]
#[case::omitted_base_input(json!({"output_tokens": 7, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 10}), Some((None, Some(7), Some(30), Some(10))), Some((40, 7, 47)))]
#[case::absent(Value::Null, None, None)]
#[case::max_aggregate(anthropic_usage(MAX_ADAPTER_TOKENS - 47, json!({"cache_read_input_tokens": 30, "cache_creation_input_tokens": 10})), Some((Some(MAX_ADAPTER_TOKENS - 7), Some(7), Some(30), Some(10))), Some((MAX_ADAPTER_TOKENS - 7, 7, MAX_ADAPTER_TOKENS)))]
#[tokio::test]
async fn anthropic_logical_input_adds_each_cache_count_once(
    #[case] usage: Value,
    #[case] reported: Option<ReportedCounts>,
    #[case] legacy: Option<LegacyCounts>,
) {
    let server = MockServer::start().await;
    mount(
        &server,
        "/v1/messages",
        ResponseTemplate::new(200).set_body_json(anthropic_answer(usage)),
        1,
    )
    .await;
    let response = transport("anthropic")
        .complete(request(&server, "anthropic", "claude-sonnet-4-6"))
        .await
        .unwrap();
    assert_eq!(response.content, "hello");
    assert_usage_and_charge(response, reported, legacy).await;
}

#[rstest]
#[case::warm(50, Some(30), 57)]
#[case::cold(50, Some(0), 57)]
#[case::omitted(50, None, 57)]
#[case::max_aggregate(MAX_ADAPTER_TOKENS - 7, Some(30), MAX_ADAPTER_TOKENS)]
#[tokio::test]
async fn ollama_input_is_inclusive(
    #[case] prompt: u32,
    #[case] read: Option<u32>,
    #[case] total: u32,
) {
    let server = MockServer::start().await;
    mount(
        &server,
        "/api/chat",
        ResponseTemplate::new(200).set_body_json(ollama_answer(prompt, read)),
        1,
    )
    .await;
    let response = transport("ollama")
        .complete(request(&server, "ollama", "local"))
        .await
        .unwrap();
    assert_usage_and_charge(
        response,
        Some((Some(prompt), Some(7), read, None)),
        Some((prompt, 7, total)),
    )
    .await;
}

#[tokio::test]
async fn openai_tool_call_keeps_reported_usage() {
    let mut answer = openai_answer(Some(openai_usage(json!({"cached_tokens": 30}))));
    answer["choices"][0]["finish_reason"] = json!("tool_calls");
    answer["choices"][0]["message"]["tool_calls"] = json!([{
        "id": "call_1", "type": "function",
        "function": {"name": "Respond", "arguments": "{\"result\":true}"},
    }]);
    let response = complete_openai(answer).await;
    assert_eq!(response.content, "hello");
    assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(response.tool_calls.len(), 1);
    assert_eq!(response.tool_calls[0].call_id, "call_1");
    assert_eq!(response.tool_calls[0].fn_name, "Respond");
    assert_eq!(response.tool_calls[0].fn_arguments, json!({"result": true}));
    assert_usage_and_charge(
        response,
        Some((Some(50), Some(7), Some(30), None)),
        STANDARD_LEGACY,
    )
    .await;
}

#[tokio::test]
async fn old_scripted_response_json_retains_its_fields() {
    let responses = serde_json::from_str(
        r#"[{
            "content": "before cache reporting",
            "finish_reason": "tool_calls",
            "usage": {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12},
            "tool_calls": [{"call_id": "example", "fn_name": "Read", "fn_arguments": {"path": "a"}}]
        }]"#,
    )
    .unwrap();
    let response = ScriptedTransport::new(responses)
        .complete(LlmRequest::from_prompt("openai", "gpt-5", "hi"))
        .await
        .unwrap();
    assert!(response.reported_usage.is_none());
    assert_eq!(response.content, "before cache reporting");
    assert_eq!(response.finish_reason.as_deref(), Some("tool_calls"));
    assert_eq!(response.usage.as_ref().map(legacy_counts), Some((9, 3, 12)));
    assert_eq!(response.tool_calls.len(), 1);
    assert_eq!(response.tool_calls[0].call_id, "example");
    assert_eq!(response.tool_calls[0].fn_name, "Read");
    assert_eq!(response.tool_calls[0].fn_arguments, json!({"path": "a"}));
}

#[derive(Clone, Default)]
struct TraceBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for TraceBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn assert_canaries_absent(rendered: &str, canaries: &[&str], surface: &str) {
    assert!(
        canaries.iter().all(|&canary| !rendered.contains(canary)),
        "response body escaped into {surface}"
    );
}

const REJECTED_FIELD_CANARY: &str = "u6-rejected-field-canary";
const REJECTED_BODY_CANARY: &str = "u6-rejected-body-canary";
const INVALID_JSON_CANARY: &str = "u6-invalid-json-canary";
const NON_JSON_CANARY: &str = "u6-plain-text-body-canary";
const RETRY_BODY_CANARY: &str = "u6-retry-body-canary";

async fn openai_errors_with_body_canaries() -> [LlmError; 4] {
    let mut rejected = openai_answer(Some(openai_usage(json!({"cached_tokens": 0}))));
    rejected["choices"][0]["message"]["tool_calls"] = json!([REJECTED_FIELD_CANARY]);
    rejected["unrecognized"] = json!(REJECTED_BODY_CANARY);
    let rejected = complete_openai_template(ResponseTemplate::new(200).set_body_json(rejected), 1)
        .await
        .expect_err("adapter rejects the malformed tool call in the 200 response");

    let invalid_json = complete_openai_template(
        ResponseTemplate::new(200).set_body_raw(INVALID_JSON_CANARY, "application/json"),
        1,
    )
    .await
    .expect_err("the web client rejects invalid JSON in the 200 response");

    let non_json = complete_openai_template(
        ResponseTemplate::new(200).set_body_string(NON_JSON_CANARY),
        1,
    )
    .await
    .expect_err("the web client rejects a plain-text 200 response");

    let unavailable = complete_openai_template(
        ResponseTemplate::new(503).set_body_json(json!({"error": {"message": RETRY_BODY_CANARY}})),
        u64::from(RetryPolicy::default().max_attempts),
    )
    .await
    .expect_err("503 responses exhaust the retry budget");
    [rejected, invalid_json, non_json, unavailable]
}

#[tokio::test]
async fn provider_bodies_stay_out_of_trace_diagnostics_and_success_errors() {
    const SUCCESS_CANARY: &str = "u6-success-body-canary";
    const USAGE_CANARY: &str = "u6-malformed-usage-canary";
    const TRACE_MARKER: &str = "U6 trace capture is active";

    let traces = TraceBuffer::default();
    let writer = traces.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_max_level(tracing::Level::TRACE)
        .json()
        .finish();

    let (success, [rejected, invalid_json, non_json, unavailable]) = async {
        tracing::trace!("{TRACE_MARKER}");
        let mut answer = openai_answer(Some(openai_usage(json!({"cached_tokens": 0}))));
        answer["usage"]["prompt_tokens"] = json!(USAGE_CANARY);
        answer["unrecognized"] = json!(SUCCESS_CANARY);
        let success = complete_openai(answer).await;

        (success, openai_errors_with_body_canaries().await)
    }
    .with_subscriber(subscriber)
    .await;

    assert_eq!(success.content, "hello");
    assert!(matches!(rejected, LlmError::ParseError(_)), "{rejected:?}");
    // A non-2xx body is the provider's diagnosis, kept on the error (bounded)
    // for the agent loop to redact; it must still never reach tracing.
    assert!(
        matches!(&unavailable, LlmError::ApiError { status: 503, body, .. } if body.contains(RETRY_BODY_CANARY)),
        "{unavailable:?}"
    );
    let diagnostic = String::from_utf8(traces.0.lock().unwrap().clone()).unwrap();
    assert!(diagnostic.contains(TRACE_MARKER));
    let retry_warnings = diagnostic
        .lines()
        .filter(|line| {
            line.contains(r#""level":"WARN""#)
                && line.contains("LLM transient error; retrying after backoff")
        })
        .count();
    assert_eq!(
        retry_warnings,
        usize::try_from(RetryPolicy::default().max_attempts - 1).unwrap()
    );
    let canaries = [
        SUCCESS_CANARY,
        USAGE_CANARY,
        REJECTED_FIELD_CANARY,
        REJECTED_BODY_CANARY,
        INVALID_JSON_CANARY,
        NON_JSON_CANARY,
        RETRY_BODY_CANARY,
    ];
    assert_canaries_absent(&diagnostic, &canaries, "tracing");
    assert_canaries_absent(&format!("{success:?}"), &canaries, "the response value");
    for error in [rejected, invalid_json, non_json] {
        assert_canaries_absent(&format!("{error}\n{error:?}"), &canaries, "an error");
    }
    assert_usage_and_charge(success, Some((None, Some(7), Some(0), None)), None).await;
}
