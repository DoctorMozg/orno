//! Production `LlmTransport` wrapping the `genai` crate. Every `genai::*`
//! import lives in this module tree; the public surface returns only
//! `LlmResponse` / `LlmError`.
//!
//! Each provider key is pinned to one `AdapterKind`, so `model: "gpt-5"`
//! with `provider: anthropic` fails at the API instead of silently routing
//! to `OpenAI` on the model prefix.

mod convert;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use genai::Client;
use genai::chat::{ChatMessage, ChatOptions, ChatRequest, ChatResponse, StopReason};
use tracing::instrument;

use crate::error::LlmError;
use crate::pipeline::AgentConfig;

use super::{LlmRequest, LlmResponse, LlmTransport, OrnoChatToolCall};
pub use convert::provider_api_key_env;
use convert::{
    KNOWN_PROVIDERS, build_client, convert_usage, is_transient_genai_error, map_genai_error,
    orno_msg_to_genai, orno_tool_to_genai,
};

/// How many *additional* attempts the transport will make after the
/// initial call fails on a transient error. Each retry doubles the
/// nominal delay, starting at [`RETRY_BASE_DELAY_MS`]. The total budget
/// across all attempts is bounded so a 503-storm cannot block a node
/// for longer than its declared `timeout:` would otherwise allow.
const LLM_RETRY_MAX_ATTEMPTS: u32 = 3;
/// Nominal backoff before the first retry. Doubled per attempt:
/// 500 ms, 1 s, 2 s. Each delay `d` is jittered into `[d/2, d]` so
/// parallel nodes hitting the same 429 do not retry in lockstep; the
/// worst case stays at 3.5 s of wall-clock retry budget.
const RETRY_BASE_DELAY_MS: u64 = 500;
/// Ceiling on one `exec_chat` attempt. Reasoning models can think for
/// minutes before the first byte, so this is generous; it exists to cut
/// a connection that hangs forever, not to bound normal latency.
const LLM_REQUEST_TIMEOUT: Duration = Duration::from_mins(5);

/// Production transport: one pinned `genai` client per provider in use.
#[derive(Debug)]
pub struct GenAiTransport {
    clients: HashMap<String, Arc<Client>>,
}

impl GenAiTransport {
    /// Build a transport from the set of providers referenced by
    /// `agents`. One `genai::Client` per distinct provider. Returns a
    /// `ConfigError` for any provider name not in `KNOWN_PROVIDERS`.
    ///
    /// `secrets` is the resolved `secrets.*` namespace — values present
    /// here (typically from `--secrets-file`) are handed to genai as
    /// literal auth data, taking precedence over the provider's
    /// conventional env-var lookup. When a provider's secret is absent
    /// from the map, the client falls back to `AuthData::from_env(...)`
    /// so CI runners and replay tapes that export keys in the shell
    /// keep working unchanged.
    ///
    /// API-key presence is NOT checked here — genai itself fails with
    /// `RequiresApiKey` when the transport is invoked without either
    /// a literal secret or an env var.
    #[must_use = "transport must be stored and threaded into the engine; dropping it discards per-provider client setup"]
    pub fn from_agents(
        agents: &BTreeMap<String, AgentConfig>,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Self, LlmError> {
        let mut clients: HashMap<String, Arc<Client>> = HashMap::new();
        for cfg in agents.values() {
            if clients.contains_key(&cfg.provider) {
                continue;
            }
            let client = build_client(&cfg.provider, secrets)?;
            clients.insert(cfg.provider.clone(), Arc::new(client));
        }
        Ok(Self { clients })
    }
}

#[async_trait]
impl LlmTransport for GenAiTransport {
    #[instrument(
        skip(self, req),
        fields(
            llm.provider = %req.provider,
            llm.model = %req.model,
        ),
    )]
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let client = self.clients.get(&*req.provider).ok_or_else(|| {
            LlmError::ConfigError(format!(
                "provider `{}` was not registered at transport construction — known: {}",
                req.provider,
                KNOWN_PROVIDERS.join(", "),
            ))
        })?;

        let mut options = ChatOptions::default();
        if let Some(t) = req.temperature {
            options = options.with_temperature(f64::from(t));
        }
        if let Some(max) = req.max_tokens {
            options = options.with_max_tokens(max);
        }

        let response = exec_chat_with_retry(client, &req, &options).await?;
        chat_response_to_llm_response(response)
    }
}

/// Convert a genai reply into orno's response. The tool-call branch keys
/// off the calls themselves, not `stop_reason`: Ollama reports
/// `done_reason: "stop"` on tool-call turns too.
fn chat_response_to_llm_response(response: ChatResponse) -> Result<LlmResponse, LlmError> {
    let finish_reason = response
        .stop_reason
        .as_ref()
        .map(StopReason::raw)
        .map(str::to_string);
    let usage = convert_usage(&response.usage);

    if !response.tool_calls().is_empty() {
        // Models often explain a tool call in prose; keep it.
        let content = response.first_text().unwrap_or_default().to_string();
        let tool_calls = response
            .into_tool_calls()
            .into_iter()
            .map(|c| OrnoChatToolCall {
                call_id: c.call_id,
                fn_name: c.fn_name,
                fn_arguments: c.fn_arguments,
            })
            .collect();
        return Ok(LlmResponse {
            content,
            finish_reason,
            usage,
            tool_calls,
        });
    }

    let content = response
        .into_first_text()
        .ok_or_else(|| LlmError::ParseError("provider returned no text content".to_string()))?;

    Ok(LlmResponse {
        content,
        finish_reason,
        usage,
        tool_calls: Vec::new(),
    })
}

fn build_chat(req: &LlmRequest) -> ChatRequest {
    let mut chat = ChatRequest::new(vec![ChatMessage::user(&*req.prompt)]);
    if let Some(system) = &req.system {
        chat = chat.with_system(&**system);
    }
    for msg in req.messages.iter() {
        chat = chat.append_message(orno_msg_to_genai(msg));
    }
    if !req.tools.is_empty() {
        chat = chat.with_tools(req.tools.iter().map(orno_tool_to_genai));
    }
    chat
}

/// Drive `exec_chat` with bounded exponential backoff on transient
/// failures (HTTP 429/5xx, connect/timeout transport errors). Permanent
/// errors (auth, model-not-found, payload problems) short-circuit on
/// the first attempt — retrying a 401 only delays the inevitable and
/// burns the operator's rate-limit budget. `exec_chat` consumes its
/// `ChatRequest`, so a retry rebuilds it from `req` instead of every
/// attempt paying for a clone up front. An attempt that exceeds
/// [`LLM_REQUEST_TIMEOUT`] is not retried.
async fn exec_chat_with_retry(
    client: &Client,
    req: &LlmRequest,
    options: &ChatOptions,
) -> Result<ChatResponse, LlmError> {
    let (provider, model) = (&*req.provider, &*req.model);
    let mut attempt: u32 = 0;
    loop {
        let call = client.exec_chat(model, build_chat(req), Some(options));
        match within(LLM_REQUEST_TIMEOUT, call).await? {
            Ok(resp) => return Ok(resp),
            Err(err) => {
                let transient = is_transient_genai_error(&err);
                if attempt < LLM_RETRY_MAX_ATTEMPTS && transient {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "the low 64 random bits are the intended jitter source"
                    )]
                    let random = ulid::Ulid::new().random() as u64;
                    let delay_ms = jittered_delay_ms(
                        RETRY_BASE_DELAY_MS.saturating_mul(1u64 << attempt),
                        random,
                    );
                    tracing::warn!(
                        llm.provider = %provider,
                        llm.model = %model,
                        attempt = attempt + 1,
                        max_attempts = LLM_RETRY_MAX_ATTEMPTS,
                        delay_ms,
                        error = %err,
                        "LLM transient error; retrying after backoff",
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    attempt += 1;
                    continue;
                }
                return Err(map_genai_error(provider, model, err));
            },
        }
    }
}

/// Spread a nominal backoff `base_ms` over `[base_ms/2, base_ms]` using
/// `random` as the entropy source.
fn jittered_delay_ms(base_ms: u64, random: u64) -> u64 {
    let half = base_ms / 2;
    half + random % (half + 1)
}

/// Await `call`, turning a miss of `limit` into a transport failure.
async fn within<T>(limit: Duration, call: impl Future<Output = T>) -> Result<T, LlmError> {
    tokio::time::timeout(limit, call).await.map_err(|_| {
        tracing::warn!(timeout_secs = limit.as_secs(), "LLM request timed out");
        LlmError::Transport(Box::new(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("no response within {}s", limit.as_secs()),
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_policy() -> crate::pipeline::AgentPolicy {
        crate::pipeline::AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 0,
            max_tool_calls: 0,
            max_subagent_depth: 0,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            on_parse_error: crate::pipeline::OnParseError::Fail,
            roots: Vec::new(),
            max_message_history_bytes: None,
            on_history_overflow: crate::pipeline::OnHistoryOverflow::Truncate,
            unconfined_shell: false,
        }
    }

    #[test]
    fn unknown_provider_rejected_at_construction() {
        let mut agents = BTreeMap::new();
        agents.insert(
            "bad".to_string(),
            AgentConfig {
                model: "x".into(),
                provider: "not-a-real-provider".into(),
                system: None,
                allowed_tools: Vec::new(),
                policy: default_policy(),
            },
        );
        let err = GenAiTransport::from_agents(&agents, &BTreeMap::new())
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
            crate::events::LlmFailure::from_llm_error(
                &err,
                &crate::events::Redactor::default(),
                64
            ),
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
        );

        let response = client
            .exec_chat(
                "llama3",
                ChatRequest::new(vec![ChatMessage::user("hi")]),
                None,
            )
            .await
            .expect("native /api/chat is served");
        let out = chat_response_to_llm_response(response).expect("tool call converts");

        assert_eq!(out.tool_calls.len(), 1);
        assert_eq!(out.tool_calls[0].fn_name, "Read");
        assert_eq!(
            out.tool_calls[0].fn_arguments,
            serde_json::json!({"path": "a.txt"})
        );
        assert_eq!(out.usage.map(|u| u.total_tokens), Some(8));
        assert_eq!(out.finish_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn text_only_response_converts() {
        let out = chat_response_to_llm_response(chat_response(
            genai::chat::MessageContent::from_text("hi"),
        ))
        .expect("text reply converts");
        assert_eq!(out.content, "hi");
        assert!(out.tool_calls.is_empty());
        assert_eq!(out.finish_reason.as_deref(), Some("stop"));
    }

    #[test]
    fn empty_response_is_parse_error() {
        let err =
            chat_response_to_llm_response(chat_response(genai::chat::MessageContent::default()))
                .expect_err("no text and no tool calls is unusable");
        assert!(matches!(err, LlmError::ParseError(_)), "got {err:?}");
    }

    #[test]
    fn tool_calls_finish_reason_without_calls_or_text_is_parse_error() {
        // The branch keys off the calls, not `finish_reason`, so a
        // `tool_calls` stop with nothing to run must not pass as an empty reply.
        let mut response = chat_response(genai::chat::MessageContent::default());
        response.stop_reason = Some(StopReason::from("tool_calls".to_string()));
        let err = chat_response_to_llm_response(response)
            .expect_err("tool_calls stop with no calls and no text is unusable");
        assert!(matches!(err, LlmError::ParseError(_)), "got {err:?}");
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
}
