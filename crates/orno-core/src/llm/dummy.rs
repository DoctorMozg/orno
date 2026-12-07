//! Canned `LlmTransport` for tests and offline CI — returns a
//! deterministic response without touching the network.

use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::Value;

use crate::error::LlmError;

use super::{LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, Usage};

/// Returns the same canned reply for every request, echoing the model and
/// the start of the prompt, or of the last user message when it is empty.
#[derive(Debug, Default, Clone)]
pub struct DummyTransport;

#[async_trait]
impl LlmTransport for DummyTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let prompt = if req.prompt.is_empty() {
            req.messages
                .iter()
                .rev()
                .find_map(|msg| match msg {
                    OrnoChatMessage::User { content, .. } => Some(content.as_str()),
                    _ => None,
                })
                .unwrap_or_default()
        } else {
            &req.prompt
        };
        Ok(LlmResponse {
            content: format!(
                "[dummy] model={} prompt={:?}",
                req.model,
                prompt.chars().take(40).collect::<String>()
            ),
            finish_reason: Some("stop".to_string()),
            usage: Some(Usage {
                prompt_tokens: 0,
                completion_tokens: 0,
                total_tokens: 0,
                cache_read_tokens: None,
            }),
            ..LlmResponse::default()
        })
    }
}

/// A test transport that returns a scripted sequence of `LlmResponse` values.
/// Each `complete` call pops the next entry from the queue. Returns
/// `LlmError::Rejected("no more scripted responses")` when the queue is
/// exhausted — this makes "model never stops calling tools" tests fail loudly
/// rather than hang.
pub struct ScriptedTransport {
    responses: Mutex<VecDeque<LlmResponse>>,
}

impl ScriptedTransport {
    /// Serve `responses` in order, one per `complete` call.
    #[must_use]
    pub fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
        }
    }

    /// Build a response that looks like a plain text stop.
    #[must_use]
    pub fn text_response(content: impl Into<String>) -> LlmResponse {
        LlmResponse {
            content: content.into(),
            finish_reason: Some("stop".to_string()),
            usage: Some(Usage {
                prompt_tokens: 10,
                completion_tokens: 5,
                total_tokens: 15,
                cache_read_tokens: None,
            }),
            ..LlmResponse::default()
        }
    }

    /// Build a response that carries one tool call.
    #[must_use]
    pub fn tool_call_response(
        call_id: impl Into<String>,
        fn_name: impl Into<String>,
        args: Value,
    ) -> LlmResponse {
        LlmResponse {
            finish_reason: Some("tool_calls".to_string()),
            usage: Some(Usage {
                prompt_tokens: 10,
                completion_tokens: 5,
                total_tokens: 15,
                cache_read_tokens: None,
            }),
            tool_calls: vec![OrnoChatToolCall {
                call_id: call_id.into(),
                fn_name: fn_name.into(),
                fn_arguments: args,
            }],
            ..LlmResponse::default()
        }
    }
}

#[async_trait]
impl LlmTransport for ScriptedTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.responses
            .lock()
            .expect("ScriptedTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::OrnoChatMessage;
    use serde_json::json;

    fn sample_request() -> LlmRequest {
        LlmRequest::from_prompt("openai", "gpt-5", "hello")
    }

    #[tokio::test]
    async fn scripted_returns_responses_in_order() {
        let transport = ScriptedTransport::new(vec![
            ScriptedTransport::text_response("first"),
            ScriptedTransport::tool_call_response("call_1", "bash", json!({"cmd": "ls"})),
            ScriptedTransport::text_response("third"),
        ]);

        let first = transport.complete(sample_request()).await.unwrap();
        assert_eq!(first.content, "first");
        assert!(first.tool_calls.is_empty());

        let second = transport.complete(sample_request()).await.unwrap();
        assert!(second.content.is_empty());
        assert_eq!(second.tool_calls.len(), 1);
        assert_eq!(second.tool_calls[0].call_id, "call_1");
        assert_eq!(second.tool_calls[0].fn_name, "bash");
        assert_eq!(second.tool_calls[0].fn_arguments, json!({"cmd": "ls"}));

        let third = transport.complete(sample_request()).await.unwrap();
        assert_eq!(third.content, "third");
    }

    fn dummy_request(prompt: &str) -> LlmRequest {
        let mut req = LlmRequest::from_prompt("openai", "gpt-5", prompt);
        req.messages = std::sync::Arc::new(vec![
            OrnoChatMessage::user("older"),
            OrnoChatMessage::assistant("reply"),
            OrnoChatMessage::user("hi"),
        ]);
        req
    }

    #[tokio::test]
    async fn dummy_echoes_the_last_user_message_when_the_prompt_is_empty() {
        let reply = DummyTransport.complete(dummy_request("")).await.unwrap();
        assert_eq!(reply.content, r#"[dummy] model=gpt-5 prompt="hi""#);
    }

    #[tokio::test]
    async fn dummy_echoes_a_non_empty_prompt() {
        let reply = DummyTransport
            .complete(dummy_request("hello"))
            .await
            .unwrap();
        assert_eq!(reply.content, r#"[dummy] model=gpt-5 prompt="hello""#);
    }

    #[tokio::test]
    async fn scripted_returns_error_when_exhausted() {
        let transport = ScriptedTransport::new(vec![ScriptedTransport::text_response("only one")]);

        transport.complete(sample_request()).await.unwrap();

        let err = transport.complete(sample_request()).await.unwrap_err();
        match err {
            LlmError::Rejected(msg) => assert_eq!(msg, "no more scripted responses"),
            other => panic!("expected LlmError::Rejected, got {other:?}"),
        }
    }
}
