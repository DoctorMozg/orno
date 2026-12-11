//! Canned `LlmTransport` implementations for tests and offline CI.
//! An optional loopback gate lets a test hold scripted stream completion.

use std::collections::VecDeque;
use std::io::Read as _;
use std::net::{SocketAddr, TcpStream};
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use crate::error::LlmError;

use super::{
    LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, OrnoChatToolCall, StreamDelta,
    StreamObserver, Usage,
};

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
                input_tokens: 0,
                output_tokens: 0,
                total_tokens: 0,
                ..Default::default()
            }),
            ..LlmResponse::default()
        })
    }
}

/// Loopback address a streamed answer waits on after its first delta.
const STREAM_GATE_ENV: &str = "ORNO_TEST_SCRIPTED_STREAM_GATE";

/// Bounds the gate's connect and read so a lost test cannot hang the worker.
const STREAM_GATE_WAIT: Duration = Duration::from_secs(10);

/// Lets a test see a delta while the scripted answer is still open.
struct StreamGate(TcpStream);

impl StreamGate {
    /// Connect to the gate named by [`STREAM_GATE_ENV`], when set.
    async fn from_env() -> Result<Option<Self>, LlmError> {
        let Ok(raw) = std::env::var(STREAM_GATE_ENV) else {
            return Ok(None);
        };
        let addr: SocketAddr = raw.parse().map_err(|err| {
            LlmError::ConfigError(format!(
                "{STREAM_GATE_ENV} `{raw}` is not a socket address: {err}"
            ))
        })?;
        if !addr.ip().is_loopback() {
            return Err(LlmError::ConfigError(format!(
                "{STREAM_GATE_ENV} `{addr}` is not a loopback address"
            )));
        }
        let stream = blocking(move || {
            let stream = TcpStream::connect_timeout(&addr, STREAM_GATE_WAIT)?;
            stream.set_read_timeout(Some(STREAM_GATE_WAIT))?;
            Ok(stream)
        })
        .await?;
        tracing::debug!(gate = %addr, "scripted stream connected to its gate");
        Ok(Some(Self(stream)))
    }

    /// Wait for the test to write one byte.
    async fn wait(self) -> Result<(), LlmError> {
        let mut stream = self.0;
        blocking(move || stream.read_exact(&mut [0u8; 1])).await
    }
}

/// Run blocking socket work off the async executor.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T, LlmError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| LlmError::Transport(Box::new(err)))?
        .map_err(|err| LlmError::Transport(Box::new(err)))
}

/// A test transport that returns a scripted sequence of `LlmResponse` values.
/// Each call pops the next entry from the queue. Returns
/// `LlmError::Rejected("no more scripted responses")` when the queue is
/// exhausted — this makes "model never stops calling tools" tests fail loudly
/// rather than hang.
pub struct ScriptedTransport {
    responses: Mutex<VecDeque<LlmResponse>>,
}

impl ScriptedTransport {
    /// Serve `responses` in order, one per call.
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
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                ..Default::default()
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
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                ..Default::default()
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

    /// Gives integration tests deltas like a streaming provider sends them. With
    /// `ORNO_TEST_SCRIPTED_STREAM_GATE` set, the answer holds after its first delta.
    async fn stream(
        &self,
        req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        let mut response = self.complete(req).await?;
        let content = &response.content;
        let bounds = content
            .char_indices()
            .skip(3)
            .step_by(3)
            .map(|(at, _)| at)
            .chain(std::iter::once(content.len()));
        let mut start = 0;
        for end in bounds.filter(|&end| end > 0) {
            // Connect before the first delta, so the test's accept succeeds once it sees it.
            let gate = if start == 0 {
                StreamGate::from_env().await?
            } else {
                None
            };
            observer.on_delta(&StreamDelta::Text {
                text: content[start..end].to_owned(),
            });
            if let Some(gate) = gate {
                gate.wait().await?;
            }
            start = end;
        }
        response.raw_blocks.clear();
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::stream::tests::RecordingObserver;
    use crate::llm::{OrnoChatMessage, RawBlock, ReasoningPart};
    use rstest::rstest;
    use serde_json::json;

    fn sample_request() -> LlmRequest {
        LlmRequest::from_prompt("openai", "gpt-5", "hello")
    }

    #[rstest]
    #[case("1234567", &["123", "456", "7"])]
    #[case("aé世🍎x", &["aé世", "🍎x"])]
    #[case("", &[])]
    #[tokio::test]
    async fn scripted_stream_emits_character_chunks_and_drops_raw_blocks(
        #[case] content: &str,
        #[case] chunks: &[&str],
    ) {
        let reasoning = vec![ReasoningPart::Signature {
            signature: "sig".into(),
        }];
        let mut response = ScriptedTransport::text_response(content);
        response.raw_blocks.push(RawBlock {
            provider: "openai".into(),
            model: "gpt-5".into(),
            data: json!({"type": "other_block"}),
        });
        response.reasoning.clone_from(&reasoning);
        let transport = ScriptedTransport::new(vec![response]);
        let observer = RecordingObserver::default();

        let reply = transport.stream(sample_request(), &observer).await.unwrap();

        assert_eq!(observer.texts(), chunks);
        assert_eq!(observer.texts().concat(), reply.content);
        assert_eq!(reply.reasoning, reasoning);
        assert!(reply.raw_blocks.is_empty());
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
