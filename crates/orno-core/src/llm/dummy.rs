//! Canned `LlmTransport` implementations for tests and offline CI.
//! An optional loopback gate lets a test hold scripted stream completion.

use std::collections::VecDeque;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;

use crate::error::LlmError;
use crate::llm::{
    LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, ReasoningPart, StreamDelta,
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

/// Bounds the gate's connect and read so a lost test cannot hang the worker.
const STREAM_GATE_WAIT: Duration = Duration::from_secs(10);

/// Lets a test see a delta while the scripted answer is still open.
struct StreamGate(TcpStream);

impl StreamGate {
    async fn connect(address: &str) -> Result<Self, LlmError> {
        let addr: SocketAddr = address.parse().map_err(|err| {
            LlmError::ConfigError(format!(
                "scripted stream gate is not a socket address: {err}"
            ))
        })?;
        if !addr.ip().is_loopback() {
            return Err(LlmError::ConfigError(format!(
                "scripted stream gate `{addr}` is not a loopback address"
            )));
        }
        let stream = blocking(move || {
            let stream = TcpStream::connect_timeout(&addr, STREAM_GATE_WAIT)?;
            stream.set_read_timeout(Some(STREAM_GATE_WAIT))?;
            Ok(stream)
        })
        .await?;
        tracing::debug!(gate = %addr, "scripted stream connected to its gate");
        Ok(Self(stream))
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
    stream_gate: Option<String>,
    request_sink: Option<PathBuf>,
}

impl ScriptedTransport {
    /// Serve `responses` in order, one per call.
    #[must_use]
    pub fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            stream_gate: None,
            request_sink: None,
        }
    }

    /// Hold streamed replies after their first delta until the loopback gate opens.
    #[must_use]
    pub fn with_stream_gate(mut self, gate: String) -> Self {
        self.stream_gate = Some(gate);
        self
    }

    /// Append every received request to `path` as one JSON line, creating the file if needed.
    #[must_use]
    pub fn with_request_sink(mut self, path: PathBuf) -> Self {
        self.request_sink = Some(path);
        self
    }

    /// Build a response that looks like a plain text stop.
    #[cfg(test)]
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
    #[cfg(test)]
    #[must_use]
    pub fn tool_call_response(
        call_id: impl Into<String>,
        fn_name: impl Into<String>,
        args: serde_json::Value,
    ) -> LlmResponse {
        LlmResponse {
            finish_reason: Some("tool_calls".to_string()),
            usage: Some(Usage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                ..Default::default()
            }),
            tool_calls: vec![crate::llm::OrnoChatToolCall {
                call_id: call_id.into(),
                fn_name: fn_name.into(),
                fn_arguments: args,
            }],
            ..LlmResponse::default()
        }
    }

    /// Record `req` in the sink, if any, and pop the next scripted reply.
    fn answer(&self, req: &LlmRequest) -> Result<LlmResponse, LlmError> {
        // The lock also serializes sink writes, so lines never interleave.
        let mut responses = self
            .responses
            .lock()
            .expect("ScriptedTransport mutex poisoned");
        if let Some(path) = &self.request_sink {
            record_request(path, req)?;
        }
        responses
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

/// Append `req` to `path` as one JSON line.
fn record_request(path: &std::path::Path, req: &LlmRequest) -> Result<(), LlmError> {
    let mut line = serde_json::to_vec(req).map_err(|err| LlmError::Transport(Box::new(err)))?;
    line.push(b'\n');
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(&line))
        .map_err(|err| {
            tracing::warn!(path = %path.display(), error = %err, "scripted request sink write failed");
            LlmError::Transport(Box::new(err))
        })
}

#[async_trait]
impl LlmTransport for ScriptedTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.answer(&req)
    }

    /// Gives integration tests deltas like a streaming provider sends them.
    async fn stream(
        &self,
        req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        let response = self.answer(&req)?;
        for part in &response.reasoning {
            if let ReasoningPart::Text { text } = part {
                observer.on_delta(&StreamDelta::Reasoning { text: text.clone() });
            }
        }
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
            let gate = if start == 0
                && let Some(address) = &self.stream_gate
            {
                Some(StreamGate::connect(address).await?)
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

    // Scripted stream content preservation tests begin.
    fn signed_reasoning() -> Vec<ReasoningPart> {
        vec![
            ReasoningPart::Text {
                text: "plan the reply ".into(),
            },
            ReasoningPart::Signature {
                signature: "sig".into(),
            },
            ReasoningPart::Text {
                text: "then answer".into(),
            },
        ]
    }

    fn search_call() -> RawBlock {
        RawBlock {
            provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            data: json!({"type": "server_tool_use", "id": "srvtoolu_1",
                "name": "web_search", "input": {"query": "q"}}),
        }
    }

    #[rstest]
    #[case("1234567", &["123", "456", "7"])]
    #[case("aé世🍎x", &["aé世", "🍎x"])]
    #[case("", &[])]
    #[tokio::test]
    async fn scripted_stream_emits_character_chunks_and_keeps_raw_blocks(
        #[case] content: &str,
        #[case] chunks: &[&str],
    ) {
        let mut response = ScriptedTransport::text_response(content);
        response.raw_blocks = vec![search_call()];
        response.reasoning = signed_reasoning();
        let transport = ScriptedTransport::new(vec![response]);
        let observer = RecordingObserver::default();

        let reply = transport.stream(sample_request(), &observer).await.unwrap();

        assert_eq!(observer.texts(), chunks);
        assert_eq!(observer.texts().concat(), reply.content);
        assert_eq!(observer.reasoning().concat(), "plan the reply then answer");
        assert_eq!(reply.reasoning, signed_reasoning());
        assert_eq!(reply.raw_blocks, [search_call()]);
    }

    /// Every delta in arrival order, of either kind.
    #[derive(Default)]
    struct DeltaLog(Mutex<Vec<StreamDelta>>);

    impl StreamObserver for DeltaLog {
        fn on_delta(&self, delta: &StreamDelta) {
            self.0.lock().unwrap().push(delta.clone());
        }
    }

    #[tokio::test]
    async fn scripted_stream_sends_reasoning_before_the_reply_text() {
        let mut response = ScriptedTransport::text_response("Готово ✓");
        response.reasoning = signed_reasoning();
        let transport = ScriptedTransport::new(vec![response]);
        let log = DeltaLog::default();

        transport.stream(sample_request(), &log).await.unwrap();

        let deltas = log.0.lock().unwrap().clone();
        let first_text = deltas
            .iter()
            .position(|d| matches!(d, StreamDelta::Text { .. }))
            .expect("the reply text streams");
        let last_reasoning = deltas
            .iter()
            .rposition(|d| matches!(d, StreamDelta::Reasoning { .. }))
            .expect("the reasoning text streams");
        assert!(last_reasoning < first_text, "{deltas:?}");
        let text: String = deltas
            .iter()
            .filter_map(|d| match d {
                StreamDelta::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "Готово ✓");
    }

    fn read_lines(path: &std::path::Path) -> Vec<LlmRequest> {
        std::fs::read_to_string(path)
            .expect("the sink file exists")
            .lines()
            .map(|line| serde_json::from_str(line).expect("each line is one LlmRequest"))
            .collect()
    }

    fn follow_up_request() -> LlmRequest {
        let mut req = LlmRequest::from_prompt("anthropic", "claude-opus-4-1", "");
        req.messages = std::sync::Arc::new(vec![
            OrnoChatMessage::user("When do we ship?"),
            OrnoChatMessage::Assistant {
                content: "Friday.".into(),
                reasoning: signed_reasoning(),
                raw: vec![search_call()],
            },
            OrnoChatMessage::user("And the week after?"),
        ]);
        req
    }

    #[tokio::test]
    async fn request_sink_writes_one_record_per_complete_and_stream_call() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("requests.jsonl");
        let transport = ScriptedTransport::new(vec![
            ScriptedTransport::text_response("first"),
            ScriptedTransport::text_response("second"),
        ])
        .with_request_sink(path.clone());

        transport.complete(sample_request()).await.unwrap();
        let after_complete = read_lines(&path);
        transport
            .stream(follow_up_request(), &RecordingObserver::default())
            .await
            .unwrap();
        let recorded = read_lines(&path);

        assert_eq!(after_complete.len(), 1);
        assert_eq!(recorded.len(), 2, "one record per request, stream included");
        assert_eq!(
            serde_json::to_value(&recorded[0]).unwrap(),
            serde_json::to_value(sample_request()).unwrap()
        );
        assert_eq!(&*recorded[0].prompt, "hello");
        assert_eq!(&*recorded[1].provider, "anthropic");
        assert_eq!(&*recorded[1].model, "claude-opus-4-1");
        assert_eq!(&*recorded[1].prompt, "");
        assert_eq!(
            serde_json::to_value(&*recorded[1].messages).unwrap(),
            serde_json::to_value(&*follow_up_request().messages).unwrap()
        );
    }

    // Scripted stream content preservation tests end.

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
