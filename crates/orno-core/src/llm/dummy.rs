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
mod tests;
