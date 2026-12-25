use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use serde_json::json;

use super::{StreamDelta, StreamObserver};
use crate::error::LlmError;
use crate::llm::{LlmRequest, LlmResponse, LlmTransport, OrnoChatToolCall, ReasoningPart, Usage};

// Recording observer with reasoning kept apart begins.
/// Keeps the text of every delta it sees, in arrival order, reasoning apart from reply text.
#[derive(Default)]
pub(crate) struct RecordingObserver {
    texts: Mutex<Vec<String>>,
    reasoning: Mutex<Vec<String>>,
}

impl RecordingObserver {
    pub(crate) fn texts(&self) -> Vec<String> {
        self.texts.lock().unwrap().clone()
    }

    /// Reasoning deltas, in arrival order.
    pub(crate) fn reasoning(&self) -> Vec<String> {
        self.reasoning.lock().unwrap().clone()
    }
}

impl StreamObserver for RecordingObserver {
    fn on_delta(&self, delta: &StreamDelta) {
        match delta {
            StreamDelta::Text { text } => self.texts.lock().unwrap().push(text.clone()),
            StreamDelta::Reasoning { text } => {
                self.reasoning.lock().unwrap().push(text.clone());
            },
        }
    }
}
// Recording observer with reasoning kept apart ends.

/// A transport that only knows `complete`, so `stream` is the trait default.
struct CompleteOnly {
    calls: AtomicUsize,
    prompts: Mutex<Vec<String>>,
}

fn canned_reply() -> LlmResponse {
    LlmResponse {
        content: "checking".into(),
        finish_reason: Some("tool_use".into()),
        usage: Some(Usage {
            input_tokens: 11,
            output_tokens: 4,
            total_tokens: 15,
            cache_read_tokens: Some(3),
            ..Default::default()
        }),
        reasoning: vec![ReasoningPart::Signature {
            signature: "sig".into(),
        }],
        ..LlmResponse::tool_calls(vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Read".into(),
            fn_arguments: json!({"path": "a"}),
        }])
    }
}

#[async_trait]
impl LlmTransport for CompleteOnly {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.prompts.lock().unwrap().push(req.prompt.to_string());
        Ok(canned_reply())
    }
}

#[tokio::test]
async fn default_stream_returns_the_complete_reply_and_emits_no_deltas() {
    let transport = CompleteOnly {
        calls: AtomicUsize::new(0),
        prompts: Mutex::new(Vec::new()),
    };
    let observer = RecordingObserver::default();

    let streamed = transport
        .stream(
            LlmRequest::from_prompt("anthropic", "claude", "read a"),
            &observer,
        )
        .await
        .expect("the fake never fails");

    assert_eq!(
        serde_json::to_value(&streamed).unwrap(),
        serde_json::to_value(canned_reply()).unwrap()
    );
    assert_eq!(
        streamed.usage.and_then(|usage| usage.cache_read_tokens),
        Some(3)
    );
    assert!(observer.texts().is_empty(), "{:?}", observer.texts());
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    assert_eq!(*transport.prompts.lock().unwrap(), ["read a"]);
}
