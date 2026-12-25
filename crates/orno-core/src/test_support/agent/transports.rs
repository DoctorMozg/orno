use std::collections::VecDeque;
use std::sync::Mutex;

use async_trait::async_trait;

use crate::error::LlmError;
use crate::llm::dummy::ScriptedTransport;
use crate::llm::{
    DestinationPolicy, Effort, EffortResolution, LlmRequest, LlmResponse, LlmTransport,
    OrnoChatMessage,
};
use crate::pipeline::RetryPolicy;

/// Transport stub that returns a caller-chosen `LlmError`. Lives in the test
/// module because production code never wants a transport that always fails —
/// its only purpose is to exercise the `LlmRequestFailed` emission path.
pub(crate) struct FailingTransport(pub(crate) LlmError);

impl FailingTransport {
    pub(crate) fn auth() -> Self {
        Self(LlmError::AuthFailed {
            provider: "openai".into(),
        })
    }
}

#[async_trait]
impl LlmTransport for FailingTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        // Cloning by reconstruction since LlmError isn't Clone — the
        // stub holds a single error and the test calls it once.
        Err(match &self.0 {
            LlmError::AuthFailed { provider } => LlmError::AuthFailed {
                provider: provider.clone(),
            },
            other => panic!("FailingTransport got an unsupported variant: {other:?}"),
        })
    }
}

/// Transport stub that records each request's `max_tokens` field in declaration
/// order before returning the next scripted response. Used by regression tests
/// to assert the budget is decremented across iterations rather than re-sent at
/// its original value every turn.
pub(crate) struct RecordingScriptedTransport {
    pub(crate) responses: Mutex<VecDeque<LlmResponse>>,
    pub(crate) max_tokens_seen: Mutex<Vec<Option<u32>>>,
    pub(crate) messages_seen: Mutex<Vec<Vec<OrnoChatMessage>>>,
    pub(crate) systems_seen: Mutex<Vec<Option<String>>>,
    pub(crate) prompts_seen: Mutex<Vec<String>>,
    pub(crate) tools_seen: Mutex<Vec<Vec<String>>>,
    effort_seen: Mutex<Vec<Option<Effort>>>,
    retry_seen: Mutex<Vec<RetryPolicy>>,
}

impl RecordingScriptedTransport {
    pub(crate) fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            max_tokens_seen: Mutex::new(Vec::new()),
            messages_seen: Mutex::new(Vec::new()),
            systems_seen: Mutex::new(Vec::new()),
            prompts_seen: Mutex::new(Vec::new()),
            tools_seen: Mutex::new(Vec::new()),
            effort_seen: Mutex::new(Vec::new()),
            retry_seen: Mutex::new(Vec::new()),
        }
    }

    /// Names of the tools offered on each request.
    pub(crate) fn tools_seen(&self) -> Vec<Vec<String>> {
        self.tools_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn prompts_seen(&self) -> Vec<String> {
        self.prompts_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn systems_seen(&self) -> Vec<Option<String>> {
        self.systems_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn max_tokens_seen(&self) -> Vec<Option<u32>> {
        self.max_tokens_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn messages_seen(&self) -> Vec<Vec<OrnoChatMessage>> {
        self.messages_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn effort_seen(&self) -> Vec<Option<Effort>> {
        self.effort_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(crate) fn retry_seen(&self) -> Vec<RetryPolicy> {
        self.retry_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }
}

#[async_trait]
impl LlmTransport for RecordingScriptedTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.max_tokens_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.max_tokens);
        self.effort_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.effort);
        self.retry_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.retry);
        self.systems_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.system.as_deref().map(str::to_string));
        self.prompts_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.prompt.to_string());
        self.tools_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.tools.iter().map(|t| t.name.clone()).collect());
        self.messages_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push((*req.messages).clone());
        self.responses
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

/// The summary's shape on the wire: no tools and no structured history.
/// The agents using `CapturingTransport` always offer a tool, so their turns never match.
fn looks_like_summary(req: &LlmRequest) -> bool {
    req.tools.is_empty() && req.messages.is_empty()
}

/// Keeps every request whole; `summary_overhead_bytes` inflates only the summary's estimate.
pub(crate) struct CapturingTransport {
    responses: Mutex<VecDeque<LlmResponse>>,
    requests: Mutex<Vec<LlmRequest>>,
    summary_overhead_bytes: usize,
}

impl CapturingTransport {
    pub(crate) fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            requests: Mutex::new(Vec::new()),
            summary_overhead_bytes: 0,
        }
    }

    pub(crate) fn with_summary_overhead(mut self, bytes: usize) -> Self {
        self.summary_overhead_bytes = bytes;
        self
    }

    pub(crate) fn requests(&self) -> Vec<LlmRequest> {
        self.requests
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .clone()
    }

    /// How many requests were sent, all of them tool-bearing turns.
    pub(crate) fn turns_sent(&self) -> usize {
        let requests = self.requests();
        assert!(
            !requests.iter().any(looks_like_summary),
            "a summary request was sent"
        );
        requests.len()
    }

    pub(crate) fn summary_request(&self) -> LlmRequest {
        let summaries: Vec<_> = self
            .requests()
            .into_iter()
            .filter(looks_like_summary)
            .collect();
        assert_eq!(summaries.len(), 1, "expected exactly one summary request");
        summaries.into_iter().next().expect("one summary")
    }

    pub(crate) fn summary_prompt(&self) -> String {
        self.summary_request().prompt.to_string()
    }
}

#[async_trait]
impl LlmTransport for CapturingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.requests
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .push(req);
        self.responses
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }

    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        let overhead = if looks_like_summary(req) {
            self.summary_overhead_bytes
        } else {
            0
        };
        crate::middleware::budget::wire_input_bytes(req) + overhead
    }
}

/// Scripted replies from a transport that reports the endpoint received `high`.
pub(crate) struct HighEffortTransport(pub(crate) ScriptedTransport);

#[async_trait]
impl LlmTransport for HighEffortTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.0.complete(req).await
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Option<EffortResolution> {
        req.effort.map(|requested| EffortResolution {
            requested,
            resolved: Some("high".into()),
        })
    }
}
