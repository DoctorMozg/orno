//! What a direct Rust embedder relies on, built with default features off:
//! struct literals for resolved middleware and a custom middleware stage on `LoopAgent`.

mod llm_hooks;
mod public_api;
mod stages;
mod tools;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use orno_core::agent::{Agent, AgentRequest, AgentRun, LlmCallKind, LoopAgent, LoopAgentConfig};
use orno_core::error::{AgentError, LlmError};
use orno_core::events::{Event, InMemorySink, Redactor};
use orno_core::llm::{LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage};
use orno_core::middleware::cache::{CacheTtl, PromptCacheSettings};
use orno_core::middleware::privacy::{BlockReason, Disposition};
use orno_core::middleware::{
    MiddlewareConfig, MiddlewareStage, ResolvedMiddleware, STAGE_ORDER, StageOutcome, StageRequest,
    StageResponse,
};
use orno_core::pipeline::{AgentPolicy, RetryPolicy};
use serde_json::json;

const SYNTHETIC_EMAIL: &str = "jane.doe@example.test";

struct FakeTransport {
    replies: Mutex<VecDeque<LlmResponse>>,
    requests: Mutex<Vec<LlmRequest>>,
}

impl FakeTransport {
    fn replying(content: &str) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(VecDeque::from([LlmResponse::text(content)])),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<LlmRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn only_request(&self) -> LlmRequest {
        let requests = self.requests();
        assert_eq!(requests.len(), 1, "one turn, one request");
        requests[0].clone()
    }
}

#[async_trait]
impl LlmTransport for FakeTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.requests.lock().unwrap().push(req);
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no scripted reply".into()))
    }
}

fn policy() -> AgentPolicy {
    serde_json::from_value(json!({
        "max_iterations": 2,
        "max_total_tokens": 10_000,
        "max_tool_calls": 0,
        "max_subagent_depth": 0,
        "allow_mutations": false,
        "allow_network": false,
        "max_parse_retries": 0,
    }))
    .expect("valid policy")
}

fn request(prompt: &str, middleware: Arc<ResolvedMiddleware>) -> AgentRequest {
    AgentRequest {
        agent_name: "embedder".into(),
        initial_prompt: prompt.into(),
        history: Vec::new(),
        system: Some("You review storyboards.".into()),
        provider: "fake".into(),
        model: "fake-model".into(),
        effort: None,
        policy: policy(),
        middleware,
        allowed_tools: Vec::new(),
        depth: 0,
        parent_budget: None,
        ancestor_roots: Vec::new(),
        output_schema: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        price: None,
        cancel: None,
        stream: None,
        workspace: None,
    }
}

fn pii(action: &str) -> Arc<ResolvedMiddleware> {
    let config: MiddlewareConfig = serde_json::from_value(json!({"pii": {"recognizers": [
        {"id": "synthetic_email", "kind": "email", "action": action},
        {"id": "synthetic_card", "kind": "luhn", "action": action},
    ]}}))
    .expect("valid pii declaration");
    Arc::new(config.resolve(None))
}
