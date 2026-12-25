//! `AgentRequest.stream`: which model calls stream their text to the
//! embedder's observer, and that a streamed call ends like a completed one.

mod cancel;
mod charges;
mod deltas;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::cost_budget::{CACHE_PRICE, cache_hit_usage, response_usages};
use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::loop_agent::LoopAgent;
use crate::agent::{Agent, AgentRequest, AgentRun, BudgetScope, cancel_pair};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, LlmFailure};
use crate::llm::{
    DestinationPolicy, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, PreparedCompletion,
    StreamDelta, StreamObserver, Usage, dummy::ScriptedTransport,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::OnHistoryOverflow;
use crate::test_support::agent::{
    EchoTool, LongOutputTool, agent_with_tools, request, text_response, tool_calls_response,
};
use crate::test_support::observer::RecordingObserver;
use crate::test_support::trace_capture::{
    TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
};
use crate::tool::{ToolEffect, ToolHandler};

/// Generous bound so a loop that ignores cancellation fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    Stream,
    Complete,
}

fn observed(req: &mut AgentRequest) -> Arc<RecordingObserver> {
    let observer = Arc::new(RecordingObserver::default());
    let as_dyn: Arc<dyn StreamObserver> = observer.clone();
    req.stream = Some(as_dyn);
    observer
}

fn email_privacy() -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}
