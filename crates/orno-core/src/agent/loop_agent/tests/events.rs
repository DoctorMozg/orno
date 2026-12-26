mod errors;
mod privacy;
mod requests;
mod usage;

use crate::agent::loop_agent::{DEFAULT_BODY_EXCERPT_BYTES, LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentOutput, AgentRequest, BudgetScope};
use crate::error::{AgentError, LlmError};
use crate::events::{Event, EventEnvelope, InMemorySink, LlmFailure, Redactor};
use crate::llm::{
    DummyTransport, Effort, EffortResolution, LlmRequest, LlmResponse, LlmTransport,
    ScriptedTransport, Usage,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::cache::{CacheTtl, PromptCacheSettings};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::Price;
use crate::test_support::agent::HighEffortTransport;
use crate::test_support::agent::{FailingTransport, request};
use crate::test_support::scoped_dispatch::scoped_dispatch;
use std::collections::BTreeMap;
use std::sync::Arc;

const FIXTURE_PRICE: Price = Price {
    input_usd_per_mtok: 1_000_000.0,
    output_usd_per_mtok: 2_000_000.0,
    cache_read_usd_per_mtok: None,
    cache_write_usd_per_mtok: None,
    cache_write_1h_usd_per_mtok: None,
};

async fn trace_agent_run(
    agent: &LoopAgent,
    node_id: &str,
    req: AgentRequest,
) -> (Result<AgentOutput, AgentError>, String) {
    use std::io::{Read as _, Seek as _};
    use tracing::instrument::WithSubscriber as _;

    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
        .with_writer(trace.try_clone().unwrap())
        .finish();
    let result = async {
        tracing::trace!("agent response fixture trace capture");
        agent.run("run_test", node_id, req).await.result
    }
    .with_subscriber(scoped_dispatch(subscriber))
    .await;
    trace.rewind().unwrap();
    let mut traces = String::new();
    trace.read_to_string(&mut traces).unwrap();
    assert!(traces.contains("agent response fixture trace capture"));
    (result, traces)
}

fn response_privacy(action: PrivacyAction) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "response_email".into(),
                action,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}
