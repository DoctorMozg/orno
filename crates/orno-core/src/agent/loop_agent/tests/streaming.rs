//! `AgentRequest.stream`: which model calls stream their text to the
//! embedder's observer, and that a streamed call ends like a completed one.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::helpers::{
    EchoTool, LongOutputTool, agent_with_tools, request, text_response, tool_calls_response,
};
use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::loop_agent::LoopAgent;
use crate::agent::{Agent, AgentRequest, AgentRun, cancel_pair};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, LlmFailure};
use crate::llm::stream::tests::RecordingObserver;
use crate::llm::{
    DestinationPolicy, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, PreparedCompletion,
    StreamDelta, StreamObserver, dummy::ScriptedTransport,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::OnHistoryOverflow;
use crate::tool::{ToolEffect, ToolHandler};

/// Generous bound so a loop that ignores cancellation fails instead of hanging.
const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    Stream,
    Complete,
}

/// Replays scripted replies through whichever method the loop calls, and logs it.
/// A streamed reply is sent as word-sized deltas that join to its content.
#[derive(Default)]
struct StreamingTransport {
    replies: Mutex<VecDeque<LlmResponse>>,
    calls: Mutex<Vec<(Via, Option<String>)>>,
    protected: AtomicUsize,
}

impl StreamingTransport {
    fn new(replies: Vec<LlmResponse>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            ..Self::default()
        })
    }

    fn vias(&self) -> Vec<Via> {
        self.log().into_iter().map(|(via, _)| via).collect()
    }

    fn systems(&self) -> Vec<Option<String>> {
        self.log().into_iter().map(|(_, system)| system).collect()
    }

    fn protected(&self) -> usize {
        self.protected.load(Ordering::SeqCst)
    }

    fn log(&self) -> Vec<(Via, Option<String>)> {
        self.calls.lock().expect("calls mutex poisoned").clone()
    }

    fn next(&self, via: Via, req: &LlmRequest) -> Result<LlmResponse, LlmError> {
        self.calls
            .lock()
            .expect("calls mutex poisoned")
            .push((via, req.system.as_deref().map(str::to_string)));
        self.replies
            .lock()
            .expect("replies mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

#[async_trait]
impl LlmTransport for StreamingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.next(Via::Complete, &req)
    }

    async fn stream(
        &self,
        req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        let reply = self.next(Via::Stream, &req)?;
        for word in reply.content.split_inclusive(' ') {
            observer.on_delta(&StreamDelta::Text {
                text: word.to_string(),
            });
        }
        Ok(reply)
    }

    async fn prepare_protected(
        &self,
        req: LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        self.protected.fetch_add(1, Ordering::SeqCst);
        Ok(self.complete(req))
    }
}

/// Streams one delta, then parks until the call is dropped.
#[derive(Default)]
struct ParkedStreamTransport {
    started: Notify,
    streams: AtomicUsize,
}

#[async_trait]
impl LlmTransport for ParkedStreamTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        panic!("a call with an observer and no pii must stream, not complete");
    }

    async fn stream(
        &self,
        _req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        self.streams.fetch_add(1, Ordering::SeqCst);
        observer.on_delta(&StreamDelta::Text {
            text: "partial".to_string(),
        });
        self.started.notify_one();
        std::future::pending().await
    }
}

fn observed(req: &mut AgentRequest) -> Arc<RecordingObserver> {
    let observer = Arc::new(RecordingObserver::default());
    let as_dyn: Arc<dyn StreamObserver> = observer.clone();
    req.stream = Some(as_dyn);
    observer
}

fn echo_agent(transport: Arc<dyn LlmTransport>, sink: Arc<InMemorySink>) -> LoopAgent {
    let tools: Vec<Arc<dyn ToolHandler>> =
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"))];
    agent_with_tools(transport, sink, tools)
}

fn echo_request() -> AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec!["EchoTool".into()];
    req
}

fn echo_then_text() -> Vec<LlmResponse> {
    vec![
        tool_calls_response(&[("c1", "EchoTool", json!({}))]),
        text_response("Hello there, world"),
    ]
}

/// Messages and output as JSON, since neither type implements `PartialEq`.
fn outcome(run: &AgentRun) -> (Value, Value) {
    let output = run.result.as_ref().expect("the run must finish");
    (
        serde_json::to_value(&run.transcript).expect("transcript serializes"),
        serde_json::to_value(output).expect("output serializes"),
    )
}

fn event_types(sink: &InMemorySink) -> Vec<Value> {
    sink.snapshot()
        .into_iter()
        .map(|env| serde_json::to_value(env.event).expect("event serializes")["type"].clone())
        .collect()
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

#[tokio::test]
async fn text_deltas_reach_the_observer_and_the_result_matches_a_plain_run() {
    let plain_sink = Arc::new(InMemorySink::new());
    let plain = echo_agent(
        StreamingTransport::new(echo_then_text()),
        plain_sink.clone(),
    )
    .run("run_test", "n", echo_request())
    .await;

    let transport = StreamingTransport::new(echo_then_text());
    let sink = Arc::new(InMemorySink::new());
    let mut req = echo_request();
    let observer = observed(&mut req);
    let streamed = echo_agent(transport.clone(), sink.clone())
        .run("run_test", "n", req)
        .await;

    assert_eq!(observer.texts(), ["Hello ", "there, ", "world"]);
    assert_eq!(transport.vias(), [Via::Stream, Via::Stream]);
    assert_eq!(
        streamed
            .result
            .as_ref()
            .expect("the run must finish")
            .content,
        "Hello there, world"
    );
    assert_eq!(outcome(&streamed), outcome(&plain));
    assert_eq!(
        event_types(&sink),
        event_types(&plain_sink),
        "deltas must not add events"
    );
}

#[tokio::test]
async fn without_an_observer_the_loop_never_streams() {
    let transport = StreamingTransport::new(echo_then_text());

    let run = echo_agent(transport.clone(), Arc::new(InMemorySink::new()))
        .run("run_test", "n", echo_request())
        .await;

    assert_eq!(
        run.result.expect("the run must finish").content,
        "Hello there, world"
    );
    assert_eq!(transport.vias(), [Via::Complete, Via::Complete]);
}

#[tokio::test]
async fn a_streamed_reply_is_charged_against_the_token_budget() {
    // `text_response` from `ScriptedTransport` reports 15 total tokens.
    let transport = StreamingTransport::new(vec![ScriptedTransport::text_response("over cap")]);
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_total_tokens = 10;
    let observer = observed(&mut req);

    let err = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("a streamed reply over the cap must trip the token budget");

    match err {
        AgentError::BudgetExceeded { kind } => assert!(matches!(kind, BudgetKind::Tokens)),
        other => panic!("expected BudgetExceeded(Tokens), got {other:?}"),
    }
    assert_eq!(transport.vias(), [Via::Stream]);
    assert_eq!(observer.texts(), ["over ", "cap"]);
}

#[tokio::test]
async fn pii_middleware_disables_streaming() {
    let transport = StreamingTransport::new(vec![text_response("plain reply")]);
    let mut req = request();
    req.middleware = email_privacy();
    let observer = observed(&mut req);

    let run = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await;

    assert_eq!(
        run.result.expect("the run must finish").content,
        "plain reply"
    );
    assert_eq!(transport.vias(), [Via::Complete]);
    assert_eq!(
        transport.protected(),
        1,
        "the call must go through prepare_protected"
    );
    assert!(observer.texts().is_empty(), "{:?}", observer.texts());
}

#[tokio::test]
async fn a_compaction_summary_never_streams() {
    // Two 618-byte `LongOutputTool` turns overflow the 1000-byte cap, so the
    // third call summarizes the first turn.
    let transport = StreamingTransport::new(vec![
        tool_calls_response(&[("c1", "LongOutputTool", json!({}))]),
        tool_calls_response(&[("c2", "LongOutputTool", json!({}))]),
        text_response("summary words"),
        text_response("done"),
    ]);
    let tools: Vec<Arc<dyn ToolHandler>> = vec![Arc::new(LongOutputTool::new(600))];
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_message_history_bytes = Some(1000);
    req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
    req.allowed_tools = vec!["LongOutputTool".into()];
    let observer = observed(&mut req);

    let run = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), tools)
        .run("run_test", "n", req)
        .await;

    assert_eq!(run.result.expect("the run must finish").content, "done");
    assert_eq!(
        transport.vias(),
        [Via::Stream, Via::Stream, Via::Complete, Via::Stream]
    );
    assert!(
        transport.systems()[2]
            .as_deref()
            .is_some_and(|s| s.contains("compress")),
        "the completed call must be the summary request: {:?}",
        transport.systems()
    );
    assert_eq!(observer.texts(), ["done"]);
}

#[tokio::test]
async fn subagent_turns_never_stream() {
    let transport = StreamingTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "go"}))]),
        text_response("child answer"),
        text_response("parent done"),
    ]);
    let agent = agent_with_subagents(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    let observer = observed(&mut req);

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result.expect("the run must finish").content,
        "parent done"
    );
    assert_eq!(transport.vias(), [Via::Stream, Via::Complete, Via::Stream]);
    assert_eq!(observer.texts(), ["parent ", "done"]);
}

#[tokio::test]
async fn cancel_during_a_streamed_call() {
    let transport = Arc::new(ParkedStreamTransport::default());
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.cancel = Some(signal);
    let observer = observed(&mut req);

    let drive = async {
        let run = agent.run("run_test", "n", req);
        tokio::pin!(run);
        tokio::select! {
            output = &mut run => panic!("the run ended before the stream parked: {:?}", output.result),
            () = transport.started.notified() => {},
        }
        handle.cancel();
        run.await
    };
    let run = tokio::time::timeout(DEADLINE, drive)
        .await
        .expect("the run must end on cancel within DEADLINE");

    assert!(
        matches!(run.result, Err(AgentError::Cancelled)),
        "{:?}",
        run.result
    );
    assert_eq!(transport.streams.load(Ordering::SeqCst), 1);
    assert_eq!(
        observer.texts(),
        ["partial"],
        "a delivered delta stays delivered"
    );
    assert!(
        matches!(run.transcript.as_slice(), [OrnoChatMessage::User { content, .. }] if content == "say hi"),
        "{:?}",
        run.transcript
    );
    let llm_events: Vec<Event> = sink
        .snapshot()
        .into_iter()
        .map(|env| env.event)
        .filter(|event| {
            matches!(
                event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmRequestFailed { .. }
                    | Event::LlmResponseReceived { .. }
            )
        })
        .collect();
    match llm_events.as_slice() {
        [
            Event::LlmRequestStarted { .. },
            Event::LlmRequestFailed {
                failure: LlmFailure::Other { message },
                ..
            },
        ] => assert_eq!(message, "cancelled"),
        other => panic!("expected a started request paired by a cancelled failure, got {other:?}"),
    }
}
