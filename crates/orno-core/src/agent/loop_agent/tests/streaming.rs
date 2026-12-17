//! `AgentRequest.stream`: which model calls stream their text to the
//! embedder's observer, and that a streamed call ends like a completed one.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;

use super::cost_budget::{CACHE_PRICE, cache_hit_usage, response_usages};
use super::helpers::{
    EchoTool, LongOutputTool, agent_with_tools, request, text_response, tool_calls_response,
};
use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::loop_agent::LoopAgent;
use crate::agent::{Agent, AgentRequest, AgentRun, BudgetScope, cancel_pair};
use crate::error::{AgentError, LlmError};
use crate::events::{BudgetKind, Event, InMemorySink, LlmFailure};
use crate::llm::stream::tests::RecordingObserver;
use crate::llm::{
    DestinationPolicy, LlmRequest, LlmResponse, LlmTransport, OrnoChatMessage, PreparedCompletion,
    StreamDelta, StreamObserver, Usage, dummy::ScriptedTransport,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::OnHistoryOverflow;
use crate::tool::{ToolEffect, ToolHandler};
use crate::util::trace_capture::{TRACE_CAPTURE_LOCK, capture_drain, install_global_capture};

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

/// One observer callback a scripted stream makes before it ends.
#[derive(Debug)]
enum Step {
    Attempt,
    Usage(Usage),
    Delta(&'static str),
}

enum End {
    Reply(Box<LlmResponse>),
    Fail(LlmError),
    /// Waits until the call is dropped, after waking `parked`.
    Park,
}

/// Each call pops one script, drives the observer through its steps in order,
/// then ends as scripted. `complete` ignores the steps and only ends.
#[derive(Default)]
struct MeteredStreamTransport {
    scripts: Mutex<VecDeque<(Vec<Step>, End)>>,
    vias: Mutex<Vec<Via>>,
    parked: Notify,
}

impl MeteredStreamTransport {
    fn new(scripts: Vec<(Vec<Step>, End)>) -> Arc<Self> {
        Arc::new(Self {
            scripts: Mutex::new(scripts.into()),
            ..Self::default()
        })
    }

    fn vias(&self) -> Vec<Via> {
        self.vias.lock().expect("vias mutex poisoned").clone()
    }

    fn pop(&self, via: Via) -> (Vec<Step>, End) {
        self.vias.lock().expect("vias mutex poisoned").push(via);
        self.scripts
            .lock()
            .expect("scripts mutex poisoned")
            .pop_front()
            .expect("a scripted call per request")
    }

    async fn end(&self, end: End) -> Result<LlmResponse, LlmError> {
        match end {
            End::Reply(reply) => Ok(*reply),
            End::Fail(err) => Err(err),
            End::Park => {
                self.parked.notify_one();
                std::future::pending().await
            },
        }
    }
}

#[async_trait]
impl LlmTransport for MeteredStreamTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        let (_, end) = self.pop(Via::Complete);
        self.end(end).await
    }

    async fn stream(
        &self,
        _req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        let (steps, end) = self.pop(Via::Stream);
        for step in steps {
            match step {
                Step::Attempt => observer.on_attempt(),
                Step::Usage(usage) => observer.on_usage(&usage),
                Step::Delta(text) => observer.on_delta(&StreamDelta::Text {
                    text: text.to_string(),
                }),
            }
        }
        self.end(end).await
    }

    async fn prepare_protected(
        &self,
        req: LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        Ok(self.complete(req))
    }
}

fn tokens(input: u32, output: u32, total: u32) -> Usage {
    Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: total,
        ..Default::default()
    }
}

fn reply_with(content: &str, usage: Option<Usage>) -> End {
    let mut reply = text_response(content);
    reply.usage = usage;
    End::Reply(Box::new(reply))
}

fn upstream_reset() -> LlmError {
    LlmError::ApiError {
        provider: "openai".into(),
        status: 503,
        body: "stream reset".into(),
    }
}

/// A streamed request under `parent`, which exposes every charge.
fn metered_request_under(parent: &Arc<BudgetScope>) -> (AgentRequest, Arc<RecordingObserver>) {
    let mut req = request();
    req.policy.max_total_tokens = 1_000_000;
    req.parent_budget = Some(Arc::clone(parent));
    let observer = observed(&mut req);
    (req, observer)
}

/// A streamed request under a fresh unbounded parent scope.
fn metered_request() -> (AgentRequest, Arc<BudgetScope>, Arc<RecordingObserver>) {
    let parent = BudgetScope::new(0, None, 0, None);
    let (req, observer) = metered_request_under(&parent);
    (req, parent, observer)
}

fn llm_lifecycle(sink: &InMemorySink) -> Vec<&'static str> {
    sink.snapshot()
        .into_iter()
        .filter_map(|env| match env.event {
            Event::LlmRequestStarted { .. } => Some("started"),
            Event::LlmRequestFailed { .. } => Some("failed"),
            Event::LlmResponseReceived { .. } => Some("received"),
            _ => None,
        })
        .collect()
}

/// (weighted, raw, input, output) spend seen by `scope`.
fn spend(scope: &BudgetScope) -> (u64, u64, u64, u64) {
    (
        scope.tokens_used(),
        scope.raw_tokens_used(),
        scope.input_tokens_used(),
        scope.output_tokens_used(),
    )
}

fn assert_cost(scope: &BudgetScope, expected_usd: f64) {
    let spent = scope.cost_used_usd();
    assert!(
        (spent - expected_usd).abs() < 1e-9,
        "expected {expected_usd} USD charged once, got {spent}"
    );
}

/// The error the genai stream returns when the idle bound between events runs out.
fn idle_timeout() -> LlmError {
    LlmError::Transport(Box::new(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "no stream event within 300s",
    )))
}

fn is_upstream_reset(err: &AgentError) -> bool {
    matches!(err, AgentError::Llm(LlmError::ApiError { status: 503, .. }))
}

fn is_idle_timeout(err: &AgentError) -> bool {
    matches!(err, AgentError::Llm(LlmError::Transport(source))
        if source
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::TimedOut))
}

#[rstest::rstest]
#[case::stream_error(upstream_reset, is_upstream_reset)]
#[case::idle_timeout(idle_timeout, is_idle_timeout)]
#[tokio::test]
async fn a_failed_stream_charges_its_last_usage_snapshot_once(
    #[case] failure: fn() -> LlmError,
    #[case] is_failure: fn(&AgentError) -> bool,
) {
    // Snapshots are cumulative per attempt: the later 100 + 20 replaces 40 + 0.
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Usage(tokens(40, 0, 40)),
            Step::Delta("part"),
            Step::Usage(tokens(100, 20, 120)),
        ],
        End::Fail(failure()),
    )]);
    let sink = Arc::new(InMemorySink::new());
    let (req, parent, observer) = metered_request();

    let err = agent_with_tools(transport.clone(), sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(
        is_failure(&err),
        "the transport error stays the call's error: {err:?}"
    );
    assert_eq!(spend(&parent), (120, 120, 100, 20), "charged exactly once");
    assert_eq!(
        llm_lifecycle(&sink),
        ["started", "failed"],
        "one failure pairs the started request"
    );
    assert_eq!(observer.texts(), ["part"]);
}

/// A failed attempt of 100 + 20, then an in-flight attempt that reached 150 + 0.
fn retried_then_cut() -> Vec<Step> {
    vec![
        Step::Attempt,
        Step::Usage(tokens(100, 20, 120)),
        Step::Attempt,
        Step::Usage(tokens(150, 0, 150)),
    ]
}

#[tokio::test]
async fn a_failed_stream_charges_the_failed_attempt_and_the_in_flight_one_once() {
    let transport =
        MeteredStreamTransport::new(vec![(retried_then_cut(), End::Fail(upstream_reset()))]);
    let sink = Arc::new(InMemorySink::new());
    let (mut req, parent, _) = metered_request();
    req.price = Some(CACHE_PRICE);

    let err = agent_with_tools(transport, sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(is_upstream_reset(&err), "{err:?}");
    assert_eq!(spend(&parent), (270, 270, 250, 20), "120 + 150, once");
    // (100 * 10 + 20 * 20) + 150 * 10 per million tokens.
    assert_cost(&parent, 0.0014 + 0.0015);
    assert_eq!(llm_lifecycle(&sink), ["started", "failed"]);
}

#[tokio::test]
async fn cancel_charges_the_failed_attempt_and_the_in_flight_one_once() {
    let transport = MeteredStreamTransport::new(vec![(retried_then_cut(), End::Park)]);
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (mut req, parent, _) = metered_request();
    req.price = Some(CACHE_PRICE);

    let finished = cancel_once_parked(&agent, &transport, req).await;

    assert!(
        matches!(finished.result, Err(AgentError::Cancelled)),
        "{:?}",
        finished.result
    );
    assert_eq!(spend(&parent), (270, 270, 250, 20), "120 + 150, once");
    assert_cost(&parent, 0.0014 + 0.0015);
    assert_eq!(llm_lifecycle(&sink), ["started", "failed"]);
}

/// Runs `req` until the transport parks, then cancels it cooperatively.
async fn cancel_once_parked(
    agent: &LoopAgent,
    transport: &MeteredStreamTransport,
    mut req: AgentRequest,
) -> AgentRun {
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let drive = async {
        let call = agent.run("run_test", "n", req);
        tokio::pin!(call);
        tokio::select! {
            output = &mut call => panic!("the run ended before the stream parked: {:?}", output.result),
            () = transport.parked.notified() => {},
        }
        handle.cancel();
        call.await
    };
    tokio::time::timeout(DEADLINE, drive)
        .await
        .expect("the run must end on cancel within DEADLINE")
}

#[tokio::test]
async fn a_failed_stream_partial_charge_can_breach_but_keeps_the_transport_error() {
    let transport = MeteredStreamTransport::new(vec![(
        vec![Step::Attempt, Step::Usage(tokens(100, 20, 120))],
        End::Fail(upstream_reset()),
    )]);
    let parent = BudgetScope::new(100, None, 0, None);
    let (req, _) = metered_request_under(&parent);

    let err = agent_with_tools(transport, Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(
        matches!(err, AgentError::Llm(LlmError::ApiError { status: 503, .. })),
        "{err:?}"
    );
    assert_eq!(parent.tokens_used(), 120);
    assert_eq!(parent.over_limit(), Some(BudgetKind::Tokens));
}

#[tokio::test]
async fn a_failed_stream_partial_cost_can_breach_but_keeps_the_transport_error() {
    // 100 * 10 + 20 * 20 per million tokens is 0.0014 USD against a 0.001 cap.
    let transport = MeteredStreamTransport::new(vec![(
        vec![Step::Attempt, Step::Usage(tokens(100, 20, 120))],
        End::Fail(upstream_reset()),
    )]);
    let parent = BudgetScope::new(0, Some(0.001), 0, None);
    let (mut req, _) = metered_request_under(&parent);
    req.price = Some(CACHE_PRICE);

    let err = agent_with_tools(transport, Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(
        matches!(err, AgentError::Llm(LlmError::ApiError { status: 503, .. })),
        "{err:?}"
    );
    assert_cost(&parent, 0.0014);
    assert_eq!(parent.over_limit(), Some(BudgetKind::Cost));
}

#[tokio::test]
async fn a_failed_stream_partial_charge_uses_the_cache_price() {
    let transport = MeteredStreamTransport::new(vec![(
        vec![Step::Attempt, Step::Usage(cache_hit_usage())],
        End::Fail(upstream_reset()),
    )]);
    let (mut req, parent, _) = metered_request();
    req.price = Some(CACHE_PRICE);

    let err = agent_with_tools(transport, Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(matches!(err, AgentError::Llm(_)), "{err:?}");
    assert_eq!(parent.tokens_used(), 6_900, "weighted partial spend");
    assert_eq!(parent.raw_tokens_used(), 15_000, "raw partial spend");
    assert_eq!(parent.cache_read_tokens_used(), 9_000);
    // 3k fresh input * 10 + 9k reads * 1 + 3k output * 20, per million tokens.
    assert_cost(&parent, 0.03 + 0.009 + 0.06);
}

#[tokio::test]
async fn failed_retry_attempts_are_charged_and_the_winner_is_not_double_counted() {
    // Attempt one spends 120 and fails; attempt two's 230 is the reply's usage.
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Usage(tokens(100, 20, 120)),
            Step::Attempt,
            Step::Usage(tokens(150, 0, 150)),
            Step::Usage(tokens(200, 30, 230)),
            Step::Delta("done"),
        ],
        reply_with("done", Some(tokens(200, 30, 230))),
    )]);
    let sink = Arc::new(InMemorySink::new());
    let (mut req, parent, observer) = metered_request();
    req.price = Some(CACHE_PRICE);

    let out = agent_with_tools(transport, sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the second attempt answers");

    assert_eq!(spend(&parent), (350, 350, 300, 50), "120 + 230");
    assert_eq!(
        (
            out.total_tokens,
            out.budget_tokens,
            out.input_tokens,
            out.output_tokens
        ),
        (350, 350, 300, 50)
    );
    // Attempt one: 100 * 10 + 20 * 20; the reply: 200 * 10 + 30 * 20, per million tokens.
    assert_cost(&parent, 0.0014 + 0.0026);
    assert_eq!(llm_lifecycle(&sink), ["started", "received"]);
    assert_eq!(observer.texts(), ["done"]);
}

#[expect(
    clippy::await_holding_lock,
    reason = "TRACE_CAPTURE_LOCK guards a `()` and only serializes capture tests; the `current_thread` runtime has no other task to contend for it."
)]
#[tokio::test(flavor = "current_thread")]
async fn a_failed_attempt_is_charged_when_the_winning_reply_omits_usage() {
    let _capture_lock = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buf = install_global_capture();
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Usage(tokens(100, 20, 120)),
            Step::Attempt,
            Step::Delta("done"),
        ],
        reply_with("done", None),
    )]);
    let sink = Arc::new(InMemorySink::new());
    // A token cap keeps the omitted-usage warning on for the reply.
    let parent = BudgetScope::new(1_000_000, None, 0, None);
    let (mut req, _) = metered_request_under(&parent);
    req.price = Some(CACHE_PRICE);

    let out = agent_with_tools(transport, sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect("a reply without usage still answers");

    assert_eq!(out.content, "done");
    assert_eq!(
        spend(&parent),
        (120, 120, 100, 20),
        "the failed attempt, once"
    );
    // 100 * 10 + 20 * 20 per million tokens.
    assert_cost(&parent, 0.0014);
    assert_eq!(llm_lifecycle(&sink), ["started", "received"]);
    let logs = capture_drain(&buf);
    assert!(logs.contains("provider returned no usage"), "{logs}");
}

#[tokio::test]
async fn a_successful_stream_charges_only_its_reply() {
    // The snapshot of the winning (only) attempt equals the reply's usage.
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Usage(tokens(100, 20, 120)),
            Step::Delta("hi"),
        ],
        reply_with("hi", Some(tokens(100, 20, 120))),
    )]);
    let (req, parent, _) = metered_request();

    agent_with_tools(transport, Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the stream answers");

    assert_eq!(
        (
            parent.tokens_used(),
            parent.input_tokens_used(),
            parent.output_tokens_used()
        ),
        (120, 100, 20)
    );
}

#[tokio::test]
async fn cancel_after_a_usage_snapshot_charges_it_once() {
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Delta("partial"),
            Step::Usage(tokens(100, 20, 120)),
        ],
        End::Park,
    )]);
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (mut req, parent, observer) = metered_request();
    req.price = Some(CACHE_PRICE);

    let finished = cancel_once_parked(&agent, &transport, req).await;

    assert!(
        matches!(finished.result, Err(AgentError::Cancelled)),
        "{:?}",
        finished.result
    );
    assert_eq!(spend(&parent), (120, 120, 100, 20), "charged exactly once");
    // 100 * 10 + 20 * 20 per million tokens.
    assert_cost(&parent, 0.0014);
    assert_eq!(llm_lifecycle(&sink), ["started", "failed"]);
    assert_eq!(observer.texts(), ["partial"]);
}

#[rstest::rstest]
#[case::one_attempt(vec![Step::Attempt, Step::Delta("lost")])]
#[case::two_attempts(vec![Step::Attempt, Step::Attempt])]
#[tokio::test]
async fn a_failed_stream_without_usage_charges_nothing(#[case] steps: Vec<Step>) {
    let transport = MeteredStreamTransport::new(vec![(steps, End::Fail(upstream_reset()))]);
    let sink = Arc::new(InMemorySink::new());
    let (req, parent, _) = metered_request();

    let err = agent_with_tools(transport, sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(matches!(err, AgentError::Llm(_)), "{err:?}");
    assert_eq!(
        (
            parent.tokens_used(),
            parent.input_tokens_used(),
            parent.output_tokens_used()
        ),
        (0, 0, 0)
    );
    assert_eq!(llm_lifecycle(&sink), ["started", "failed"]);
}

#[tokio::test]
async fn usage_snapshots_leave_text_deltas_untouched() {
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Delta("Hello "),
            Step::Usage(tokens(10, 1, 11)),
            Step::Delta("there"),
            Step::Usage(tokens(10, 2, 12)),
        ],
        reply_with("Hello there", Some(tokens(10, 2, 12))),
    )]);
    let sink = Arc::new(InMemorySink::new());
    let (req, _, observer) = metered_request();

    let out = agent_with_tools(transport, sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the stream answers");

    assert_eq!(observer.texts(), ["Hello ", "there"]);
    assert_eq!(out.content, "Hello there");
    assert_eq!(llm_lifecycle(&sink), ["started", "received"]);
}

#[tokio::test]
async fn pii_keeps_cache_counts_out_of_events_and_counters() {
    // A pii call never streams, so no partial snapshot can reach the meter under pii.
    // The steps only run if the call wrongly streams; then they would add a second charge.
    let transport = MeteredStreamTransport::new(vec![(
        vec![Step::Attempt, Step::Usage(cache_hit_usage())],
        reply_with("plain reply", Some(cache_hit_usage())),
    )]);
    let sink = Arc::new(InMemorySink::new());
    let (mut req, parent, observer) = metered_request();
    req.middleware = email_privacy();

    let out = agent_with_tools(transport.clone(), sink.clone(), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the protected call answers");

    assert_eq!(transport.vias(), [Via::Complete]);
    assert!(observer.texts().is_empty(), "{:?}", observer.texts());
    assert_eq!(parent.tokens_used(), 15_000, "charged once, unpriced");
    assert_eq!(
        (parent.cache_read_tokens_used(), out.cache_read_tokens),
        (0, 0)
    );
    let usages = response_usages(&sink);
    assert_eq!(usages.len(), 1);
    assert_eq!(usages[0].total_tokens, 15_000);
    assert_eq!(
        usages[0].cache_read_tokens, None,
        "pii keeps cache counts out of events"
    );
}
