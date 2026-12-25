//! What an interrupted stream costs.

use super::*;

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

fn is_cancelled(err: &AgentError) -> bool {
    matches!(err, AgentError::Cancelled)
}

/// One attempt whose later 100 + 20 replaces its 40 + 0: snapshots are cumulative per attempt.
fn cumulative_snapshots() -> Vec<Step> {
    vec![
        Step::Attempt,
        Step::Usage(tokens(40, 0, 40)),
        Step::Delta("part"),
        Step::Usage(tokens(100, 20, 120)),
    ]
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

/// (weighted, raw, input, output) spend and cache reads.
type Spend = ((u64, u64, u64, u64), u64);

// Per million tokens: 100 * 10 + 20 * 20 is 0.0014 USD and 150 * 10 is 0.0015; the cache
// hit's 3k fresh input * 10 + 9k reads * 1 + 3k output * 20 is 0.099.
#[rstest::rstest]
#[case::stream_error(
    (cumulative_snapshots(), End::Fail(upstream_reset())), is_upstream_reset,
    ((120, 120, 100, 20), 0), 0.0014, &["part"],
)]
#[case::idle_timeout(
    (cumulative_snapshots(), End::Fail(idle_timeout())), is_idle_timeout,
    ((120, 120, 100, 20), 0), 0.0014, &["part"],
)]
#[case::cancel(
    (cumulative_snapshots(), End::Park), is_cancelled,
    ((120, 120, 100, 20), 0), 0.0014, &["part"],
)]
#[case::stream_error_after_a_retry(
    (retried_then_cut(), End::Fail(upstream_reset())), is_upstream_reset,
    ((270, 270, 250, 20), 0), 0.0014 + 0.0015, &[],
)]
#[case::cancel_after_a_retry(
    (retried_then_cut(), End::Park), is_cancelled,
    ((270, 270, 250, 20), 0), 0.0014 + 0.0015, &[],
)]
#[case::cache_price(
    (vec![Step::Attempt, Step::Usage(cache_hit_usage())], End::Fail(upstream_reset())),
    is_upstream_reset, ((6_900, 15_000, 12_000, 3_000), 9_000), 0.03 + 0.009 + 0.06, &[],
)]
#[tokio::test]
async fn an_unfinished_stream_charges_each_attempts_last_snapshot_once(
    #[case] script: (Vec<Step>, End),
    #[case] is_outcome: fn(&AgentError) -> bool,
    #[case] expected: Spend,
    #[case] expected_usd: f64,
    #[case] texts: &[&str],
) {
    let cancel = matches!(script.1, End::Park);
    let transport = MeteredStreamTransport::new(vec![script]);
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_tools(transport.clone(), sink.clone(), Vec::new());
    let (mut req, parent, observer) = metered_request();
    req.price = Some(CACHE_PRICE);

    let finished = if cancel {
        cancel_once_parked(&agent, &transport, req).await
    } else {
        agent.run("run_test", "n", req).await
    };

    let err = finished.result.expect_err("the stream did not finish");
    assert!(is_outcome(&err), "{err:?}");
    assert_eq!(
        (spend(&parent), parent.cache_read_tokens_used()),
        expected,
        "each attempt charged exactly once"
    );
    assert_cost(&parent, expected_usd);
    assert_eq!(
        llm_lifecycle(&sink),
        ["started", "failed"],
        "one failure pairs the started request"
    );
    assert_eq!(observer.texts(), texts);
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

// 120 tokens against a 100 cap; 100 * 10 + 20 * 20 per million tokens is 0.0014 USD against 0.001.
#[rstest::rstest]
#[case::tokens(BudgetScope::new(100, None, 0, None), BudgetKind::Tokens)]
#[case::cost(BudgetScope::new(0, Some(0.001), 0, None), BudgetKind::Cost)]
#[tokio::test]
async fn a_failed_stream_partial_charge_can_breach_but_keeps_the_transport_error(
    #[case] parent: Arc<BudgetScope>,
    #[case] breached: BudgetKind,
) {
    let transport = MeteredStreamTransport::new(vec![(
        vec![Step::Attempt, Step::Usage(tokens(100, 20, 120))],
        End::Fail(upstream_reset()),
    )]);
    let (mut req, _) = metered_request_under(&parent);
    req.price = Some(CACHE_PRICE);

    let err = agent_with_tools(transport, Arc::new(InMemorySink::new()), Vec::new())
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("the stream failed");

    assert!(is_upstream_reset(&err), "{err:?}");
    assert_eq!(parent.tokens_used(), 120);
    assert_cost(&parent, 0.0014);
    assert_eq!(parent.over_limit(), Some(breached));
}

// Attempt one spends 120 and fails. The winner's 230 is charged once, from the reply's
// usage or, when the reply omits it, from the winner's last snapshot.
#[rstest::rstest]
#[case::reply_reports_usage(Some(tokens(200, 30, 230)))]
#[case::reply_omits_usage(None)]
#[tokio::test]
async fn failed_retry_attempts_are_charged_and_the_winner_is_not_double_counted(
    #[case] reply_usage: Option<Usage>,
) {
    let transport = MeteredStreamTransport::new(vec![(
        vec![
            Step::Attempt,
            Step::Usage(tokens(100, 20, 120)),
            Step::Attempt,
            Step::Delta("Hello "),
            Step::Usage(tokens(150, 0, 150)),
            Step::Delta("there"),
            Step::Usage(tokens(200, 30, 230)),
        ],
        reply_with("Hello there", reply_usage),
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
    // Usage snapshots between deltas leave the text untouched.
    assert_eq!(observer.texts(), ["Hello ", "there"]);
    assert_eq!(out.content, "Hello there");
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
    assert_eq!(spend(&parent), (0, 0, 0, 0));
    assert_eq!(llm_lifecycle(&sink), ["started", "failed"]);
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
