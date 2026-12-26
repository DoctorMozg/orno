//! Budgets that run out around the admission of a reply.

use super::*;

struct SettlementCharge {
    kind: BudgetKind,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    charged: tokio::sync::Notify,
}

impl SettlementCharge {
    fn new(kind: BudgetKind) -> Self {
        Self {
            kind,
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            charged: tokio::sync::Notify::new(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BudgetBoundary {
    BeforeCommit,
    WhileWaitingForCapacity,
    AtFifoEntry,
    AfterAdmission,
}

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for SettlementCharge {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        if id != "helper#2" {
            return SettlementFixture.execute(run_id, id, request).await;
        }
        let orno_core::node::NodeRequest::Agent(agent) = request else {
            panic!("expected the sibling agent");
        };
        let budget = agent.parent_budget.expect("sibling shares the run budget");
        self.started.notify_one();
        self.release.notified().await;
        let charge = match self.kind {
            BudgetKind::Tokens => budget.charge_tokens(2),
            BudgetKind::Cost => budget.charge_cost(2.0),
            kind => panic!("no sibling charge for {kind}"),
        };
        assert_eq!(charge, Err(self.kind));
        self.charged.notify_one();
        // The budget breach is observable before the sibling returns to the driver.
        std::future::pending().await
    }
}

#[tokio::test]
async fn sdk_settlement_token_charge_before_admission_withholds_reply() {
    assert_settlement_budget(BudgetKind::Tokens, BudgetBoundary::BeforeCommit).await;
}

#[tokio::test]
async fn sdk_settlement_cost_charge_before_admission_withholds_reply() {
    assert_settlement_budget(BudgetKind::Cost, BudgetBoundary::WhileWaitingForCapacity).await;
}

#[tokio::test]
async fn sdk_settlement_deadline_before_admission_withholds_reply() {
    assert_settlement_budget(BudgetKind::WallClock, BudgetBoundary::AtFifoEntry).await;
}

#[tokio::test]
async fn sdk_settlement_admission_survives_later_token_charge() {
    assert_settlement_budget(BudgetKind::Tokens, BudgetBoundary::AfterAdmission).await;
}

#[tokio::test]
async fn sdk_settlement_admission_survives_later_cost_charge() {
    assert_settlement_budget(BudgetKind::Cost, BudgetBoundary::AfterAdmission).await;
}

#[tokio::test]
async fn sdk_settlement_admission_survives_later_deadline() {
    assert_settlement_budget(BudgetKind::WallClock, BudgetBoundary::AfterAdmission).await;
}

async fn assert_settlement_budget(kind: BudgetKind, boundary: BudgetBoundary) {
    let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let charge = Arc::new(SettlementCharge::new(kind));
    let wall_clock = kind == BudgetKind::WallClock;
    let timeout_secs = if wall_clock { 2 } else { 10 };
    let (runner, inputs) = budgeted_settlement_runner(
        sink.clone(),
        redactor.clone(),
        &json!({"max_agent_calls": 2, "timeout_secs": timeout_secs,
            "max_total_tokens": 1, "max_cost_usd": 1.0}),
        charge.clone(),
    );
    let deadline = inputs.started_at + Duration::from_secs(timeout_secs);
    out.set_deadline(deadline);
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    redactor.register("longer-seed-that-keeps-the-fixture-delta-buffered-until-settlement");
    let (call, in_flight) = prepare_settlement_call(&out, &redactor, true, settlement.clone());
    events.send(ScriptEvent::Call(call)).expect("send call");
    if !wall_clock {
        queue_budget_sibling(&events, settlement);
    }
    let mut run =
        std::pin::pin!(runner.run_with(inputs, |_| { Ok(ScriptRun::external(incoming)) }));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("completed call");
    assert_eq!(candidate.reply().id, fixture_id(41));
    assert!(candidate.reply().ok);
    if !wall_clock {
        beside(run.as_mut(), "run", charge.started.notified()).await;
    }
    tokio::time::timeout(STEP_BOUND, first_flush)
        .await
        .expect("writer starts")
        .expect("first flush held");
    // Keep the driver unpolled so only admission can veto.
    let breach = wait_for_budget_breach(&charge, deadline);
    commit_around_budget(
        boundary,
        BudgetAdmission {
            sink: &sink,
            redactor: &redactor,
            in_flight,
            candidate,
        },
        breach,
    )
    .await;
    resume.send(()).expect("resume writer");
    assert_run_budget_result(run, kind).await;
    assert_settlement_budget_frames(
        &drain_captured_frames(&out, &captured),
        Some(kind),
        boundary == BudgetBoundary::AfterAdmission,
    );
}

async fn wait_for_budget_breach(charge: &SettlementCharge, deadline: tokio::time::Instant) {
    if charge.kind == BudgetKind::WallClock {
        tokio::time::sleep_until(deadline).await;
    } else {
        charge.release.notify_one();
        tokio::time::timeout(STEP_BOUND, charge.charged.notified())
            .await
            .expect("sibling crosses limit");
    }
}

async fn assert_run_budget_result(run: impl Future<Output = ScriptRunOutcome>, kind: BudgetKind) {
    let outcome = tokio::time::timeout(STEP_BOUND, run)
        .await
        .expect("finish run");
    assert!(
        matches!(outcome.error, Some(RunFailure::BudgetExceeded { budget_kind }) if budget_kind == kind),
        "{outcome:?}"
    );
}

struct BudgetAdmission<'a> {
    sink: &'a Arc<SdkEventSink>,
    redactor: &'a Arc<Redactor>,
    in_flight: InFlight,
    candidate: ExternalSettlement,
}

async fn commit_around_budget(
    boundary: BudgetBoundary,
    admission: BudgetAdmission<'_>,
    breach: impl Future<Output = ()>,
) {
    let BudgetAdmission {
        sink,
        redactor,
        mut in_flight,
        candidate,
    } = admission;
    match boundary {
        BudgetBoundary::BeforeCommit => {
            let slot = settlement_slot(sink).await;
            breach.await;
            in_flight
                .commit_reply(slot, redactor, candidate)
                .expect("retire after breach");
        },
        BudgetBoundary::WhileWaitingForCapacity => {
            let slot = reserve_after_checkpoint(sink, breach).await;
            in_flight
                .commit_reply(slot, redactor, candidate)
                .expect("retire after capacity wait");
        },
        BudgetBoundary::AtFifoEntry => {
            commit_across_deadline(in_flight, sink, redactor, candidate).await;
        },
        BudgetBoundary::AfterAdmission => {
            let slot = settlement_slot(sink).await;
            in_flight
                .commit_reply(slot, redactor, candidate)
                .expect("commit before breach");
            let mut receipt = std::pin::pin!(in_flight.wait_written());
            assert!(
                std::future::poll_fn(|cx| Poll::Ready(receipt.as_mut().poll(cx)))
                    .await
                    .is_pending(),
                "the accepted reply must still be blocked on flush"
            );
            breach.await;
        },
    }
}

fn queue_budget_sibling(
    events: &mpsc::UnboundedSender<ScriptEvent>,
    settlement: mpsc::UnboundedSender<ExternalSettlement>,
) {
    let sibling = HostCall::external_with_settlement(
        fixture_id(42),
        CallRequest {
            kind: HostKind::Agent,
            name: "helper".into(),
            seq: 2,
            payload: json!({"prompt": "charge the shared budget"}),
            metadata: orno_core::events::CallMetadata::default(),
        },
        settlement,
    )
    .expect("sibling call");
    events
        .send(ScriptEvent::Call(sibling))
        .expect("send sibling");
}

/// Holds the reply window on its own thread until the sender resumes or drops.
fn hold_reply_window(window: Arc<ReplyWindow>) -> std::sync::mpsc::Sender<()> {
    let (resume, paused) = std::sync::mpsc::channel();
    let (locked, held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _phase = window.hold_lock();
        locked.send(()).expect("test waits for the reply window");
        let _ = paused.recv();
    });
    held.recv_timeout(STEP_BOUND).expect("reply window held");
    resume
}

async fn commit_across_deadline(
    mut in_flight: InFlight,
    sink: &Arc<SdkEventSink>,
    redactor: &Arc<Redactor>,
    candidate: ExternalSettlement,
) {
    let deadline = sink.out.deadline().expect("shared run deadline");
    let out = sink.out.clone();
    // The commit locks the queue, then the reply window, and only then checks the deadline.
    let resume = hold_reply_window(Arc::clone(&in_flight.reply_window));
    let sink = sink.clone();
    let redactor = redactor.clone();
    let commit = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(async {
            let slot = settlement_slot(&sink).await;
            in_flight.commit_reply(slot, &redactor, candidate)
        })
    });
    // The writer is parked in its flush, so only the commit can hold the queue.
    tokio::time::timeout_at(deadline, async {
        while !sdk_out::tests::queue_is_locked(&out) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("settlement must reach FIFO admission before the run deadline");
    // The timeout polls the probe first, so a late probe can still succeed.
    assert!(
        tokio::time::Instant::now() < deadline,
        "settlement reached FIFO admission after the run deadline"
    );
    tokio::time::sleep_until(deadline).await;
    assert!(tokio::time::Instant::now() >= deadline);
    resume.send(()).expect("resume FIFO admission");
    tokio::time::timeout(STEP_BOUND, commit)
        .await
        .expect("settlement ends")
        .expect("settlement thread")
        .expect("retire after the deadline");
}

/// `kind` is the run budget breached, `None` for a run that ends within it.
fn assert_settlement_budget_frames(
    frames: &[Value],
    kind: Option<BudgetKind>,
    admitted_first: bool,
) {
    let terminal: Vec<_> = frames
        .iter()
        .filter(|frame| {
            let event = &frame["event"]["event"];
            matches!(frame["type"].as_str(), Some("reply" | "delta"))
                || event["type"] == "run_finished"
                || (event["type"] == "node_finished" && event["node_id"] == "helper#1")
        })
        .collect();
    let (node, summary) = if admitted_first {
        let [node, tail, reply, summary] = terminal.as_slice() else {
            panic!("expected node, tail, reply and run summary: {terminal:?}");
        };
        assert_eq!(tail["type"], "delta");
        assert_eq!(tail["id"], 41);
        assert_eq!(tail["node_id"], "helper#1");
        assert_eq!(tail["text"], LATE_SETTLEMENT_TOKEN);
        assert_eq!(reply["type"], "reply");
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["text"], "fixture reply");
        (node, summary)
    } else {
        let [node, summary] = terminal.as_slice() else {
            panic!(
                "expected node and run summary with no reply or delta after breach: {terminal:?}"
            );
        };
        (node, summary)
    };
    let node = &node["event"]["event"];
    assert_eq!(node["type"], "node_finished");
    assert_eq!(node["node_id"], "helper#1");
    assert_eq!(node["ok"], true);
    let summary = &summary["event"]["event"];
    assert_eq!(summary["type"], "run_finished");
    assert_eq!(summary["ok"], kind.is_none());
    match kind {
        Some(kind) => assert_eq!(
            summary["error"],
            json!({"kind": "budget_exceeded", "budget_kind": kind})
        ),
        None => assert!(
            summary.get("error").is_none(),
            "the run must not breach on raw tokens: {summary}"
        ),
    }
    assert!(
        !summary["failed_nodes"]
            .as_array()
            .unwrap()
            .contains(&json!("helper#1"))
    );
}

/// Answers once released with 12k prompt (`cache_reads` of them cached) and 3k completion tokens.
struct CacheHitTransport {
    cache_reads: u32,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl orno_core::llm::LlmTransport for CacheHitTransport {
    async fn complete(
        &self,
        _req: orno_core::llm::LlmRequest,
    ) -> Result<orno_core::llm::LlmResponse, orno_core::error::LlmError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(orno_core::llm::LlmResponse {
            content: "sibling reply".into(),
            finish_reason: Some("stop".into()),
            usage: Some(orno_core::llm::Usage {
                input_tokens: 12_000,
                output_tokens: 3_000,
                total_tokens: 15_000,
                cache_read_tokens: Some(self.cache_reads),
                ..Default::default()
            }),
            ..orno_core::llm::LlmResponse::default()
        })
    }
}

/// Runs the sibling `helper#2` through the real agent loop and executor, so its
/// usage is weighted and charged by production code, then holds it open.
struct WeightedSibling {
    transport: Arc<CacheHitTransport>,
    breaches: bool,
    run_budget: std::sync::Mutex<Option<Arc<orno_core::agent::BudgetScope>>>,
    result: std::sync::Mutex<
        Option<Result<orno_core::node::NodeResponse, orno_core::error::NodeError>>,
    >,
    charged: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl orno_core::node::NodeExecutor for WeightedSibling {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        request: orno_core::node::NodeRequest,
    ) -> Result<orno_core::node::NodeResponse, orno_core::error::NodeError> {
        if id != "helper#2" {
            return SettlementFixture.execute(run_id, id, request).await;
        }
        let orno_core::node::NodeRequest::Agent(agent) = &request else {
            panic!("expected the sibling agent");
        };
        *self.run_budget.lock().unwrap() = agent.parent_budget.clone();
        let transport: Arc<dyn orno_core::llm::LlmTransport> = self.transport.clone();
        let agent =
            orno_core::agent::LoopAgent::with_defaults(transport, Arc::new(InMemorySink::new()));
        let executor = orno_core::node::AgentExecutor::from_agent(Arc::new(agent));
        let result = executor.execute(run_id, id, request).await;
        // Checked by the test after the wake-up, so a wrong result fails with its own message.
        *self.result.lock().unwrap() = Some(result);
        self.charged.notify_one();
        // Held open so only the run budget, not this call's settlement, ends the run.
        std::future::pending().await
    }
}

impl WeightedSibling {
    /// `weighted` is the run's token spend once the sibling has charged.
    fn assert_charged(&self, weighted: u64) {
        let run_budget = self.run_budget.lock().unwrap().clone();
        let run_budget = run_budget.expect("the sibling shares the run budget");
        assert_eq!(
            run_budget.tokens_used(),
            weighted,
            "the run's weighted spend"
        );
        let result = self.result.lock().unwrap().take();
        let result = result.expect("the sibling recorded its result");
        if self.breaches {
            let Err(orno_core::error::NodeError::Execution { source, .. }) = result else {
                panic!("the sibling must breach the run token budget: {result:?}");
            };
            assert!(
                matches!(
                    source.downcast_ref::<orno_core::AgentError>(),
                    Some(orno_core::AgentError::BudgetExceeded {
                        kind: BudgetKind::Tokens
                    })
                ),
                "{source:?}"
            );
        } else {
            assert!(result.is_ok(), "the weighted spend fits: {result:?}");
        }
    }
}

// 12k prompt + 3k completion is 15k raw against the 10k run cap. Cache reads weigh a
// tenth of the input price: 9k weigh 900, so the sibling spends 6.9k and fits; 3k weigh
// 300, so 12.3k breaches, before the candidate's admission or after it.
#[tokio::test]
async fn sdk_settlement_weighted_token_charge_governs_admission() {
    for (cache_reads, boundary, breaches, weighted) in [
        (9_000, BudgetBoundary::BeforeCommit, false, 6_900),
        (3_000, BudgetBoundary::BeforeCommit, true, 12_300),
        (3_000, BudgetBoundary::AfterAdmission, true, 12_300),
    ] {
        assert_weighted_settlement(cache_reads, boundary, breaches, weighted).await;
    }
}

/// Streams the candidate `helper#1` while the queued cache-hit sibling `helper#2` charges.
async fn assert_weighted_settlement(
    cache_reads: u32,
    boundary: BudgetBoundary,
    breaches: bool,
    weighted: u64,
) {
    let (out, captured, first_flush, resume) = PausedSettlementWriter::start();
    let sink = event_sink(out.clone());
    let redactor = Arc::new(Redactor::default());
    let sibling = Arc::new(WeightedSibling {
        transport: Arc::new(CacheHitTransport {
            cache_reads,
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }),
        breaches,
        run_budget: std::sync::Mutex::new(None),
        result: std::sync::Mutex::new(None),
        charged: tokio::sync::Notify::new(),
    });
    let (runner, inputs) =
        weighted_settlement_runner(sink.clone(), redactor.clone(), sibling.clone());
    let (events, incoming) = mpsc::unbounded_channel();
    let (settlement, mut candidates) = mpsc::unbounded_channel();
    redactor.register("longer-seed-that-keeps-the-fixture-delta-buffered-until-settlement");
    let (call, in_flight) = prepare_settlement_call(&out, &redactor, true, settlement.clone());
    events.send(ScriptEvent::Call(call)).expect("send call");
    queue_budget_sibling(&events, settlement);
    let mut run =
        std::pin::pin!(runner.run_with(inputs, |_| { Ok(ScriptRun::external(incoming)) }));
    let candidate = beside(run.as_mut(), "run", candidates.recv())
        .await
        .expect("completed call");
    assert_eq!(candidate.reply().id, fixture_id(41));
    assert!(candidate.reply().ok);
    beside(run.as_mut(), "run", sibling.transport.started.notified()).await;
    tokio::time::timeout(STEP_BOUND, first_flush)
        .await
        .expect("writer starts")
        .expect("first flush held");
    let charge = async {
        sibling.transport.release.notify_one();
        tokio::time::timeout(STEP_BOUND, sibling.charged.notified())
            .await
            .expect("sibling charges its usage");
    };
    let admission = BudgetAdmission {
        sink: &sink,
        redactor: &redactor,
        in_flight,
        candidate,
    };
    commit_around_budget(boundary, admission, charge).await;
    sibling.assert_charged(weighted);
    resume.send(()).expect("resume writer");
    let frames = || drain_captured_frames(&out, &captured);
    assert_weighted_end(run, &events, frames, breaches, boundary).await;
}

async fn assert_weighted_end(
    run: impl Future<Output = ScriptRunOutcome>,
    events: &mpsc::UnboundedSender<ScriptEvent>,
    frames: impl FnOnce() -> Vec<Value>,
    breaches: bool,
    boundary: BudgetBoundary,
) {
    if breaches {
        assert_run_budget_result(run, BudgetKind::Tokens).await;
    } else {
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("finish after the admitted reply");
        let finished = tokio::time::timeout(STEP_BOUND, run)
            .await
            .expect("finish run");
        assert!(finished.error.is_none(), "{finished:?}");
    }
    assert_settlement_budget_frames(
        &frames(),
        breaches.then_some(BudgetKind::Tokens),
        !breaches || boundary == BudgetBoundary::AfterAdmission,
    );
}

fn weighted_settlement_runner(
    sink: Arc<dyn EventSink>,
    redactor: Arc<Redactor>,
    executor: Arc<dyn orno_core::node::NodeExecutor>,
) -> (ScriptRunner, ScriptRunInputs) {
    let plan = json!({
        "budget": {"max_agent_calls": 2, "timeout_secs": 10, "max_total_tokens": 10_000},
        "agents": {"helper": {"model": "m", "provider": "openai", "allowed_tools": [],
            "price": {"input_usd_per_mtok": 10.0, "output_usd_per_mtok": 20.0,
                "cache_read_usd_per_mtok": 1.0},
            "policy": {"max_iterations": 1, "max_total_tokens": 1_000_000, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}}}
    });
    let inputs = ScriptRunInputs {
        run_id: "run_test".into(),
        spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: tokio::time::Instant::now(),
    };
    let mut registry = NodeRegistry::new();
    registry.register("agent", executor);
    let runner = ScriptRunner::new(sink, Arc::new(registry), redactor, RunnerConfig::default());
    (runner, inputs)
}
