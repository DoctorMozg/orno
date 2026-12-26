//! Recordings of `Promise.race`, where the loser may still be running.

use super::super::tape::Decision;
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum RaceMode {
    Cancel,
    FinishAfterReturn,
    ChargeAfterReturn,
    ProbeBudgetReply,
}

struct RaceAgent {
    sink: Arc<dyn EventSink>,
    mode: RaceMode,
    charged: Notify,
    release_loser: Notify,
    loser_returning: Notify,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for RaceAgent {
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let NodeRequest::Agent(request) = req else {
            panic!("expected agent request");
        };
        let loser = node_id == "lens#1";
        if loser && self.mode == RaceMode::ChargeAfterReturn {
            self.charged.notify_one();
            self.release_loser.notified().await;
        } else if !loser {
            assert_eq!(node_id, "lens#2");
            self.charged.notified().await;
        }
        let (input, output, cost) = if loser { (7, 4, 0.011) } else { (13, 4, 0.017) };
        let budget = request.parent_budget.expect("call budget");
        budget.record_split(input, output);
        // An incurred charge belongs to the call even if it crosses the run cap.
        let _ = budget.charge_tokens(input + output);
        let _ = budget.charge_cost(cost);
        self.sink
            .record(Event::AgentIterationStarted {
                run_id: run_id.to_string(),
                node_id: node_id.to_string(),
                node_kind: "agent".to_string(),
                iteration: 0,
            })
            .await;
        if loser {
            if self.mode != RaceMode::ChargeAfterReturn {
                self.charged.notify_one();
                self.release_loser.notified().await;
            }
            self.loser_returning.notify_one();
        }
        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: json!({
                "output": request.initial_prompt,
                "finish_reason": "stop",
                "total_usage": { "input_tokens": 0, "output_tokens": 0 },
            }),
        })
    }
}

fn tape_race_script(tokens: u64, cost: f64, mode: RaceMode) -> Script {
    let mut limits = budget(2, 30);
    limits["max_total_tokens"] = json!(tokens);
    limits["max_cost_usd"] = json!(cost);
    let mut spec = spec_json(&limits);
    spec["agents"]["lens"]["price"] = json!({
        "input_usd_per_mtok": 1000.0, "output_usd_per_mtok": 1000.0,
    });
    spec["middleware"]["pii"] = email_pii("redact");
    if mode == RaceMode::ProbeBudgetReply {
        return script(
            &spec,
            "let settled = false;
             void ctx.agent.lens('loser');
             void ctx.agent.lens('winner').then(
                 () => { settled = true; }, () => { settled = true; }
             );
             await ctx.cmd.echo([]);
             return settled;",
        );
    }
    script(
        &spec,
        "let settled = false;
         const loser = ctx.agent.lens('loser').then(
             (value) => { settled = true; return value; },
             () => { settled = true; return { text: 'rejected' }; }
         );
         const winner = await Promise.race([loser, ctx.agent.lens('winner')]);
         return { winner: winner.text, settled };",
    )
}

async fn tape_race_recording(
    path: &Path,
    script: &Script,
    published: &Arc<InMemorySink>,
    replay_mode: Option<OnMiss>,
) -> ScriptTape {
    let recorder = if replay_mode.is_none() {
        let header = TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            host: TapeHost::Cli,
            workflow: None,
            script: Some(
                ScriptRef::for_recording(&script.dir.path().join("pipeline.js"), path)
                    .expect("recorded script path"),
            ),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            env: BTreeMap::new(),
            policy_digest: TapeHeader::policy_digest(&script.spec),
            refused: None,
        };
        Some(
            TapeRecorder::create(path, header, published.clone())
                .await
                .expect("recorder"),
        )
    } else {
        None
    };
    ScriptTape {
        recorder,
        replay: replay_mode.map(|mode| ReplayTape::load(path, mode).expect("recording loads")),
    }
}

async fn run_tape_race(
    path: &Path,
    replay_mode: Option<OnMiss>,
    mode: RaceMode,
    limits: (u64, f64),
) -> (Finished, CallUsage, usize) {
    let script = tape_race_script(limits.0, limits.1, mode);
    let published = Arc::new(InMemorySink::new());
    let tape = tape_race_recording(path, &script, &published, replay_mode).await;
    let sink: Arc<dyn EventSink> = match &tape.recorder {
        Some(recorder) => recorder.clone(),
        None => published.clone(),
    };
    let agent = Arc::new(RaceAgent {
        sink: Arc::clone(&sink),
        mode,
        charged: Notify::new(),
        release_loser: Notify::new(),
        loser_returning: Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let mut registry = NodeRegistry::new();
    registry.register("agent", agent.clone());
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig {
            max_parallel_calls: 2,
            ..RunnerConfig::default()
        },
    );
    let inputs = ScriptRunInputs {
        run_id: OVERLAP_RUN_ID.to_string(),
        spec: Arc::new(script.spec.clone()),
        env: BTreeMap::new(),
        clock_ms: OVERLAP_CLOCK_MS,
        plan_value: script.spec.to_plan_value().expect("plan value"),
        tape,
        started_at: Instant::now(),
    };
    let (outcome, spent) = drive_tape_race(&runner, &script.vm, &inputs, &agent, &published).await;
    if let Some(recorder) = &inputs.tape.recorder {
        recorder.finish().await.expect("write tape");
    }
    let events = published
        .snapshot()
        .into_iter()
        .map(|envelope| {
            let mut event = serde_json::to_value(envelope).expect("event envelope");
            event["timestamp"] = json!("<timestamp>");
            event
        })
        .collect();
    (
        Finished { outcome, events },
        spent,
        agent.calls.load(Ordering::SeqCst),
    )
}

async fn drive_tape_race(
    runner: &ScriptRunner,
    vm: &ScriptVm,
    inputs: &ScriptRunInputs,
    agent: &RaceAgent,
    published: &InMemorySink,
) -> (ScriptRunOutcome, CallUsage) {
    let mut driver = Driver::new(runner, inputs);
    let end = if agent.mode == RaceMode::ProbeBudgetReply {
        let end = drive_to_budget_reply_probe(&mut driver, vm).await;
        let finishes: Vec<_> = published
            .snapshot()
            .into_iter()
            .filter_map(|envelope| match envelope.event {
                Event::NodeFinished { node_id, .. } => Some(node_id),
                _ => None,
            })
            .collect();
        assert_eq!(
            finishes,
            ["lens#2"],
            "the loser must finish during teardown"
        );
        let expected = if inputs.tape.replay.is_some() {
            RACE_WINNER_SPEND
        } else {
            RACE_SPEND
        };
        assert_eq!(
            race_spend(&driver.budget),
            expected,
            "spend at the decision boundary"
        );
        end
    } else {
        driver.drive(|params| vm.run(params), inputs, None).await
    };
    if inputs.tape.replay.is_none()
        && matches!(
            agent.mode,
            RaceMode::FinishAfterReturn | RaceMode::ChargeAfterReturn
        )
    {
        assert!(matches!(&end, End::Script(Ok(_), _)));
        agent.release_loser.notify_one();
        // On this current-thread runtime the task returns its result in the
        // same poll that signals; the driver has already stopped taking replies.
        tokio::time::timeout(Duration::from_secs(5), agent.loser_returning.notified())
            .await
            .expect("released loser must finish before teardown");
    }
    driver.cancel_in_flight(&end).await;
    let spent = race_spend(&driver.budget);
    let outcome = runner.outcome_of(
        end,
        driver.settlements.failed.clone(),
        &inputs.spec.middleware.resolve(None),
        false,
    );
    (outcome, spent)
}

fn race_spend(budget: &BudgetScope) -> CallUsage {
    CallUsage {
        total_tokens: budget.tokens_used(),
        input_tokens: budget.input_tokens_used(),
        output_tokens: budget.output_tokens_used(),
        cost_usd: Some(budget.cost_used_usd()),
        ..CallUsage::default()
    }
}

async fn drive_to_budget_reply_probe(driver: &mut Driver<'_>, vm: &ScriptVm) -> End {
    let mut run = vm
        .run(RunParams {
            env: BTreeMap::new(),
            run_id: OVERLAP_RUN_ID.to_string(),
            clock_ms: OVERLAP_CLOCK_MS,
            timeout: Duration::from_secs(30),
            agents: vec!["lens".into()],
            commands: vec!["echo".into()],
            worktrees: false,
        })
        .expect("start probe script");
    for id in ["lens#1", "lens#2"] {
        let Ok(Some(ScriptEvent::Call(call))) =
            tokio::time::timeout(Duration::from_secs(5), run.next()).await
        else {
            panic!("expected call {id}");
        };
        assert_eq!(call.node_id(), id);
        assert!(driver.admit(call).is_none());
    }
    let Ok(Some(ScriptEvent::Call(probe))) =
        tokio::time::timeout(Duration::from_secs(5), run.next()).await
    else {
        panic!("expected probe call");
    };
    assert_eq!(probe.node_id(), "echo#1");

    let mut end = driver.start_ready().await;
    if end.is_none() && !driver.running.tasks.is_empty() {
        let joined = tokio::time::timeout(
            Duration::from_secs(5),
            driver.running.tasks.join_next_with_id(),
        )
        .await
        .expect("a live call must finish")
        .expect("live task");
        end = driver.complete(joined).await;
    }
    // The VM drains jobs between replies. A queued winner reply would run its
    // handler before this probe continues, even if the driver already ended.
    probe.resolve(&Value::Null);
    let result = tokio::time::timeout(Duration::from_secs(5), run.next())
        .await
        .expect("probe must finish");
    let Some(ScriptEvent::Finished(Ok(observed))) = result else {
        panic!("expected the probe's JS result");
    };
    assert_eq!(
        observed,
        Some(json!(false)),
        "winner promise settled before teardown"
    );
    end.expect("the driver must end at the budget decision")
}

async fn assert_race_teardown(loser: RaceMode) {
    let dir = tmp();
    let tape = dir.path().join("race.ndjson");
    let limits = (30, 1.0);
    let finishes = loser != RaceMode::Cancel;
    let (recorded, spend, calls) = run_tape_race(&tape, None, loser, limits).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "winner": "winner", "settled": false }))
    );
    assert_eq!(calls, 2);
    let finish = &recorded.events.last().expect("loser finish")["event"];
    assert_eq!(finish["type"], "node_finished");
    assert_eq!(finish["node_id"], "lens#1");
    assert_eq!(finish["ok"], finishes);
    if !finishes {
        assert_eq!(finish["failure"]["kind"], "cancelled");
    }
    assert_eq!(spend.total_tokens, 28);
    assert_eq!((spend.input_tokens, spend.output_tokens), (20, 8));
    assert!((spend.cost_usd.expect("recorded cost") - 0.028).abs() < 1e-12);

    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    same_stream(&recorded, &offline);
    assert_eq!(replay_spend, spend);
    assert_eq!(offline_calls, 0);

    let tape_entries = entries(&tape);
    let loser = tape_entries
        .iter()
        .find(|entry| entry["node_id"] == "lens#1")
        .expect("loser recorded");
    assert_eq!(loser["result"], "unsettled");
    assert_eq!(
        loser["usage"],
        json!({
            "total_tokens": 11, "input_tokens": 7, "output_tokens": 4, "cost_usd": 0.011,
        })
    );

    let (resumed, _, resumed_calls) =
        run_tape_race(&tape, Some(OnMiss::GoLive), RaceMode::Cancel, limits).await;
    assert!(resumed.outcome.ok, "{:?}", resumed.outcome);
    assert_eq!(resumed.outcome.output, recorded.outcome.output);
    assert_eq!(resumed_calls, 2, "an unanswered call is a resume miss");

    if finishes {
        assert_no_reply_from_terminal_publication(tape_entries, &dir.path().join("early.ndjson"))
            .await;
    }
}

async fn assert_no_reply_from_terminal_publication(mut tape: Vec<Value>, path: &Path) {
    // Move only the two terminal publications. With the loser published first,
    // a synthesized resolution or rejection is observable while JS still waits.
    fn finish_position(entry: &mut Value) -> &mut Value {
        entry["order"]
            .as_array_mut()
            .expect("ordered entry")
            .last_mut()
            .expect("finish position")
    }
    let [_, winner, loser] = tape.as_mut_slice() else {
        panic!("expected header and two completed call entries");
    };
    assert_eq!(winner["node_id"], "lens#2");
    assert_eq!(loser["node_id"], "lens#1");
    std::mem::swap(finish_position(winner), finish_position(loser));
    let mut contents = tape
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    contents.push('\n');
    std::fs::write(path, contents).expect("write tape with the early terminal publication");

    let (offline, _, effects) =
        run_tape_race(path, Some(OnMiss::Fail), RaceMode::Cancel, (30, 1.0)).await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    let finishes: Vec<_> = offline
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished")
        .map(|event| event["node_id"].as_str().expect("node id"))
        .collect();
    assert_eq!(finishes, ["lens#1", "lens#2"]);
    assert_eq!(
        offline.outcome.output,
        Some(json!({ "winner": "winner", "settled": false })),
    );
    assert_eq!(effects, 0);
}

#[tokio::test]
async fn configured_replay_keeps_cancelled_race_loser_pending_and_charges_its_spend() {
    assert_race_teardown(RaceMode::Cancel).await;
}

#[tokio::test]
async fn configured_replay_keeps_a_race_loser_that_finishes_at_teardown_pending() {
    assert_race_teardown(RaceMode::FinishAfterReturn).await;
}

const RACE_WINNER_SPEND: CallUsage = CallUsage {
    total_tokens: 17,
    input_tokens: 13,
    output_tokens: 4,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    raw_total_tokens: None,
    cost_usd: Some(0.017),
};

const RACE_SPEND: CallUsage = CallUsage {
    total_tokens: 28,
    input_tokens: 20,
    output_tokens: 8,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    raw_total_tokens: None,
    cost_usd: Some(0.028),
};

#[rstest::rstest]
#[case::tokens((25, 1.0), BudgetKind::Tokens)]
#[case::cost((30, 0.025), BudgetKind::Cost)]
#[tokio::test]
async fn configured_replay_preserves_budget_decision_before_race_settlement(
    #[case] limits: (u64, f64),
    #[case] kind: BudgetKind,
) {
    let dir = tmp();
    let tape = dir.path().join("breach.ndjson");
    let (recorded, spend, calls) =
        run_tape_race(&tape, None, RaceMode::ProbeBudgetReply, limits).await;
    let (offline, replay_spend, offline_calls) = run_tape_race(
        &tape,
        Some(OnMiss::Fail),
        RaceMode::ProbeBudgetReply,
        limits,
    )
    .await;
    for run in [&recorded, &offline] {
        assert!(
            matches!(
                run.outcome.error.as_ref(),
                Some(RunFailure::BudgetExceeded { budget_kind }) if *budget_kind == kind
            ),
            "expected {kind} breach, got {:?}",
            run.outcome
        );
        assert!(run.outcome.output.is_none());
    }
    assert_eq!(calls, 2);
    assert_eq!(offline_calls, 0);
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
    same_stream(&recorded, &offline);
    let finishes: Vec<_> = recorded
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .filter(|event| event["type"] == "node_finished")
        .map(|event| event["node_id"].as_str().expect("node id"))
        .collect();
    assert_eq!(finishes, ["lens#2", "lens#1"]);

    let tape_entries = entries(&tape);
    let [_, winner, loser] = tape_entries.as_slice() else {
        panic!("expected a header and two call entries");
    };
    assert_eq!(winner["node_id"], "lens#2");
    assert_eq!(
        winner["result"],
        json!({ "budget_exceeded": { "budget_kind": kind } })
    );
    assert_eq!(winner["failure"], Value::Null, "the call itself succeeded");
    assert_eq!(winner["usage"], json!(RACE_WINNER_SPEND));
    assert_eq!(loser["node_id"], "lens#1");
    assert_eq!(loser["result"], "unsettled");
    assert_eq!(loser["failure"]["kind"], "cancelled");

    let mut resume = ReplayTape::load(&tape, OnMiss::GoLive).expect("resume tape loads");
    assert!(matches!(
        resume.decide(
            "lens#2",
            winner["request_hash"].as_str().expect("winner hash"),
            None
        ),
        Decision::Live
    ));
}

#[tokio::test]
async fn configured_replay_stops_the_drive_loop_at_the_recorded_race_budget_breach() {
    let dir = tmp();
    let tape = dir.path().join("drive-breach.ndjson");
    let limits = (25, 1.0);
    let (recorded, spend, calls) = run_tape_race(&tape, None, RaceMode::Cancel, limits).await;
    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;

    for run in [&recorded, &offline] {
        assert!(
            matches!(
                run.outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::Tokens
                })
            ),
            "{:?}",
            run.outcome
        );
        assert!(run.outcome.output.is_none());
        let last = &run.events.last().expect("loser finish")["event"];
        assert_eq!(last["type"], "node_finished");
        assert_eq!(last["node_id"], "lens#1");
        assert_eq!(last["failure"]["kind"], "cancelled");
    }
    same_stream(&recorded, &offline);
    assert_eq!((calls, offline_calls), (2, 0));
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
}

#[rstest::rstest]
#[case::tokens((25, 1.0))]
#[case::cost((30, 0.025))]
#[tokio::test]
async fn configured_replay_keeps_reply_when_race_spend_crosses_cap_after_return(
    #[case] limits: (u64, f64),
) {
    let dir = tmp();
    let tape = dir.path().join("late-spend.ndjson");
    let (recorded, spend, calls) =
        run_tape_race(&tape, None, RaceMode::ChargeAfterReturn, limits).await;
    let (offline, replay_spend, offline_calls) =
        run_tape_race(&tape, Some(OnMiss::Fail), RaceMode::Cancel, limits).await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    assert!(offline.outcome.ok, "{:?}", offline.outcome);
    assert_eq!(
        recorded.outcome.output,
        Some(json!({ "winner": "winner", "settled": false }))
    );
    assert_eq!(calls, 2);
    assert_eq!(offline_calls, 0);
    same_stream(&recorded, &offline);
    assert_eq!(spend, RACE_SPEND);
    assert_eq!(replay_spend, spend);
}
