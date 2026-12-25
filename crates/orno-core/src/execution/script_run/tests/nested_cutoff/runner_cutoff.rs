//! The runner stops while a child still has events to publish.

use super::*;

#[derive(Clone, Copy)]
enum RunnerCutoff {
    CancelCall,
    CallTimeout,
    RunTimeout,
}

fn backpressured_runner(
    sink: Arc<dyn EventSink>,
    budget_secs: u64,
) -> (ScriptRunner, ScriptRunInputs) {
    let mut spec = fixture().spec.to_plan_value().expect("plan serializes");
    spec["budget"] = budget(2, budget_secs);
    spec["agents"]["witness"] = agent_cfg(Some("witness"));
    spec["agents"]["leaf"]["model"] = json!("fixture-leaf");
    spec["agents"]["leaf"]["allowed_tools"] = json!([]);
    let script = script(&spec, "return null;");
    let transport = FakeTransport::new(|req| {
        let tool = match req.system.as_deref() {
            Some("root") => "subagent_middle",
            Some("middle") => "subagent_leaf",
            Some("leaf") => return Err(LlmError::Rejected("synthetic leaf failure".into())),
            Some("witness") => return Ok(text_reply("slot available")),
            other => panic!("unexpected request: {other:?}"),
        };
        Ok(LlmResponse::tool_calls(vec![OrnoChatToolCall {
            call_id: tool.into(),
            fn_name: tool.into(),
            fn_arguments: json!({"prompt": "delegate"}),
        }]))
    });
    let (agent, middleware) = test_loop_agent(transport, &sink, &script.spec, vec![]);
    let mut registry = NodeRegistry::new();
    registry.register(
        "agent",
        Arc::new(AgentExecutor::from_agent(agent).with_middleware(middleware)),
    );
    let runner = ScriptRunner::new(
        sink,
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig {
            max_parallel_calls: 1,
            ..RunnerConfig::default()
        },
    );
    let inputs = ScriptRunInputs {
        run_id: "run_test".into(),
        spec: Arc::new(script.spec),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: spec,
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    (runner, inputs)
}

#[rstest::rstest]
#[case::explicit_cancel(RunnerCutoff::CancelCall, "cancelled")]
#[case::call_timeout(RunnerCutoff::CallTimeout, "timed_out")]
#[case::run_timeout(RunnerCutoff::RunTimeout, "cancelled")]
#[tokio::test]
async fn repair2_runner_cutoff_preserves_a_backpressured_child_terminal(
    #[case] cutoff: RunnerCutoff,
    #[case] reply_kind: &str,
) {
    let run_timeout = matches!(cutoff, RunnerCutoff::RunTimeout);
    let budget_secs = if run_timeout { 2 } else { 20 };
    let sink = Arc::new(HoldingSink::before(
        |event| matches!(event, Event::LlmRequestFailed { model, .. } if model == "fixture-leaf"),
    ));
    let (runner, inputs) = backpressured_runner(sink.clone(), budget_secs);
    let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
    let (replies, mut reply) = tokio::sync::mpsc::unbounded_channel();
    let (handle, signal) = crate::agent::cancel_pair();
    let mut call = sdk_lens_call(1, 1, &replies).with_controls(crate::node::CallControls {
        cancel: Some(signal),
        ..crate::node::CallControls::default()
    });
    if matches!(cutoff, RunnerCutoff::CallTimeout) {
        call.payload["timeout_secs"] = json!(1);
    }
    events.send(ScriptEvent::Call(call)).expect("queue call");
    let host = async {
        sink.entered.notified().await;
        if !matches!(cutoff, RunnerCutoff::CallTimeout) {
            handle.cancel();
        }
        if run_timeout {
            tokio::time::pause();
            // The driver drops the script receiver when it takes the run cutoff.
            events.closed().await;
            sink.release.notify_one();
            return None;
        }
        let mut witness = sdk_lens_call(2, 1, &replies);
        witness.name = "witness".into();
        events
            .send(ScriptEvent::Call(witness))
            .expect("queue witness");
        let progress = tokio::time::timeout(Duration::from_secs(3), reply.recv()).await;
        sink.release.notify_one();
        let answers = if matches!(&progress, Ok(Some(answer)) if answer.id == fixture_id(2)) {
            let answer = reply
                .recv()
                .await
                .expect("affected node replied after release");
            let published = sink.events.snapshot().iter().any(|entry| {
                matches!(
                    &entry.event, Event::NodeFinished { node_id, .. } if node_id == "lens#1"
                )
            });
            Some((answer, published))
        } else {
            None
        };
        events
            .send(ScriptEvent::Finished(Ok(None)))
            .expect("end the call driver");
        Some((progress, answers))
    };
    let (outcome, answer) = tokio::time::timeout(Duration::from_secs(8), async {
        tokio::join!(
            biased;
            runner.run_with(inputs, |_| Ok(ScriptRun::external(receiver))),
            host
        )
    })
    .await
    .expect("runner and finite sink gate settle");

    if let Some((progress, answers)) = answer {
        let witness = progress
            .expect("a second call must get the sole execution slot while publication is held")
            .expect("the driver answers the witness");
        assert_eq!(
            witness.id,
            fixture_id(2),
            "the affected reply waits for terminal publication"
        );
        assert!(witness.ok, "{witness:?}");
        assert_eq!(witness.value["text"], "slot available");
        let (answer, published) = answers.expect("affected reply and publication");
        assert!(published, "node publication precedes its reply");
        assert_eq!(answer.id, fixture_id(1));
        assert!(!answer.ok);
        assert_eq!(answer.value["kind"], reply_kind);
        assert!(outcome.ok, "{outcome:?}");
    } else {
        assert!(
            matches!(
                outcome.error,
                Some(RunFailure::BudgetExceeded {
                    budget_kind: BudgetKind::WallClock
                })
            ),
            "{outcome:?}"
        );
    }
    assert_leaf_terminal_order(&sink.events.snapshot());
}

fn assert_leaf_terminal_order(events: &[crate::events::EventEnvelope]) {
    assert_eq!(
        failed_descendant_lifecycle(events, "run_test", "lens#1"),
        [
            ("start", "middle", 1),
            ("start", "leaf", 2),
            ("failure", "leaf", 2),
            ("failure", "middle", 1),
        ]
    );
    let terminal_order: Vec<_> = events
        .iter()
        .filter_map(|entry| match &entry.event {
            Event::LlmRequestStarted {
                run_id,
                node_id,
                model,
                ..
            } if model == "fixture-leaf" => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                Some("leaf LLM start")
            },
            Event::LlmRequestFailed {
                run_id,
                node_id,
                model,
                ..
            } if model == "fixture-leaf" => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "lens#1"));
                Some("leaf LLM failure")
            },
            Event::SubagentFailed { child_agent, .. } if child_agent == "leaf" => Some("leaf"),
            Event::SubagentFailed { child_agent, .. } if child_agent == "middle" => Some("middle"),
            Event::NodeFinished {
                node_id, ok: false, ..
            } if node_id == "lens#1" => Some("node"),
            Event::RunFinished { .. } => Some("run"),
            _ => None,
        })
        .collect();
    assert_eq!(
        terminal_order,
        [
            "leaf LLM start",
            "leaf LLM failure",
            "leaf",
            "middle",
            "node",
            "run"
        ]
    );
}

#[tokio::test]
async fn cutoff_releases_each_nested_failure_once_after_the_callback_is_refused() {
    let script = fixture();
    let transport = model();
    let (hub, mut calls) = CallbackHub::new();
    let lookup =
        CallbackToolHandler::new("lookup", &script.spec.callback_tools["lookup"], hub.clone());
    let sink = Arc::new(InMemorySink::new());
    let event_sink: Arc<dyn EventSink> = sink.clone();
    let (agent, middleware) = test_loop_agent(
        transport.clone(),
        &event_sink,
        &script.spec,
        vec![Arc::new(lookup)],
    );
    let settled = Arc::new(Notify::new());
    let root = Arc::new(ObservedRootAgent {
        inner: agent,
        settled: settled.clone(),
    });
    let (run, inputs) = TestRun::new(
        &script,
        transport,
        RunnerConfig::default(),
        TapeSetup {
            agent_executor: Some(Arc::new(
                AgentExecutor::from_agent(root).with_middleware(middleware),
            )),
            ..TapeSetup::default()
        },
    )
    .await;

    let host = async {
        let call = calls.recv().await.expect("the leaf queues a callback");
        assert_eq!(call.agent_node_id, "lens#1");
        let cutoff = hub.close_dispatch();
        settled.notified().await;
        assert_eq!(
            failed_descendant_lifecycle(&sink.snapshot(), "run_test", "lens#1"),
            [("start", "middle", 1), ("start", "leaf", 2)],
        );
        cutoff.seal_admission();
        cutoff.release().await;
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(run.runner.run(&script.vm, inputs), host)
    })
    .await
    .expect("cutoff settles");
    assert!(outcome.ok, "{:?}", outcome.error);
    assert_eq!(outcome.output, Some(json!("executor_error")));
    let events = sink.snapshot();
    assert_eq!(
        failed_descendant_lifecycle(&events, "run_test", "lens#1"),
        [
            ("start", "middle", 1),
            ("start", "leaf", 2),
            ("failure", "leaf", 2),
            ("failure", "middle", 1),
        ]
    );
    assert_paired_agent_replies(&events, "run_test", "lens#1", 3);
}
