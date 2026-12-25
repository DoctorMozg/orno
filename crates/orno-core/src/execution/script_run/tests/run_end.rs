//! How a run starts and ends: exceptions, budgets and the wall clock.

use super::*;

fn event_types(done: &Finished) -> Vec<(String, String)> {
    done.events
        .iter()
        .map(|e| {
            (
                e["event"]["type"].as_str().unwrap_or_default().to_string(),
                e["event"]["node_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_throw_fails_the_run_with_message_and_stack() {
    let s = script(
        &spec_json(&budget(4, 30)),
        "await ctx.cmd.echo([\"before\"]); throw new Error(\"boom\");",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok);
    match &done.outcome.error {
        Some(RunFailure::Exception { message, .. }) => {
            assert!(message.contains("boom"), "{message}");
        },
        other => panic!("expected an exception, got {other:?}"),
    }
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn too_many_agent_calls_end_the_run() {
    let s = script(
        &spec_json(&budget(1, 30)),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return \"unreachable\";",
    );
    let transport = FakeTransport::echo();

    let done = run_script(&s, transport.clone(), 4).await;

    assert!(!done.outcome.ok);
    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::AgentCalls
        })
    ));
    assert_eq!(transport.prompts(), ["one"], "the second call never starts");
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn too_many_command_calls_end_the_run() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 1, "max_cmd_calls": 1, "timeout_secs": 30 })),
        "await ctx.cmd.echo(); await ctx.cmd.echo(); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::CmdCalls
        })
    ));
}

#[tokio::test]
async fn the_token_budget_spans_calls() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 5, "max_total_tokens": 20, "timeout_secs": 30 })),
        "await ctx.agent.lens(\"one\"); await ctx.agent.lens(\"two\"); return 1;",
    );

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok, "{:?}", done.outcome);
    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::Tokens
            })
        ),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn an_endless_loop_hits_the_wall_clock_limit() {
    let s = script(&spec_json(&budget(1, 1)), "while (true) {}");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(matches!(
        done.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
    insta::assert_yaml_snapshot!(with_redacted_orno_version(&done.events));
}

#[tokio::test]
async fn time_spent_before_the_script_counts_against_the_wall_clock() {
    let s = script(&spec_json(&budget(1, 5)), "return 1;");
    let setup = TapeSetup {
        started_at: Instant::now().checked_sub(Duration::from_secs(6)),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 4, setup).await;

    assert!(
        matches!(
            done.outcome.error,
            Some(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock
            })
        ),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn a_value_json_cannot_hold_fails_the_run() {
    let s = script(&spec_json(&budget(4, 30)), "return { f() {} , n: 1n };");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    assert!(!done.outcome.ok);
    assert!(
        matches!(done.outcome.error, Some(RunFailure::InvalidOutput { .. })),
        "{:?}",
        done.outcome.error
    );
}

#[tokio::test]
async fn run_started_opens_and_run_finished_closes_the_stream() {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let types = event_types(&done);
    assert_eq!(types.first().map(|t| t.0.as_str()), Some("run_started"));
    assert_eq!(types.last().map(|t| t.0.as_str()), Some("run_finished"));
    assert_eq!(done.outcome.output, Some(json!(1)));
}

#[tokio::test]
async fn shared_exception_uses_pipeline_policy_or_metadata_only() {
    let mut spec = spec_json(&budget(4, 30));
    let body = format!(
        "throw new Error('safe context ' + {});",
        json!(CONTACT_CANARY)
    );
    spec["middleware"]["pii"] = email_pii("redact");
    let global = run_script(&script(&spec, &body), FakeTransport::echo(), 1).await;
    let Some(RunFailure::Exception {
        message,
        stack_tail,
    }) = &global.outcome.error
    else {
        panic!("expected a sanitized exception: {:?}", global.outcome);
    };
    assert!(
        message.contains("safe context [REDACTED:EMAIL]"),
        "{message}"
    );
    assert!(!stack_tail.contains(CONTACT_CANARY), "{stack_tail}");
    assert!(!json!(global.events).to_string().contains(CONTACT_CANARY));

    spec.as_object_mut()
        .expect("spec object")
        .remove("middleware");
    spec["agents"]["lens"]["middleware"]["pii"]["fields"] = json!([
        { "id": "agent-private", "pointer": "/privateContact", "action": "redact" }
    ]);
    let s = script(
        &spec,
        "const answer = await ctx.agent.lens('private case');
         throw new Error(JSON.stringify({ privateContact: answer.text + '-fixture' }));",
    );
    let transport = FakeTransport::new(|_| Ok(text_reply("opaque-host")));
    let agent_only = run_script(&s, transport.clone(), 1).await;
    assert!(!agent_only.outcome.ok);
    assert_eq!(transport.prompts(), ["private case"]);
    let Some(RunFailure::Exception {
        message,
        stack_tail,
    }) = &agent_only.outcome.error
    else {
        panic!("expected exception metadata: {:?}", agent_only.outcome);
    };
    assert_eq!(
        message,
        "script exception details omitted by privacy policy"
    );
    assert!(stack_tail.is_empty());
    let finished = &agent_only.events.last().expect("terminal event")["event"];
    assert_eq!(finished["type"], "run_finished");
    assert_eq!(finished["ok"], false);
    assert_eq!(finished["error"]["kind"], "exception");
    assert_eq!(finished["error"]["message"], message.as_str());
    assert_eq!(finished["error"]["stack_tail"], "");
    for surface in [json!(agent_only.outcome.error), json!(agent_only.events)] {
        let rendered = surface.to_string();
        assert!(!rendered.contains(FIELD_CANARY), "{rendered}");
        assert!(!rendered.contains("privateContact"), "{rendered}");
    }
}

#[tokio::test]
async fn run_started_carries_the_orno_core_version() {
    let s = script(&spec_json(&budget(4, 30)), "return 1;");

    let done = run_script(&s, FakeTransport::echo(), 4).await;

    let started = &done.events.first().expect("events")["event"];
    assert_eq!(started["type"], "run_started");
    assert_eq!(started["orno_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(done.events.first().expect("events")["schema_version"], 10);
}

#[test]
fn failure_shaper_formats_exception_without_runner() {
    use super::super::outcomes::FailureShaper;

    let redactor = Redactor::default();
    redactor.register("shaper-secret-token");
    let shaper = FailureShaper::new(&redactor, 256);
    let defaults = ResolvedMiddleware::default();

    let failure = shaper.script_failure(
        ScriptError::Exception {
            message: "failed with shaper-secret-token".into(),
            stack: (0..12)
                .map(|idx| format!("frame-{idx}"))
                .collect::<Vec<_>>()
                .join("\n"),
        },
        None,
        &defaults,
        false,
    );
    let RunFailure::Exception {
        message,
        stack_tail,
    } = failure
    else {
        panic!("expected exception failure, got {failure:?}");
    };
    assert!(!message.contains("shaper-secret-token"), "{message}");
    assert_eq!(stack_tail.lines().count(), 8);
    assert!(stack_tail.starts_with("frame-4"));

    let omitted = shaper.script_failure(
        ScriptError::Exception {
            message: "private".into(),
            stack: "frame-0".into(),
        },
        None,
        &defaults,
        true,
    );
    assert!(matches!(
        omitted,
        RunFailure::Exception { ref message, ref stack_tail }
            if message == "script exception details omitted by privacy policy"
                && stack_tail.is_empty()
    ));
}

#[derive(Default)]
struct StandaloneOrderTracker {
    steps: Mutex<Vec<&'static str>>,
}

#[async_trait::async_trait]
impl EventSink for StandaloneOrderTracker {
    async fn record(&self, event: Event) {
        if matches!(event, Event::RunFinished { .. }) {
            self.steps.lock().unwrap().push("run_finished");
        }
    }
}

#[async_trait::async_trait]
impl crate::node::WorkspaceProvider for StandaloneOrderTracker {
    async fn locate(
        &self,
        _run_id: &str,
        _name: &str,
        _path: &str,
    ) -> Result<std::path::PathBuf, NodeError> {
        unreachable!("no workspace call made")
    }

    async fn finish_run(&self, _run_id: &str, _run_ok: bool) -> Vec<String> {
        self.steps.lock().unwrap().push("clean_worktrees");
        vec!["kept-branch".into()]
    }
}

#[tokio::test]
async fn standalone_terminator_cleans_worktrees_before_run_finished() {
    let tracker = Arc::new(StandaloneOrderTracker::default());
    let mut registry = NodeRegistry::new();
    registry.register_workspace_provider(tracker.clone());
    let runner = ScriptRunner::new(
        tracker.clone(),
        Arc::new(registry),
        Arc::new(Redactor::default()),
        RunnerConfig::default(),
    );
    let plan = spec_json(&budget(1, 30));
    let inputs = ScriptRunInputs {
        run_id: "run_order".into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).unwrap()),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    let outcome = runner
        .run_with(inputs, |_| {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            tx.send(ScriptEvent::Finished(Ok(Some(json!("ok")))))
                .expect("send finish");
            Ok(ScriptRun::external(rx))
        })
        .await;
    assert!(outcome.ok);
    assert_eq!(outcome.kept_worktrees, ["kept-branch"]);
    assert_eq!(
        *tracker.steps.lock().unwrap(),
        ["clean_worktrees", "run_finished"]
    );
}
