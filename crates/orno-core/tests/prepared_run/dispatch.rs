//! Preflight checks, and calls dispatched by a prepared run.

use orno_core::error::ToolError;
use orno_core::llm::ProviderDescriptor;
use orno_core::tool::{ToolEffect, ToolHandler, ToolInvocation};

use super::*;

#[derive(Default)]
struct LocalTool(AtomicUsize);

#[async_trait]
impl ToolHandler for LocalTool {
    fn name(&self) -> &'static str {
        "Lookup"
    }
    fn description(&self) -> &'static str {
        "Return the fixture description"
    }
    fn schema(&self) -> Value {
        json!({"type": "object"})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(&self, _: ToolInvocation<'_>, _: Value) -> Result<String, ToolError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok("lookup result".to_owned())
    }
}

#[tokio::test]
async fn prepared_run_uses_custom_provider_and_registered_tool() {
    let tool = Arc::new(LocalTool::default());
    let provider = ProviderDescriptor::custom("local-fixture");
    let declaration = plan(&agent("local-fixture", &["Lookup"]));
    let spec = PipelineSpec::from_plan_value_with(
        declaration.clone(),
        &[],
        &ValidationOptions::default()
            .with_provider(provider.clone())
            .with_tool(tool.descriptor()),
    )
    .expect("valid custom plan");
    let dir = tempfile::tempdir().unwrap();
    let vm = vm(
        dir.path(),
        &declaration,
        "return (await ctx.agent.worker('hello')).text;",
    )
    .await;
    let sink = Arc::new(InMemorySink::new());
    let transport = ScriptedTransport::new(vec![
        LlmResponse::tool_calls(vec![OrnoChatToolCall {
            call_id: "lookup".to_owned(),
            fn_name: "Lookup".to_owned(),
            fn_arguments: json!({}),
        }]),
        paid_reply(),
    ]);
    let run = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
        .with_provider(provider)
        .with_tool(tool.clone())
        .with_transport(Arc::new(transport))
        .preflight(&BTreeMap::new())
        .expect("prepare with custom capabilities")
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .expect("start");
    let (_, signal) = cancel_pair();
    let result = run.run(&vm, &signal).await;
    assert!(result.outcome.ok);
    assert_eq!(result.outcome.output, Some(json!("prepared reply")));
    assert_eq!(tool.0.load(Ordering::Relaxed), 1);
    assert!(matches!(&sink.snapshot().last().unwrap().event,
        Event::RunFinished { usage, .. } if usage.total_tokens == 7));
}

#[test]
fn invalid_resolved_endpoint_refuses_preflight_before_effects() {
    let mut config = agent("openai", &[]);
    config["headers"] = json!({"X-Fixture": {"$secret": "TEST_BAD_HEADER"}});
    let spec =
        PipelineSpec::from_plan_value(plan(&config), &["TEST_BAD_HEADER".to_owned()]).unwrap();
    let sink = Arc::new(InMemorySink::new());
    let values = BTreeMap::from([("TEST_BAD_HEADER".to_owned(), "before\nafter".to_owned())]);
    let result =
        RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default())).preflight(&values);
    let Err(error) = result else {
        panic!("preflight accepted a multiline HTTP header")
    };
    assert!(error.to_string().contains("not valid in an HTTP header"));
    assert!(sink.snapshot().is_empty());
}

#[tokio::test]
async fn expired_prepared_run_does_not_dispatch_external_script() {
    use orno_core::events::{BudgetKind, RunFailure};

    let mut declaration = plan(&agent("openai", &[]));
    declaration["budget"]["timeout_secs"] = json!(1);
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let sink = Arc::new(DispatchSink {
        start_delay: Duration::from_millis(1100),
        ..DispatchSink::default()
    });
    let run = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let (_, signal) = cancel_pair();
    let result = run
        .run_with(
            |_| panic!("external callback was invoked with an expired budget"),
            &signal,
            || {},
        )
        .await;
    assert!(matches!(
        result.outcome.error,
        Some(RunFailure::BudgetExceeded {
            budget_kind: BudgetKind::WallClock
        })
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn cancelling_at_node_start_prevents_executor_dispatch() {
    use orno_core::events::NodeFailure;

    let (cancel, signal) = cancel_pair();
    let sink = Arc::new(DispatchSink {
        on_node: Some(Box::new(move || cancel.cancel())),
        ..DispatchSink::default()
    });
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("dispatched");
    let mut declaration = plan(&agent("openai", &[]));
    declaration["commands"] = json!({"local": {"argv": ["touch", marker]}});
    let script = vm(dir.path(), &declaration, "await ctx.cmd.local();").await;
    let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
    let run = RunBuilder::new(spec, sink.clone(), Arc::default())
        .preflight(&BTreeMap::new())
        .unwrap()
        .start(bindings(new_run_id(), ScriptTape::default()), pending())
        .await
        .unwrap();
    let outcome = run.run(&script, &signal).await.outcome;
    assert_eq!(outcome.failed_nodes, ["local#1", "<interrupted>"]);
    assert!(!marker.exists());
    let events = sink.events.snapshot();
    assert!(matches!(&events[1].event, Event::NodeStarted { node_id, .. } if node_id == "local#1"));
    assert!(matches!(&events[2].event, Event::NodeFinished {
        node_id, failure: Some(NodeFailure::Cancelled { .. }), ..
    } if node_id == "local#1"));
}
