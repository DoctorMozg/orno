//! Tool denials stay redacted and bounded, live and in a replay.

use super::*;

const FIXTURE_DENIAL_CAP_BYTES: usize = 64;
const FIXTURE_DENIAL_REASON: &str = "fixture path is outside its roots";

struct LongNamedDenyingTool(String);

#[async_trait::async_trait]
impl crate::tool::ToolHandler for LongNamedDenyingTool {
    fn name(&self) -> &str {
        &self.0
    }

    fn description(&self) -> &str {
        "Refuses a fixture request."
    }

    fn schema(&self) -> Value {
        json!({ "type": "object" })
    }

    fn effect(&self) -> crate::tool::ToolEffect {
        crate::tool::ToolEffect::ReadOnly
    }

    async fn invoke(
        &self,
        _: crate::tool::ToolInvocation<'_>,
        _: Value,
    ) -> Result<String, crate::error::ToolError> {
        Err(crate::error::ToolError::Denied {
            code: crate::events::ToolDenialCode::OutsideRoots,
            reason: FIXTURE_DENIAL_REASON.to_string(),
        })
    }
}

fn real_agent_denial_script(tool_name: &str) -> Script {
    let mut spec = spec_json(&budget(1, 10));
    spec["agents"]["lens"]["policy"]["max_tool_calls"] = json!(1);
    let mut fixture = script(
        &spec,
        "try { await ctx.agent.lens('x'); }
         catch (e) { return { kind: e.kind, tool_name: e.tool_name, reason: e.reason,
                              reason_code: e.reason_code }; }",
    );
    // The embedded executor contributes a tool outside the script's builtin list.
    fixture
        .spec
        .agents
        .get_mut("lens")
        .expect("fixture agent")
        .allowed_tools = vec![tool_name.to_string()];
    fixture
}

fn real_agent_denial_transport() -> Arc<FakeTransport> {
    FakeTransport::new(|req| {
        let mut reply = text_reply("");
        reply.finish_reason = Some("tool_calls".to_string());
        reply.tool_calls = vec![crate::llm::OrnoChatToolCall {
            call_id: "fixture-denial".to_string(),
            fn_name: req.tools[0].name.clone(),
            fn_arguments: json!({}),
        }];
        Ok(reply)
    })
}

async fn run_real_agent_denial(
    fixture: &Script,
    transport: Arc<FakeTransport>,
    setup: TapeSetup,
) -> Finished {
    let config = RunnerConfig {
        max_output_bytes: FIXTURE_DENIAL_CAP_BYTES,
        ..RunnerConfig::default()
    };
    let (run, inputs) = TestRun::new(fixture, transport, config, setup).await;
    let outcome = run.runner.run(&fixture.vm, inputs).await;
    run.finish(fixture, outcome).await
}

fn assert_real_agent_denial_events(live: &Finished, loop_events: &InMemorySink, tool_name: &str) {
    use crate::events::ToolDenialCode;

    assert!(loop_events.snapshot().iter().any(|event| matches!(
        &event.event,
        Event::ToolDenied { tool_name: denied, reason_code: ToolDenialCode::OutsideRoots, terminal: true, .. }
            if denied == tool_name
    )));
    assert_eq!(live.outcome.failed_nodes, ["lens#1"]);
}

/// A failure excerpt fits `cap` bytes, keeps a whole UTF-8 prefix and hides the canary.
fn assert_bounded_excerpt(value: &Value, cap: usize) -> &str {
    let excerpt = value.as_str().expect("UTF-8 excerpt");
    assert!(
        excerpt.len() <= cap,
        "excerpt exceeds {cap} bytes: {excerpt:?}"
    );
    assert!(
        excerpt.contains('界'),
        "split or discarded the UTF-8 prefix: {excerpt:?}"
    );
    assert!(
        !excerpt.contains('\u{fffd}'),
        "split a UTF-8 character: {excerpt:?}"
    );
    assert!(
        !excerpt.contains(FAILURE_CANARY),
        "registered value was exposed"
    );
    excerpt
}

fn assert_real_agent_denial_recording(live: &Finished, tape: &std::path::Path) {
    let live_reply = live.outcome.output.as_ref().expect("caught typed denial");
    assert_eq!(live_reply["kind"], "tool_denied");
    assert_eq!(live_reply["reason_code"], "outside_roots");
    assert_eq!(live_reply["reason"], FIXTURE_DENIAL_REASON);
    let excerpt = assert_bounded_excerpt(&live_reply["tool_name"], FIXTURE_DENIAL_CAP_BYTES);
    assert!(
        excerpt.starts_with("tool-***-界"),
        "redacted UTF-8 prefix: {excerpt:?}"
    );

    let terminal = live
        .events
        .iter()
        .map(|envelope| &envelope["event"])
        .find(|event| event["type"] == "node_finished")
        .expect("live terminal event");
    assert_eq!(terminal["node_id"], "lens#1");
    assert_eq!(terminal["ok"], false);
    assert_eq!(&terminal["failure"], live_reply);

    let tape_lines: Vec<Value> = read_tape(tape).expect("finished recording");
    let [_, call] = tape_lines.as_slice() else {
        panic!("expected one finished call in the recording");
    };
    assert_eq!(call["node_id"], "lens#1");
    assert_eq!(&call["failure"], live_reply);
    for key in ["kind", "tool_name", "reason", "reason_code"] {
        assert_eq!(call["result"]["rejected"][key], live_reply[key]);
    }
}

#[tokio::test]
async fn a_real_agent_denial_stays_redacted_and_bounded_through_strict_replay() {
    let tool_name = format!("tool-{FAILURE_CANARY}-{}", "界".repeat(28));
    let fixture = real_agent_denial_script(&tool_name);
    let model = real_agent_denial_transport();
    let loop_events = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: model.clone(),
        sink: loop_events.clone(),
        redactor: Arc::default(),
        body_excerpt_max_bytes: FIXTURE_DENIAL_CAP_BYTES,
        tools: vec![Arc::new(LongNamedDenyingTool(tool_name.clone()))],
    });
    let redactor = Arc::new(Redactor::default());
    redactor.register(FAILURE_CANARY);
    let tape = fixture.dir.path().join("denial.ndjson");

    let live = run_real_agent_denial(
        &fixture,
        model.clone(),
        TapeSetup {
            record_to: Some(tape.clone()),
            redactor: Some(redactor.clone()),
            agent_executor: Some(Arc::new(AgentExecutor::from_agent(Arc::new(agent)))),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(live.outcome.ok, "{:?}", live.outcome.error);
    assert_eq!(model.prompts(), ["x"]);
    assert_real_agent_denial_events(&live, &loop_events, &tool_name);
    assert_real_agent_denial_recording(&live, &tape);

    let offline = run_real_agent_denial(
        &fixture,
        FakeTransport::new(|_| panic!("strict replay reached the model")),
        TapeSetup {
            replay: Some(ReplayTape::load(&tape, OnMiss::Fail).expect("load finished recording")),
            redactor: Some(redactor),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(offline.outcome.ok, "{:?}", offline.outcome.error);
    assert_eq!(offline.outcome.output, live.outcome.output);
    assert_eq!(offline.outcome.failed_nodes, live.outcome.failed_nodes);
    assert_eq!(offline.events, live.events);
}

#[tokio::test]
async fn a_typed_denial_preserves_its_reason_code_and_bounds_both_utf8_excerpts() {
    struct RefusingAgent;

    #[async_trait::async_trait]
    impl NodeExecutor for RefusingAgent {
        async fn execute(
            &self,
            _run_id: &str,
            node_id: &str,
            _: NodeRequest,
        ) -> Result<NodeResponse, NodeError> {
            Err(NodeError::Execution {
                id: node_id.to_string(),
                source: Box::new(AgentError::Tool {
                    name: format!("tool-{FAILURE_CANARY}-{}", "界".repeat(50)),
                    source: crate::error::ToolError::Denied {
                        code: crate::events::ToolDenialCode::OutsideRoots,
                        reason: format!("reason-{FAILURE_CANARY}-{}", "界".repeat(50)),
                    },
                }),
            })
        }
    }

    let s = script(
        &spec_json(&budget(1, 10)),
        "try { await ctx.agent.lens('x'); }
         catch (e) { return { tool_name: e.tool_name, reason: e.reason, reason_code: e.reason_code }; }",
    );
    let redactor = Arc::new(Redactor::default());
    redactor.register(FAILURE_CANARY);
    let (run, inputs) = TestRun::new(
        &s,
        FakeTransport::new(|_| panic!("custom denial dispatched a model call")),
        RunnerConfig {
            max_output_bytes: 31,
            ..RunnerConfig::default()
        },
        TapeSetup {
            redactor: Some(redactor),
            agent_executor: Some(Arc::new(RefusingAgent)),
            ..TapeSetup::default()
        },
    )
    .await;
    let outcome = run.runner.run(&s.vm, inputs).await;
    let value = outcome.output.expect("caught typed denial");
    assert_eq!(value["reason_code"], "outside_roots");
    for key in ["tool_name", "reason"] {
        assert_bounded_excerpt(&value[key], 31);
    }
}
