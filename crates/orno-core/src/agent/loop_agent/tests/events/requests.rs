//! Request and response events of a call.

use super::*;

#[tokio::test]
async fn emits_request_and_response_events_in_order() {
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), sink.clone());

    let out = agent
        .run("run_test", "n", request())
        .await
        .result
        .expect("dummy transport always succeeds");

    assert!(out.content.contains("[dummy]"));

    let events = sink.snapshot();
    let starts = events
        .iter()
        .enumerate()
        .find_map(|(i, e)| matches!(e.event, Event::LlmRequestStarted { .. }).then_some(i))
        .expect("LlmRequestStarted emitted");
    let recvs = events
        .iter()
        .enumerate()
        .find_map(|(i, e)| matches!(e.event, Event::LlmResponseReceived { .. }).then_some(i))
        .expect("LlmResponseReceived emitted");
    assert!(
        starts < recvs,
        "LlmRequestStarted must precede LlmResponseReceived",
    );

    // The excerpt fields must round-trip the rendered prompt and the model
    // response, not be silently empty. A consumer pairing the two envelopes
    // must see what went in and what came back without folding
    // `NodeResponse.output`.
    if let Event::LlmRequestStarted {
        provider,
        model,
        prompt_excerpt,
        system_excerpt,
        ..
    } = &events[starts].event
    {
        assert_eq!(provider, "openai");
        assert_eq!(model, "gpt-5");
        assert!(
            prompt_excerpt.contains("say hi"),
            "prompt_excerpt must carry the rendered prompt: {prompt_excerpt:?}",
        );
        assert!(
            system_excerpt.is_none(),
            "baseline request has no system prompt — excerpt must be None, got {system_excerpt:?}",
        );
    } else {
        panic!("LlmRequestStarted event not destructurable");
    }

    if let Event::LlmResponseReceived {
        content_excerpt, ..
    } = &events[recvs].event
    {
        assert!(
            content_excerpt.contains("[dummy]"),
            "content_excerpt must carry the transport response: {content_excerpt:?}",
        );
    } else {
        panic!("LlmResponseReceived event not destructurable");
    }
}

#[tokio::test]
async fn provider_finish_reason_is_safe_in_events_and_settlement() {
    const RAW: &str = "provider-finish-canary@example.test";
    for protect in [false, true] {
        let sink = Arc::new(InMemorySink::new());
        let mut response = ScriptedTransport::text_response("safe final answer");
        response.finish_reason = Some(RAW.into());
        let agent = LoopAgent::with_defaults(
            Arc::new(ScriptedTransport::new(vec![response])),
            sink.clone(),
        );
        let mut req = request();
        if protect {
            req.middleware = response_privacy(PrivacyAction::Redact);
        }
        let (result, traces) = trace_agent_run(&agent, "provider_finish", req).await;
        let output = result.unwrap();
        assert_eq!(output.content, "safe final answer");
        let events = sink.snapshot();
        let [received]: [&Event; 1] = events
            .iter()
            .filter_map(|envelope| match &envelope.event {
                event @ Event::LlmResponseReceived { .. } => Some(event),
                _ => None,
            })
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let Event::LlmResponseReceived {
            run_id,
            node_id,
            content_excerpt,
            finish_reason,
            ..
        } = received
        else {
            unreachable!()
        };
        assert_eq!(run_id, "run_test");
        assert_eq!(node_id, "provider_finish");
        assert_eq!(content_excerpt, "safe final answer");
        if protect {
            assert!(!serde_json::to_string(&events).unwrap().contains(RAW));
            assert!(
                !output
                    .finish_reason
                    .as_deref()
                    .unwrap_or_default()
                    .contains(RAW)
            );
            assert!(!traces.contains(RAW), "{traces}");
        } else {
            assert_eq!(finish_reason.as_deref(), Some(RAW));
            assert_eq!(output.finish_reason.as_deref(), Some(RAW));
        }
    }
}

#[tokio::test]
async fn system_excerpt_present_when_agent_config_declared_a_system_prompt() {
    // The sibling of the baseline test: when the agent config carries a
    // `system:` block, its redacted excerpt must reach the wire so a consumer
    // pairs request intent with the behavioral contract the operator set.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), sink.clone());
    let mut req = request();
    req.system = Some(Arc::from("You are a terse assistant."));

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("dummy transport always succeeds");

    let events = sink.snapshot();
    let got = events.iter().find_map(|e| match &e.event {
        Event::LlmRequestStarted { system_excerpt, .. } => Some(system_excerpt.clone()),
        _ => None,
    });
    assert_eq!(
        got,
        Some(Some("You are a terse assistant.".to_string())),
        "system_excerpt must round-trip the configured system prompt",
    );
}

#[rstest::rstest]
#[case::substituted(
    true,
    Some(Effort::XHigh),
    Some(EffortResolution { requested: Effort::XHigh, resolved: Some("high".into()) }),
    Some(serde_json::json!({"requested": "XHIGH", "resolved": "high"})),
)]
#[case::in_process_default(
    false,
    Some(Effort::High),
    Some(EffortResolution { requested: Effort::High, resolved: None }),
    Some(serde_json::json!({"requested": "HIGH", "resolved": null})),
)]
#[case::no_effort(true, None, None, None)]
#[tokio::test]
async fn llm_request_started_reports_the_effort_the_transport_resolved(
    #[case] resolving: bool,
    #[case] effort: Option<Effort>,
    #[case] expected: Option<EffortResolution>,
    #[case] expected_wire: Option<serde_json::Value>,
) {
    let sink = Arc::new(InMemorySink::new());
    let scripted = ScriptedTransport::new(vec![ScriptedTransport::text_response("answer")]);
    let transport: Arc<dyn LlmTransport> = if resolving {
        Arc::new(HighEffortTransport(scripted))
    } else {
        Arc::new(scripted)
    };
    let agent = LoopAgent::with_defaults(transport, sink.clone());
    let mut req = request();
    req.effort = effort;

    let output = agent
        .run("run_test", "effort", req)
        .await
        .result
        .expect("scripted reply settles");

    let events = sink.snapshot();
    let [started]: [&Event; 1] = events
        .iter()
        .map(|envelope| &envelope.event)
        .filter(|event| matches!(event, Event::LlmRequestStarted { .. }))
        .collect::<Vec<_>>()
        .try_into()
        .expect("one request");
    let Event::LlmRequestStarted { effort: seen, .. } = started else {
        unreachable!("filtered to request starts");
    };
    assert_eq!(seen, &expected);
    let wire = serde_json::to_value(started).unwrap();
    assert_eq!(wire.get("effort").cloned(), expected_wire, "{wire}");
    assert_eq!(
        output.effort, expected,
        "AgentOutput carries the last turn's effort"
    );
}
