//! Events under a privacy policy and with secrets.

use super::*;

#[tokio::test]
async fn paid_privacy_block_preserves_one_charge_and_terminal_lifecycle() {
    const RAW: &str = "blocked-provider-reply@example.test";
    for protect in [false, true] {
        let sink = Arc::new(InMemorySink::new());
        let mut response = ScriptedTransport::text_response(format!("reply contains {RAW}"));
        response.usage = Some(Usage {
            input_tokens: 7,
            output_tokens: 3,
            total_tokens: 10,
            ..Default::default()
        });
        let agent = LoopAgent::with_defaults(
            Arc::new(ScriptedTransport::new(vec![response])),
            sink.clone(),
        );
        let mut req = request();
        let parent = BudgetScope::new(100, Some(100.0), 0, None);
        req.parent_budget = Some(parent.clone());
        req.price = Some(FIXTURE_PRICE);
        if protect {
            req.middleware = response_privacy(PrivacyAction::Block);
        }
        let (result, traces) = trace_agent_run(&agent, "paid_response", req).await;
        if protect {
            let error = result.expect_err("a blocked model reply must not settle as output");
            assert!(
                matches!(error, AgentError::PrivacyBlocked { .. }),
                "{error:?}"
            );
            let mut cause: Option<&dyn std::error::Error> = Some(&error);
            while let Some(error) = cause {
                let diagnostic = format!("{error:?} {error:#}");
                assert!(!diagnostic.contains(RAW), "{diagnostic}");
                cause = error.source();
            }
            assert!(!traces.contains(RAW), "{traces}");
        } else {
            let output = result.unwrap();
            assert_eq!(output.content, format!("reply contains {RAW}"));
            assert_eq!(output.total_tokens, 10);
        }
        assert_eq!(parent.input_tokens_used(), 7);
        assert_eq!(parent.output_tokens_used(), 3);
        assert_eq!(parent.tokens_used(), 10);
        assert!((parent.cost_used_usd() - 13.0).abs() < 1e-9);
        assert_paid_response_lifecycle(&sink.snapshot(), protect, RAW);
    }
}

fn assert_paid_response_lifecycle(events: &[EventEnvelope], protect: bool, raw: &str) {
    let lifecycle: Vec<_> = events
        .iter()
        .filter(|envelope| {
            matches!(
                envelope.event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmResponseReceived { .. }
                    | Event::LlmRequestFailed { .. }
            )
        })
        .collect();
    let [start, terminal] = lifecycle.as_slice() else {
        panic!("a paid reply must pair its request start with one terminal event: {events:?}");
    };
    assert!(start.seq < terminal.seq);
    assert!(
        matches!(&start.event, Event::LlmRequestStarted { run_id, node_id, .. }
        if run_id == "run_test" && node_id == "paid_response")
    );
    let (run_id, node_id) = match &terminal.event {
        Event::LlmResponseReceived {
            run_id,
            node_id,
            usage: Some(usage),
            cost_usd: Some(cost),
            ..
        } => {
            assert_eq!(usage.input_tokens, 7);
            assert_eq!(usage.output_tokens, 3);
            assert!((*cost - 13.0).abs() < 1e-9);
            (run_id, node_id)
        },
        Event::LlmRequestFailed {
            run_id, node_id, ..
        } if protect => (run_id, node_id),
        event => panic!("unexpected terminal event {event:?}"),
    };
    assert_eq!(run_id, "run_test");
    assert_eq!(node_id, "paid_response");
    let serialized = serde_json::to_string(events).unwrap();
    assert_eq!(serialized.contains(raw), !protect, "{serialized}");
}

const BLOCKED_SUMMARY_RAW: &str = "blocked-summary-reply@example.test";

#[tokio::test]
async fn blocked_paid_summary_is_charged_once_without_a_follow_up_send() {
    use crate::pipeline::OnHistoryOverflow;
    use crate::test_support::agent::{
        LongOutputTool, RecordingScriptedTransport, agent_with_tools,
    };

    for protect in [false, true] {
        let sink = Arc::new(InMemorySink::new());
        let tool_turn =
            |id| ScriptedTransport::tool_call_response(id, "LongOutputTool", serde_json::json!({}));
        let mut summary =
            ScriptedTransport::text_response(format!("summary retains {BLOCKED_SUMMARY_RAW}"));
        summary.usage = Some(Usage {
            input_tokens: 7,
            output_tokens: 3,
            total_tokens: 10,
            ..Default::default()
        });
        let transport = Arc::new(RecordingScriptedTransport::new(vec![
            tool_turn("summary-first"),
            tool_turn("summary-second"),
            summary,
            ScriptedTransport::text_response("final settlement"),
        ]));
        let agent = agent_with_tools(
            transport.clone(),
            sink.clone(),
            vec![Arc::new(LongOutputTool::new(600))],
        );
        let mut req = request();
        req.policy.max_iterations = 3;
        req.policy.max_tool_calls = 2;
        req.policy.max_message_history_bytes = Some(1000);
        req.policy.on_history_overflow = OnHistoryOverflow::Summarize;
        req.allowed_tools = vec!["LongOutputTool".into()];
        req.price = Some(FIXTURE_PRICE);
        let ancestor = BudgetScope::new(100, Some(100.0), 0, None);
        let parent = BudgetScope::new(100, Some(100.0), 0, Some(ancestor.clone()));
        req.parent_budget = Some(parent.clone());
        if protect {
            req.middleware = response_privacy(PrivacyAction::Block);
        }

        let (result, traces) = trace_agent_run(&agent, "paid_summary", req).await;
        let (input, output, cost) =
            assert_paid_summary_result(result, &traces, &transport, protect);
        let events = sink.snapshot();
        let serialized = serde_json::to_string(&events).unwrap();
        assert_eq!(
            serialized.contains(BLOCKED_SUMMARY_RAW),
            !protect,
            "{serialized}"
        );
        for budget in [&parent, &ancestor] {
            assert_eq!(budget.input_tokens_used(), input);
            assert_eq!(budget.output_tokens_used(), output);
            assert_eq!(budget.tokens_used(), input + output);
            assert!((budget.cost_used_usd() - cost).abs() < 1e-9);
        }
        assert_paid_summary_lifecycle(&events, protect);
    }
}

fn assert_paid_summary_result(
    result: Result<AgentOutput, AgentError>,
    traces: &str,
    transport: &crate::test_support::agent::RecordingScriptedTransport,
    protect: bool,
) -> (u64, u64, f64) {
    let prompts = transport.prompts_seen();
    assert_eq!(prompts.len(), if protect { 3 } else { 4 });
    assert!(prompts[2].contains("TOOL RESULT summary-first:"));
    assert!(!prompts[2].contains("summary-second"));
    assert!(transport.tools_seen()[2].is_empty());
    assert!(transport.messages_seen()[2].is_empty());
    if protect {
        let error = result.expect_err("the summary reply matches an explicit block rule");
        assert!(
            matches!(error, AgentError::PrivacyBlocked { .. }),
            "{error:?}"
        );
        let mut cause: Option<&dyn std::error::Error> = Some(&error);
        while let Some(error) = cause {
            assert!(!format!("{error:?} {error:#}").contains(BLOCKED_SUMMARY_RAW));
            cause = error.source();
        }
        assert!(!traces.contains(BLOCKED_SUMMARY_RAW), "{traces}");
        (27, 13, 53.0)
    } else {
        assert_eq!(result.unwrap().content, "final settlement");
        assert!(
            serde_json::to_string(&transport.messages_seen()[3])
                .unwrap()
                .contains(BLOCKED_SUMMARY_RAW)
        );
        (37, 18, 73.0)
    }
}

fn assert_paid_summary_lifecycle(events: &[EventEnvelope], protect: bool) {
    assert_eq!(
        events
            .iter()
            .filter(|envelope| matches!(envelope.event, Event::HistoryCompacted { .. }))
            .count(),
        usize::from(!protect)
    );
    let lifecycle: Vec<_> = events
        .iter()
        .filter(|envelope| {
            matches!(
                envelope.event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmResponseReceived { .. }
                    | Event::LlmRequestFailed { .. }
            )
        })
        .collect();
    assert_eq!(lifecycle.len(), if protect { 6 } else { 8 });
    for (index, pair) in lifecycle.as_chunks::<2>().0.iter().enumerate() {
        assert!(pair[0].seq < pair[1].seq);
        assert!(
            matches!(&pair[0].event, Event::LlmRequestStarted { run_id, node_id, prompt_excerpt, .. }
                if run_id == "run_test" && node_id == "paid_summary"
                    && prompt_excerpt.contains("The agent's task:") == (index == 2)
            )
        );
        let (run_id, node_id) = match &pair[1].event {
            Event::LlmResponseReceived {
                run_id,
                node_id,
                usage: Some(usage),
                cost_usd: Some(cost),
                ..
            } => {
                let (input, output, expected_cost) = if index == 2 {
                    (7, 3, 13.0)
                } else {
                    (10, 5, 20.0)
                };
                assert_eq!(usage.input_tokens, input);
                assert_eq!(usage.output_tokens, output);
                assert!((*cost - expected_cost).abs() < 1e-9);
                (run_id, node_id)
            },
            Event::LlmRequestFailed {
                run_id, node_id, ..
            } if protect && index == 2 => (run_id, node_id),
            event => panic!("unexpected terminal event {event:?}"),
        };
        assert_eq!(run_id, "run_test");
        assert_eq!(node_id, "paid_summary");
    }
}

#[tokio::test]
async fn prompt_excerpt_redacts_known_secret_values() {
    // The agent shares the runner's `Redactor` so a prompt that embedded a
    // resolved secret value never reaches the sink in cleartext. Without
    // this, enabling prompt excerpts would regress the secrets-namespace
    // contract.
    let mut secret_map = BTreeMap::new();
    secret_map.insert(
        "OPENROUTER_API_KEY".to_string(),
        "sk-very-secret-12345".to_string(),
    );
    let redactor = Arc::new(Redactor::new(&secret_map));

    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(DummyTransport),
        sink: sink.clone(),
        redactor,
        body_excerpt_max_bytes: 2048,
        tools: Vec::new(),
    });
    let mut req = request();
    req.initial_prompt = Arc::from("Use key sk-very-secret-12345 to authorize this request.");

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("dummy transport always succeeds");

    let events = sink.snapshot();
    let prompt = events
        .iter()
        .find_map(|e| match &e.event {
            Event::LlmRequestStarted { prompt_excerpt, .. } => Some(prompt_excerpt.clone()),
            _ => None,
        })
        .expect("LlmRequestStarted must be present");
    assert!(
        !prompt.contains("sk-very-secret-12345"),
        "raw secret leaked into prompt_excerpt: {prompt:?}",
    );
    assert!(
        prompt.contains("***"),
        "redactor must substitute `***` for the secret value: {prompt:?}",
    );
}

#[tokio::test]
async fn active_privacy_checks_configured_secrets_and_pii_on_original_prompt() {
    use crate::test_support::agent::RecordingScriptedTransport;

    const SECRET: &str = "secret-overlap-token";
    const DOMAIN: &str = "@overlap-private.example.test";
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "FIXTURE_TOKEN".to_string(),
        SECRET.to_string(),
    )])));
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        ScriptedTransport::text_response("done"),
    ]));
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: transport.clone(),
        sink: sink.clone(),
        redactor,
        body_excerpt_max_bytes: 64,
        tools: Vec::new(),
    });
    let mut req = request();
    req.initial_prompt = Arc::from(format!("initial {SECRET}{DOMAIN} trailing"));
    req.middleware = response_privacy(PrivacyAction::Redact);

    let (result, traces) = trace_agent_run(&agent, "secret_overlap", req).await;
    assert_eq!(result.unwrap().content, "done");
    assert_eq!(
        *transport.prompts_seen.lock().unwrap(),
        ["[REDACTED:EMAIL]"]
    );
    let events = sink.snapshot();
    let started = events.iter().find_map(|event| match &event.event {
        Event::LlmRequestStarted { prompt_excerpt, .. } => Some(prompt_excerpt.as_str()),
        _ => None,
    });
    assert_eq!(started, Some("[REDACTED:EMAIL]"));
    let wire = serde_json::to_string(&events).unwrap();
    for canary in [SECRET, DOMAIN] {
        assert!(!wire.contains(canary), "{wire}");
        assert!(!traces.contains(canary), "{traces}");
    }
}

#[tokio::test]
async fn prompt_excerpt_truncates_at_configured_cap() {
    // A multi-KB rendered prompt must not flood the event stream. Same
    // truncation policy as LlmFailure::ApiError.body_excerpt — head bytes win
    // (the operator instruction sits at the front), ellipsis marker appended
    // when truncation happened.
    let sink = Arc::new(InMemorySink::new());
    // Explicit 32-byte cap makes truncation observable without needing a
    // megabyte prompt.
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(DummyTransport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 32,
        tools: Vec::new(),
    });
    let mut req = request();
    req.initial_prompt = Arc::from("A".repeat(1000).as_str());

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("dummy transport always succeeds");

    let events = sink.snapshot();
    let prompt = events
        .iter()
        .find_map(|e| match &e.event {
            Event::LlmRequestStarted { prompt_excerpt, .. } => Some(prompt_excerpt.clone()),
            _ => None,
        })
        .expect("LlmRequestStarted must be present");
    assert!(
        prompt.ends_with('…'),
        "truncation marker missing from long prompt: {prompt:?}",
    );
    assert!(
        prompt.len() <= 32 + '…'.len_utf8(),
        "excerpt exceeds cap+marker ({} bytes): {prompt:?}",
        prompt.len(),
    );
    assert!(
        prompt.starts_with("AAAA"),
        "excerpt must keep the head of the prompt: {prompt:?}",
    );
}
