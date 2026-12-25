use crate::agent::loop_agent::{DEFAULT_BODY_EXCERPT_BYTES, LoopAgent, LoopAgentConfig};
use crate::agent::{Agent, AgentOutput, AgentRequest, BudgetScope};
use crate::error::{AgentError, LlmError};
use crate::events::{Event, EventEnvelope, InMemorySink, LlmFailure, Redactor};
use crate::llm::{
    DestinationPolicy, DummyTransport, Effort, EffortResolution, LlmRequest, LlmResponse,
    LlmTransport, ScriptedTransport, Usage,
};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::cache::{CacheTtl, PromptCacheSettings};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::pipeline::Price;
use crate::test_support::agent::{FailingTransport, request};
use std::collections::BTreeMap;
use std::sync::Arc;

const FIXTURE_PRICE: Price = Price {
    input_usd_per_mtok: 1_000_000.0,
    output_usd_per_mtok: 2_000_000.0,
    cache_read_usd_per_mtok: None,
    cache_write_usd_per_mtok: None,
    cache_write_1h_usd_per_mtok: None,
};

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
async fn transport_error_emits_llm_request_failed_before_propagating() {
    // A transport failure leaves a typed
    // `LlmRequestFailed` on the wire next to the dangling `LlmRequestStarted`.
    // Without this event, a downstream consumer can only see the opaque error
    // chain and cannot tell `auth_failed` from a stray parse error.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::with_defaults(Arc::new(FailingTransport::auth()), sink.clone());

    let err = agent
        .run("run_test", "n", request())
        .await
        .result
        .expect_err("transport failure must propagate as AgentError");
    match err {
        AgentError::Llm(LlmError::AuthFailed { provider }) => assert_eq!(provider, "openai"),
        other => panic!("expected AgentError::Llm(AuthFailed), got {other:?}"),
    }

    let events = sink.snapshot();
    let mut started_idx = None;
    let mut failed_idx = None;
    for (i, env) in events.iter().enumerate() {
        match &env.event {
            Event::LlmRequestStarted { .. } => started_idx = Some(i),
            Event::LlmRequestFailed { failure, .. } => {
                assert!(
                    matches!(failure, LlmFailure::AuthFailed),
                    "expected AuthFailed classification, got {failure:?}",
                );
                failed_idx = Some(i);
            },
            Event::LlmResponseReceived { .. } => {
                panic!("LlmResponseReceived must not fire on a transport failure");
            },
            _ => {},
        }
    }
    let started = started_idx.expect("LlmRequestStarted must still fire");
    let failed = failed_idx.expect("LlmRequestFailed must fire on transport error");
    assert!(
        started < failed,
        "LlmRequestFailed must follow LlmRequestStarted in stream order",
    );
    let start_wire = serde_json::to_value(&events[started]).unwrap();
    let failure_wire = serde_json::to_value(&events[failed]).unwrap();
    assert_eq!(
        start_wire["schema_version"], 10,
        "llm_request_started is a schema 10 shape"
    );
    assert_eq!(
        failure_wire,
        serde_json::json!({
            "schema_version": 7,
            "seq": events[failed].seq,
            "timestamp": failure_wire["timestamp"],
            "event": {
                "type": "llm_request_failed",
                "run_id": "run_test",
                "node_id": "n",
                "provider": "openai",
                "model": "gpt-5",
                "failure": {"kind": "auth_failed"},
            },
        })
    );
}

const PROVIDER_BODY_CANARY: &str = "provider-error-canary@example.test";
const PROVIDER_CANARY_FRAGMENTS: [&str; 2] = ["provider-error-canary", "example.test"];
const PROVIDER_FAILURE_STATUS: u16 = 422;
// The raw email crosses this cap, while the shorter replacement fits.
const SPLIT_PROVIDER_BODY_CAP: usize = 48;

struct ApiErrorTransport;

#[async_trait::async_trait]
impl LlmTransport for ApiErrorTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        tracing::trace!("provider error fixture entered the transport");
        Err(LlmError::ApiError {
            provider: req.provider.to_string(),
            status: PROVIDER_FAILURE_STATUS,
            body: format!(
                "Validation failed for {PROVIDER_BODY_CANARY} while checking request fields"
            ),
        })
    }
}

async fn run_with_api_error(
    privacy_enabled: bool,
    body_excerpt_max_bytes: usize,
) -> (AgentError, Vec<EventEnvelope>, String) {
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(ApiErrorTransport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes,
        tools: Vec::new(),
    });
    let mut req = request();
    req.middleware = Arc::new(ResolvedMiddleware {
        pii: privacy_enabled.then(|| PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "provider_error_email".into(),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    });

    let (result, traces) = trace_agent_run(&agent, "provider_error", req).await;
    let error = result.expect_err("provider API failure must propagate");
    assert!(traces.contains("provider error fixture entered the transport"));
    (error, sink.snapshot(), traces)
}

async fn trace_agent_run(
    agent: &LoopAgent,
    node_id: &str,
    req: AgentRequest,
) -> (Result<AgentOutput, AgentError>, String) {
    use std::io::{Read as _, Seek as _};
    use tracing::instrument::WithSubscriber as _;

    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
        .with_writer(trace.try_clone().unwrap())
        .finish();
    let result = async {
        tracing::trace!("agent response fixture trace capture");
        agent.run("run_test", node_id, req).await.result
    }
    .with_subscriber(subscriber)
    .await;
    trace.rewind().unwrap();
    let mut traces = String::new();
    trace.read_to_string(&mut traces).unwrap();
    assert!(traces.contains("agent response fixture trace capture"));
    (result, traces)
}

fn assert_provider_failure_events(events: &[EventEnvelope], expected_body: &str) {
    let lifecycle: Vec<_> = events
        .iter()
        .filter(|envelope| {
            matches!(
                envelope.event,
                Event::LlmRequestStarted { .. }
                    | Event::LlmRequestFailed { .. }
                    | Event::LlmResponseReceived { .. }
            )
        })
        .collect();
    let [started, failed] = lifecycle.as_slice() else {
        panic!("expected one request start and one failure, got {events:?}");
    };
    assert!(started.seq < failed.seq);
    assert!(matches!(
        &started.event,
        Event::LlmRequestStarted { run_id, node_id, provider, model, prompt_excerpt, .. }
        if run_id == "run_test" && node_id == "provider_error" && provider == "openai"
            && model == "gpt-5" && prompt_excerpt.contains("say hi")
    ));
    assert!(
        matches!(
            &failed.event,
            Event::LlmRequestFailed {
                run_id, node_id, provider, model,
                failure: LlmFailure::ApiError { status, body_excerpt },
            } if run_id == "run_test" && node_id == "provider_error" && provider == "openai"
                && model == "gpt-5" && *status == PROVIDER_FAILURE_STATUS
                && body_excerpt == expected_body
        ),
        "unexpected failed event: {:?}",
        failed.event,
    );
}

#[rstest::rstest]
#[case::privacy_disabled(false, PROVIDER_BODY_CANARY, None)]
#[case::privacy_enabled(true, "[REDACTED:EMAIL]", None)]
#[case::split_privacy_disabled(
    false,
    PROVIDER_BODY_CANARY,
    Some("Validation failed for provider-error-canary@e…")
)]
#[case::split_privacy_enabled(
    true,
    "[REDACTED:EMAIL]",
    Some("Validation failed for [REDACTED:EMAIL] while …")
)]
#[tokio::test]
async fn provider_api_error_preserves_safe_diagnostics(
    #[case] privacy_enabled: bool,
    #[case] expected_recipient: &str,
    #[case] split_excerpt: Option<&str>,
) {
    let cap = if let Some(excerpt) = split_excerpt {
        assert_eq!(excerpt.len(), SPLIT_PROVIDER_BODY_CAP);
        SPLIT_PROVIDER_BODY_CAP
    } else {
        DEFAULT_BODY_EXCERPT_BYTES
    };
    let (error, events, traces) = run_with_api_error(privacy_enabled, cap).await;
    let expected_body =
        format!("Validation failed for {expected_recipient} while checking request fields");
    let AgentError::Llm(LlmError::ApiError {
        provider,
        status,
        body,
    }) = &error
    else {
        panic!("expected typed provider API error, got {error:?}");
    };
    assert_eq!(provider, "openai");
    assert_eq!(*status, PROVIDER_FAILURE_STATUS);
    assert_eq!(body, &expected_body);
    assert!(error.to_string().contains(&expected_body));
    assert_provider_failure_events(&events, split_excerpt.unwrap_or(&expected_body));
    if privacy_enabled {
        let serialized_events = serde_json::to_string(&events).unwrap();
        let mut cause: Option<&dyn std::error::Error> = Some(&error);
        while let Some(error) = cause {
            let diagnostic = format!("{error:?} {error:#}");
            for fragment in PROVIDER_CANARY_FRAGMENTS {
                assert!(!diagnostic.contains(fragment), "{diagnostic}");
            }
            cause = error.source();
        }
        for fragment in PROVIDER_CANARY_FRAGMENTS {
            assert!(!serialized_events.contains(fragment), "{serialized_events}");
            assert!(!traces.contains(fragment), "{traces}");
        }
    }
}

fn provider_failure(kind: &str, text: &str) -> LlmError {
    let provider = text.to_owned();
    match kind {
        "rejected" => LlmError::Rejected(provider),
        "auth_failed" => LlmError::AuthFailed { provider },
        "rate_limited" => LlmError::RateLimited { provider },
        "unknown_provider" => LlmError::ModelNotFound {
            provider,
            model: "gpt-5".into(),
        },
        "unknown_model" => LlmError::ModelNotFound {
            provider: "openai".into(),
            model: provider,
        },
        "transport" => LlmError::Transport(Box::new(std::io::Error::other(provider))),
        "config" => LlmError::ConfigError(provider),
        "parse" => LlmError::ParseError(provider),
        other => panic!("no such provider failure: {other}"),
    }
}

#[rstest::rstest]
fn every_provider_failure_keeps_its_kind_and_loses_private_text(
    #[values(
        "rejected",
        "auth_failed",
        "rate_limited",
        "unknown_provider",
        "unknown_model",
        "transport",
        "config",
        "parse"
    )]
    kind: &str,
) {
    let agent = LoopAgent::with_defaults(Arc::new(DummyTransport), Arc::new(InMemorySink::new()));
    let raw = || provider_failure(kind, &format!("failed for {PROVIDER_BODY_CANARY}"));

    let safe = agent.protect_llm_error(&response_privacy(PrivacyAction::Redact), raw());
    let untouched = agent.protect_llm_error(&ResolvedMiddleware::default(), raw());

    let expected = provider_failure(kind, "failed for [REDACTED:EMAIL]");
    assert_eq!(safe.to_string(), expected.to_string());
    assert_eq!(format!("{safe:?}"), format!("{expected:?}"));
    assert_eq!(format!("{untouched:?}"), format!("{:?}", raw()));
}

const ECHOED_SECRET: &str = "sk-echoed-in-error-body";

struct SecretEchoTransport;

#[async_trait::async_trait]
impl LlmTransport for SecretEchoTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        Err(LlmError::ApiError {
            provider: req.provider.to_string(),
            status: 400,
            body: format!("invalid header: Bearer {ECHOED_SECRET}"),
        })
    }
}

#[tokio::test]
async fn provider_error_body_masks_configured_secrets_everywhere() {
    // Providers can echo request headers back in an error body; the secret must
    // not reach the failure event or the error that becomes the node failure.
    let sink = Arc::new(InMemorySink::new());
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: Arc::new(SecretEchoTransport),
        sink: sink.clone(),
        redactor: Arc::new(Redactor::new(&BTreeMap::from([(
            "PROVIDER_KEY".to_string(),
            ECHOED_SECRET.to_string(),
        )]))),
        body_excerpt_max_bytes: DEFAULT_BODY_EXCERPT_BYTES,
        tools: Vec::new(),
    });

    let error = agent
        .run("run_test", "n", request())
        .await
        .result
        .expect_err("provider failure must propagate");

    let excerpt = sink
        .snapshot()
        .into_iter()
        .find_map(|envelope| match envelope.event {
            Event::LlmRequestFailed {
                failure: LlmFailure::ApiError { body_excerpt, .. },
                ..
            } => Some(body_excerpt),
            _ => None,
        })
        .expect("LlmRequestFailed must carry the ApiError");
    assert_eq!(excerpt, "invalid header: Bearer ***");
    let message = error.to_string();
    assert!(message.contains("invalid header: Bearer ***"), "{message}");
    assert!(!format!("{error:?}").contains(ECHOED_SECRET), "{error:?}");
}

fn response_privacy(action: PrivacyAction) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "response_email".into(),
                action,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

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
async fn cache_telemetry_does_not_invent_a_missing_provider_report() {
    use crate::middleware::cache::ReportedUsage;

    let report = ReportedUsage {
        input_tokens: Some(20),
        output_tokens: Some(2),
        cache_read_tokens: Some(5),
        cache_write_tokens: None,
    };
    for (enabled, reported_usage) in [(false, Some(report)), (true, None), (true, Some(report))] {
        let sink = Arc::new(InMemorySink::new());
        let mut response = ScriptedTransport::text_response("stable answer");
        response.reported_usage = reported_usage;
        let agent = LoopAgent::with_defaults(
            Arc::new(ScriptedTransport::new(vec![response])),
            sink.clone(),
        );
        let mut req = request();
        req.price = Some(FIXTURE_PRICE);
        req.middleware = Arc::new(ResolvedMiddleware {
            cache_telemetry: enabled.then(Default::default),
            ..ResolvedMiddleware::default()
        });
        let output = agent
            .run("run_test", "legacy_usage", req)
            .await
            .result
            .unwrap();
        assert_eq!(output.content, "stable answer");
        assert_eq!(
            (
                output.input_tokens,
                output.output_tokens,
                output.total_tokens
            ),
            (10, 5, 15)
        );
        assert!((output.total_cost_usd.unwrap() - 20.0).abs() < 1e-9);
        let events = sink.snapshot();
        let [response]: [&Event; 1] = events
            .iter()
            .map(|envelope| &envelope.event)
            .filter(|event| matches!(event, Event::LlmResponseReceived { .. }))
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let wire = serde_json::to_value(response).unwrap();
        assert_eq!(wire["node_id"], "legacy_usage");
        assert_eq!(
            wire["usage"],
            serde_json::json!({"input_tokens":10,"output_tokens":5,"total_tokens":15})
        );
        assert_eq!(wire["cost_usd"], 20.0);
        if let (true, Some(report)) = (enabled, reported_usage) {
            assert_eq!(
                wire["reported_usage"],
                serde_json::to_value(report).unwrap()
            );
        } else {
            assert!(wire.get("reported_usage").is_none(), "{wire}");
        }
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

    const SECRET: &str = "u8-secret-overlap";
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

/// Per million tokens: input 1M, output 2M, read 0.1M, 5m write 1.25M, 1h write 2M,
/// so a token costs its price in USD.
const CACHE_PRICE: Price = Price {
    input_usd_per_mtok: 1_000_000.0,
    output_usd_per_mtok: 2_000_000.0,
    cache_read_usd_per_mtok: Some(100_000.0),
    cache_write_usd_per_mtok: Some(1_250_000.0),
    cache_write_1h_usd_per_mtok: Some(2_000_000.0),
};

/// 100 prompt tokens (30 reads, 20 writes) and 5 completion tokens.
fn cache_usage(cached: bool, writes_1h: Option<u32>) -> Usage {
    Usage {
        input_tokens: 100,
        output_tokens: 5,
        total_tokens: 105,
        cache_read_tokens: cached.then_some(30),
        cache_write_tokens: cached.then_some(20),
        cache_write_1h_tokens: writes_1h,
    }
}

/// Runs one priced call that reports `usage` and returns its `llm_response_received` wire form.
async fn response_received_wire(
    usage: Usage,
    middleware: ResolvedMiddleware,
) -> (serde_json::Value, AgentOutput) {
    let sink = Arc::new(InMemorySink::new());
    let mut response = ScriptedTransport::text_response("cached answer");
    response.usage = Some(usage);
    let agent = LoopAgent::with_defaults(
        Arc::new(ScriptedTransport::new(vec![response])),
        sink.clone(),
    );
    let mut req = request();
    req.price = Some(CACHE_PRICE);
    req.middleware = Arc::new(middleware);
    let output = agent
        .run("run_test", "cache_usage", req)
        .await
        .result
        .unwrap();
    let events = sink.snapshot();
    let [received]: [&Event; 1] = events
        .iter()
        .map(|envelope| &envelope.event)
        .filter(|event| matches!(event, Event::LlmResponseReceived { .. }))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    (serde_json::to_value(received).unwrap(), output)
}

// Cached cost: fresh 50 * 1 + reads 30 * 0.1 + 5m writes 15 * 1.25 + 1h writes 5 * 2 + out 5 * 2
// = 50 + 3 + 18.75 + 10 + 10 = 91.75. Uncached: 100 + 10 = 110.
#[rstest::rstest]
#[case::cached(
    true,
    false,
    serde_json::json!({
        "input_tokens": 100, "output_tokens": 5, "total_tokens": 105,
        "cache_read_tokens": 30, "cache_write_tokens": 20, "cache_write_1h_tokens": 5,
    }),
    91.75,
)]
#[case::uncached(
    false,
    false,
    serde_json::json!({"input_tokens": 100, "output_tokens": 5, "total_tokens": 105}),
    110.0,
)]
// pii hides the cache counts from the event but not from pricing.
#[case::cached_under_pii(
    true,
    true,
    serde_json::json!({"input_tokens": 100, "output_tokens": 5, "total_tokens": 105}),
    91.75,
)]
#[tokio::test]
async fn cache_write_counts_reach_the_response_event_unless_pii_is_active(
    #[case] cached: bool,
    #[case] pii: bool,
    #[case] expected_usage: serde_json::Value,
    #[case] expected_cost: f64,
) {
    let middleware = if pii {
        (*response_privacy(PrivacyAction::Redact)).clone()
    } else {
        ResolvedMiddleware::default()
    };

    let (wire, output) =
        response_received_wire(cache_usage(cached, cached.then_some(5)), middleware).await;

    assert_eq!(output.content, "cached answer");
    assert_eq!(wire["usage"], expected_usage);
    let wire_cost = wire["cost_usd"].as_f64().unwrap();
    assert!(
        (wire_cost - expected_cost).abs() < 1e-9,
        "expected {expected_cost}, got {wire_cost}"
    );
    assert!((output.total_cost_usd.unwrap() - expected_cost).abs() < 1e-9);
}

// Unsplit writes, 20 of them: 5m cost = fresh 50 + reads 3 + 20 * 1.25 + out 10 = 88;
// 1h cost = 50 + 3 + 20 * 2 + 10 = 103. A reported split wins over the TTL: 91.75.
#[rstest::rstest]
#[case::no_prompt_cache(None, None, 88.0)]
#[case::default_ttl(Some(PromptCacheSettings { ttl: None }), None, 88.0)]
#[case::five_minute_ttl(Some(PromptCacheSettings { ttl: Some(CacheTtl::FiveMinutes) }), None, 88.0)]
#[case::one_hour_ttl(Some(PromptCacheSettings { ttl: Some(CacheTtl::OneHour) }), None, 103.0)]
#[case::one_hour_ttl_with_split(Some(PromptCacheSettings { ttl: Some(CacheTtl::OneHour) }), Some(5), 91.75)]
#[tokio::test]
async fn cache_write_without_a_ttl_split_is_priced_at_the_prompt_cache_ttl(
    #[case] prompt_cache: Option<PromptCacheSettings>,
    #[case] writes_1h: Option<u32>,
    #[case] expected_cost: f64,
) {
    let middleware = ResolvedMiddleware {
        prompt_cache,
        ..ResolvedMiddleware::default()
    };

    let (wire, output) = response_received_wire(cache_usage(true, writes_1h), middleware).await;

    let wire_cost = wire["cost_usd"].as_f64().unwrap();
    assert!(
        (wire_cost - expected_cost).abs() < 1e-9,
        "expected {expected_cost}, got {wire_cost}"
    );
    assert!((output.total_cost_usd.unwrap() - expected_cost).abs() < 1e-9);
}

/// Scripted replies from a transport that reports the endpoint received `high`.
struct HighEffortTransport(ScriptedTransport);

#[async_trait::async_trait]
impl LlmTransport for HighEffortTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.0.complete(req).await
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Option<EffortResolution> {
        req.effort.map(|requested| EffortResolution {
            requested,
            resolved: Some("high".into()),
        })
    }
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

#[tokio::test]
async fn agent_output_carries_run_cumulative_cache_counts() {
    let (_, output) =
        response_received_wire(cache_usage(true, Some(5)), ResolvedMiddleware::default()).await;

    assert_eq!(
        (output.cache_read_tokens, output.cache_write_tokens),
        (30, 20)
    );
    // total_tokens is the raw provider count; budget_tokens is what the cache price
    // charges: 105 raw - 30 cache reads + ceil(30 * 0.1) = 78.
    assert_eq!(
        (
            output.input_tokens,
            output.output_tokens,
            output.total_tokens
        ),
        (100, 5, 105)
    );
    assert_eq!(output.budget_tokens, 78);
}

#[tokio::test]
async fn pii_agent_output_carries_no_cache_counts() {
    let (_, output) = response_received_wire(
        cache_usage(true, Some(5)),
        (*response_privacy(PrivacyAction::Redact)).clone(),
    )
    .await;

    assert_eq!(
        (output.cache_read_tokens, output.cache_write_tokens),
        (0, 0)
    );
    let usage = output.usage.expect("the reply reported usage");
    assert_eq!(
        (
            usage.cache_read_tokens,
            usage.cache_write_tokens,
            usage.cache_write_1h_tokens
        ),
        (None, None, None)
    );
    // Plain token counts stay visible under pii.
    assert_eq!(
        (usage.input_tokens, usage.output_tokens, usage.total_tokens),
        (100, 5, 105)
    );
}
