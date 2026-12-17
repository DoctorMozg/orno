//! What each `LlmRequest` the loop builds takes from its `AgentRequest`: the
//! retry policy and the completion cap.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rstest::rstest;

use super::helpers::{
    CapturingTransport, EchoTool, RecordingScriptedTransport, agent_with_tools, request,
    text_response, tool_calls_response,
};
use crate::agent::Agent;
use crate::error::AgentError;
use crate::events::InMemorySink;
use crate::llm::{
    DestinationPolicy, Effort, EffortResolution, EndpointOverride, LlmRequest, LlmResponse,
    PreparedCompletion, Usage,
};
use crate::middleware::budget::ContextBudgetSettings;
use crate::middleware::cache::CacheTelemetrySettings;
use crate::middleware::privacy::{BlockReason, Disposition};
use crate::middleware::{MiddlewareStage, ResolvedMiddleware, StageOutcome, StageRequest};
use crate::pipeline::RetryPolicy;
use crate::tool::ToolEffect;

/// Shared with the history-summary test, so both loop paths are held to the same policy.
pub(super) const CUSTOM_RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 7,
    base_delay_ms: 11,
    max_delay_ms: 1_300,
};

#[tokio::test]
async fn retry_policy_of_the_agent_request_reaches_every_turn_request() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "EchoTool", serde_json::json!({}))]),
        text_response("done"),
    ]));
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"))],
    );
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.allowed_tools = vec!["EchoTool".into()];
    req.retry = CUSTOM_RETRY;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run must succeed");

    assert_eq!(out.content, "done");
    assert_eq!(transport.retry_seen(), [CUSTOM_RETRY, CUSTOM_RETRY]);
}

async fn single_turn_caps(budget: u64, max_output_tokens: Option<u32>) -> Vec<Option<u32>> {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());
    let mut req = request();
    req.policy.max_total_tokens = budget;
    req.policy.max_output_tokens = max_output_tokens;

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run must succeed");
    transport.max_tokens_seen()
}

// An explicit `max_output_tokens` is sent as is, even above the budget-derived 16,384 limit.
#[rstest]
#[case::max_output_below_a_large_budget(4_000_000, Some(500), Some(500))]
#[case::max_output_below_a_small_budget(1_000, Some(500), Some(500))]
#[case::max_output_above_the_budget_derived_limit(4_000_000, Some(20_000), Some(20_000))]
#[case::budget_below_max_output(1_000, Some(2_000), Some(1_000))]
#[case::unset_with_a_large_budget(4_000_000, None, None)]
#[case::unset_with_a_small_budget(1_000, None, Some(1_000))]
#[tokio::test]
async fn completion_cap_is_the_smallest_bound(
    #[case] budget: u64,
    #[case] max_output_tokens: Option<u32>,
    #[case] expected: Option<u32>,
) {
    assert_eq!(
        single_turn_caps(budget, max_output_tokens).await,
        [expected]
    );
}

#[tokio::test]
async fn completion_cap_drops_to_the_remaining_budget_once_it_is_below_max_output_tokens() {
    let first = LlmResponse {
        usage: Some(Usage {
            input_tokens: 200,
            output_tokens: 200,
            total_tokens: 400,
            ..Usage::default()
        }),
        ..tool_calls_response(&[("c1", "EchoTool", serde_json::json!({}))])
    };
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        first,
        text_response("done"),
    ]));
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"))],
    );
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 1;
    req.policy.max_total_tokens = 1_000;
    req.policy.max_output_tokens = Some(700);
    req.allowed_tools = vec!["EchoTool".into()];

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run must succeed");

    assert_eq!(transport.max_tokens_seen(), [Some(700), Some(600)]);
}

// The context-budget fitter caps at `completion_reserve`; the smallest of the three bounds wins.
#[rstest]
#[case::max_output_below_the_reserve(4_000_000, Some(300), Some(300))]
#[case::reserve_below_max_output(4_000_000, Some(5_000), Some(1_000))]
#[case::unset_keeps_the_reserve(4_000_000, None, Some(1_000))]
#[case::small_budget_below_reserve_and_max_output(600, Some(5_000), Some(600))]
#[tokio::test]
async fn completion_cap_under_context_budget_takes_max_output_tokens(
    #[case] budget: u64,
    #[case] max_output_tokens: Option<u32>,
    #[case] expected: Option<u32>,
) {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("done")]));
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());
    let mut req = request();
    req.policy.max_total_tokens = budget;
    req.policy.max_output_tokens = max_output_tokens;
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 100_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run must succeed");

    assert_eq!(transport.max_tokens_seen(), [expected]);
}

struct EditRequestFields {
    cap: Option<u32>,
    deadline: Option<Instant>,
    retry: RetryPolicy,
}

#[async_trait]
impl MiddlewareStage for EditRequestFields {
    fn name(&self) -> &'static str {
        "request_editor"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        stage.request.max_tokens = self.cap;
        stage.request.retry = self.retry;
        stage.request.deadline = self.deadline;
        stage.request.provider = Arc::from("anthropic");
        stage.request.model = Arc::from("alternative-model");
        stage.request.cache_telemetry = !stage.request.cache_telemetry;
        stage.request.tools = Arc::default();
        stage.request.temperature = Some(0.5);
        Arc::make_mut(
            stage
                .request
                .endpoint
                .as_mut()
                .expect("override in fixture"),
        )
        .headers
        .insert("x-owner".into(), "edited".into());
        StageOutcome::Continue
    }
}

const ZEROED_RETRY: RetryPolicy = RetryPolicy {
    max_attempts: 10,
    base_delay_ms: 0,
    max_delay_ms: 0,
};
const LONGER_DELAY: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    base_delay_ms: 2_000,
    max_delay_ms: 3_000,
};

const CROSSED_DELAYS: RetryPolicy = RetryPolicy {
    max_attempts: 3,
    base_delay_ms: 2_000,
    max_delay_ms: 1,
};
const VALID_DELAYS: RetryPolicy = RetryPolicy {
    max_delay_ms: CROSSED_DELAYS.base_delay_ms,
    ..CROSSED_DELAYS
};

#[rstest]
#[case::cleared(None, None, false, ZEROED_RETRY, CUSTOM_RETRY)]
#[case::raised(Some(u32::MAX), Some(30), false, ZEROED_RETRY, CUSTOM_RETRY)]
#[case::cleared_under_context_budget(None, None, true, ZEROED_RETRY, CUSTOM_RETRY)]
#[case::raised_under_context_budget(Some(u32::MAX), Some(30), true, ZEROED_RETRY, CUSTOM_RETRY)]
#[case::tightened(Some(250), Some(-30), true, LONGER_DELAY, LONGER_DELAY)]
#[case::crossed_delays(Some(0), None, false, CROSSED_DELAYS, VALID_DELAYS)]
#[tokio::test]
async fn stages_preserve_the_loop_request_fields(
    #[case] cap: Option<u32>,
    #[case] deadline_offset: Option<i32>,
    #[case] budgeted: bool,
    #[case] staged_retry: RetryPolicy,
    #[case] expected_retry: RetryPolicy,
) {
    let transport = Arc::new(CapturingTransport::new(vec![text_response("done")]));
    let deadline = Instant::now() + Duration::from_secs(90);
    let staged_deadline = deadline_offset.map(|seconds| {
        let offset = Duration::from_secs(u64::from(seconds.unsigned_abs()));
        if seconds < 0 {
            deadline
                .checked_sub(offset)
                .expect("offset fits inside fixture deadline")
        } else {
            deadline + offset
        }
    });
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"))],
    )
    .with_middleware_stage(Arc::new(EditRequestFields {
        cap,
        deadline: staged_deadline,
        retry: staged_retry,
    }));
    let mut req = request();
    req.policy.max_output_tokens = Some(500);
    req.allowed_tools = vec!["EchoTool".into()];
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: None,
        headers: BTreeMap::from([("x-owner".into(), "user@example.test".into())]),
    }));
    req.retry = CUSTOM_RETRY;
    req.deadline = Some(deadline);
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: budgeted.then_some(ContextBudgetSettings {
            window_tokens: 100_000,
            completion_reserve: 1_000,
            tools: None,
        }),
        cache_telemetry: budgeted.then_some(CacheTelemetrySettings {}),
        pii: super::helpers::resolved_pii(&[super::helpers::email_rule()])
            .pii
            .clone(),
        ..ResolvedMiddleware::default()
    });
    let (provider, model) = (Arc::clone(&req.provider), Arc::clone(&req.model));

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("run must succeed");

    let sent = transport.requests();
    let [seen] = sent.as_slice() else {
        panic!("expected exactly one request");
    };
    assert_eq!(seen.tools.len(), 1);
    assert_eq!(seen.tools[0].name, "EchoTool");
    assert_eq!(
        seen.endpoint.as_ref().unwrap().headers["x-owner"],
        "[REDACTED:EMAIL]"
    );
    assert_eq!(seen.temperature, None);
    assert_eq!(
        (
            &seen.provider,
            &seen.model,
            seen.cache_telemetry,
            seen.max_tokens,
            seen.deadline,
            seen.retry
        ),
        (
            &provider,
            &model,
            budgeted,
            Some(cap.filter(|&cap| cap > 0).unwrap_or(500).min(500)),
            Some(staged_deadline.unwrap_or(deadline).min(deadline)),
            expected_retry
        ),
    );
}

/// Records the endpoint headers of every request it answers.
#[derive(Default)]
struct HeaderRecordingTransport {
    headers_seen: Mutex<Vec<BTreeMap<String, String>>>,
}

#[async_trait::async_trait]
impl crate::llm::LlmTransport for HeaderRecordingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, crate::error::LlmError> {
        let headers = req
            .endpoint
            .as_ref()
            .map(|endpoint| endpoint.headers.clone())
            .unwrap_or_default();
        self.headers_seen.lock().unwrap().push(headers);
        Ok(text_response("done"))
    }
}

const TENANT_KEY: &str = "tenant-key-4711";

// The recognizer matches the credential itself, so only the credential-header rule keeps it intact.
#[rstest]
#[case::azure_style("openai", "api-key")]
#[case::gateway_x_api_key("openrouter", "X-Api-Key")]
#[case::lower_x_api_key("openai", "x-api-key")]
#[case::proxy_authorization("ollama", "Proxy-Authorization")]
#[tokio::test]
async fn credential_header_reaches_the_transport_verbatim_under_pii(
    #[case] provider: &str,
    #[case] header: &str,
) {
    let transport = Arc::new(HeaderRecordingTransport::default());
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());
    let mut req = request();
    req.provider = Arc::from(provider);
    req.endpoint = Some(Arc::new(EndpointOverride {
        base_url: Some("https://gateway.example/v1".into()),
        headers: BTreeMap::from([(header.to_string(), TENANT_KEY.to_string())]),
    }));
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(serde_json::json!({
        "pii": {"recognizers": [
            {"id": "tenant_key", "kind": "regex", "pattern": "tenant-key-\\d+", "action": "redact"}
        ]}
    }))
    .unwrap();
    req.middleware = Arc::new(config.resolve(None));

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("a credential header is not privacy-checked content");

    let seen = transport.headers_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].get(header).map(String::as_str), Some(TENANT_KEY));
}

/// Whether probes were allowed, and how `BLOCKED_DESTINATION` fared, as one transport method saw it.
type PolicySeen = (bool, Result<(), Disposition>);

const BLOCKED_DESTINATION: &str = "https://blocked.example/v1";

/// Records what the loop's destination policy allows, from both policy-taking methods.
#[derive(Default)]
struct PolicyRecordingTransport {
    effort_seen: Mutex<Vec<PolicySeen>>,
    protected_seen: Mutex<Vec<PolicySeen>>,
}

fn observe(policy: &DestinationPolicy) -> PolicySeen {
    let checked = match policy.check_destination(BLOCKED_DESTINATION) {
        Ok(()) => Ok(()),
        Err(AgentError::PrivacyBlocked { decision }) => Err(decision.disposition),
        Err(other) => panic!("expected PrivacyBlocked, got {other:?}"),
    };
    (policy.allows_unprepared_probe(), checked)
}

#[async_trait::async_trait]
impl crate::llm::LlmTransport for PolicyRecordingTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, crate::error::LlmError> {
        Ok(text_response("done"))
    }

    async fn prepare_protected(
        &self,
        req: LlmRequest,
        policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        self.protected_seen.lock().unwrap().push(observe(policy));
        Ok(self.complete(req))
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        policy: &DestinationPolicy,
    ) -> Option<EffortResolution> {
        self.effort_seen.lock().unwrap().push(observe(policy));
        req.effort.map(|requested| EffortResolution {
            requested,
            resolved: None,
        })
    }
}

fn middleware(pii: bool) -> Arc<ResolvedMiddleware> {
    if !pii {
        return Arc::new(ResolvedMiddleware::default());
    }
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(serde_json::json!({
        "pii": {"recognizers": [
            {"id": "blocked_host", "kind": "regex", "pattern": "blocked\\.example", "action": "redact"}
        ]}
    }))
    .unwrap();
    Arc::new(config.resolve(None))
}

// Only `pii` routes the call through `prepare_protected`, so without it that method may stay unseen.
#[rstest]
#[case::pii(true, (false, Err(Disposition::Blocked(BlockReason::Identity))))]
#[case::no_pii(false, (true, Ok(())))]
#[tokio::test]
async fn loop_hands_the_transport_the_policy_its_middleware_implies(
    #[case] pii: bool,
    #[case] expected: PolicySeen,
) {
    let transport = Arc::new(PolicyRecordingTransport::default());
    let agent = agent_with_tools(transport.clone(), Arc::new(InMemorySink::new()), Vec::new());
    let mut req = request();
    req.effort = Some(Effort::High);
    req.middleware = middleware(pii);

    agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("the run must finish");

    let effort_seen = transport.effort_seen.lock().unwrap().clone();
    let protected_seen = transport.protected_seen.lock().unwrap().clone();
    assert!(!effort_seen.is_empty(), "resolve_effort was never called");
    assert!(
        effort_seen.iter().all(|seen| *seen == expected),
        "{effort_seen:?}"
    );
    if pii {
        assert!(
            !protected_seen.is_empty(),
            "prepare_protected was never called"
        );
    }
    assert!(
        protected_seen.iter().all(|seen| *seen == expected),
        "{protected_seen:?}"
    );
}
