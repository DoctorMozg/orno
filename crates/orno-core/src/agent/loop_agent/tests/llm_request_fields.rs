//! What each `LlmRequest` the loop builds takes from its `AgentRequest`: the
//! retry policy and the completion cap.

use std::sync::Arc;

use rstest::rstest;

use super::helpers::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::agent::Agent;
use crate::events::InMemorySink;
use crate::llm::{LlmResponse, Usage};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::budget::ContextBudgetSettings;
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
