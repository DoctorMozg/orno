use super::subagent::{agent_with_subagents, child_agent_config};
use crate::agent::Agent;
use crate::error::AgentError;
use crate::events::{BudgetKind, Event, InMemorySink};
use crate::llm::{LlmResponse, Usage};
use crate::pipeline::Price;
use crate::test_support::agent::{
    EchoTool, RecordingScriptedTransport, agent_with_tools, request, text_response,
    tool_calls_response,
};
use crate::tool::ToolEffect;
use std::sync::Arc;

/// 10 USD per million input tokens and 20 per million output tokens.
const PRICE: Price = Price {
    input_usd_per_mtok: 10.0,
    output_usd_per_mtok: 20.0,
    cache_read_usd_per_mtok: None,
    cache_write_usd_per_mtok: None,
    cache_write_1h_usd_per_mtok: None,
};

/// A call of 10k prompt and 5k completion tokens costs exactly 0.20 USD at `PRICE`.
fn billed(mut response: LlmResponse) -> LlmResponse {
    response.usage = Some(Usage {
        input_tokens: 10_000,
        output_tokens: 5_000,
        total_tokens: 15_000,
        ..Default::default()
    });
    response
}

/// Parent delegates to `child`, the child answers, then the parent answers;
/// each of the three calls costs 0.20 USD.
fn delegation_script() -> Vec<LlmResponse> {
    vec![
        billed(tool_calls_response(&[(
            "c1",
            "subagent_child",
            serde_json::json!({"prompt": "go"}),
        )])),
        billed(text_response("child done")),
        billed(text_response("parent done")),
    ]
}

fn parent_request(max_cost_usd: f64) -> crate::agent::AgentRequest {
    let mut req = request();
    req.policy.max_iterations = 4;
    req.policy.max_total_tokens = 1_000_000;
    req.policy.max_tool_calls = 4;
    req.policy.max_subagent_depth = 1;
    req.policy.max_cost_usd = Some(max_cost_usd);
    req.allowed_tools = vec!["subagent.child".into()];
    req.price = Some(PRICE);
    req
}

fn priced_child() -> crate::pipeline::AgentConfig {
    let mut child = child_agent_config();
    child.price = Some(PRICE);
    child.policy.max_total_tokens = 1_000_000;
    child
}

fn response_costs(sink: &InMemorySink) -> Vec<Option<f64>> {
    sink.snapshot()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::LlmResponseReceived { cost_usd, .. } => Some(cost_usd),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn child_spend_accumulates_into_the_parent_total() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(delegation_script()));
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", priced_child())],
        vec![],
    );

    let out = agent
        .run("run_test", "n", parent_request(1.0))
        .await
        .result
        .expect("0.60 USD fits a 1.00 USD limit");

    let total = out.total_cost_usd.expect("a priced agent reports its cost");
    assert!(
        (total - 0.6).abs() < 1e-9,
        "parent + child + parent = 0.60, got {total}"
    );
    let costs = response_costs(&sink);
    assert_eq!(costs.len(), 3);
    for cost in costs {
        assert!((cost.expect("every call is priced") - 0.2).abs() < 1e-9);
    }
}

#[tokio::test]
async fn limit_is_breached_by_the_sum_across_the_tree() {
    // Each loop alone stays under 0.50 USD; only the tree total crosses it.
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(delegation_script()));
    let agent = agent_with_subagents(
        transport,
        sink.clone(),
        vec![("child", priced_child())],
        vec![],
    );

    let err = agent
        .run("run_test", "n", parent_request(0.5))
        .await
        .result
        .expect_err("0.60 USD must trip a 0.50 USD limit");

    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Cost
            }
        ),
        "expected BudgetExceeded(Cost), got {err:?}",
    );
}

#[tokio::test]
async fn a_spent_limit_stops_the_next_call_before_it_is_made() {
    // The parent's and the child's 0.20 USD each spend the 0.40 USD limit
    // exactly; the parent must not send its closing request.
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(delegation_script()));
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("child", priced_child())],
        vec![],
    );

    let err = agent
        .run("run_test", "n", parent_request(0.4))
        .await
        .result
        .expect_err("0.40 USD is spent after two calls");

    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Cost
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        transport.max_tokens_seen().len(),
        2,
        "no third request may be sent once the limit is spent",
    );
}

#[tokio::test]
async fn unpriced_agent_reports_no_cost() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![billed(
        text_response("hi"),
    )]));
    let agent = agent_with_subagents(transport, sink.clone(), vec![], vec![]);
    let mut req = request();
    req.policy.max_total_tokens = 1_000_000;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("no limit, no price");

    assert_eq!(out.total_cost_usd, None);
    assert_eq!(response_costs(&sink), vec![None]);
}

/// 12k prompt tokens, 9k of them cache reads, and 3k completion tokens: 15k raw.
pub(super) fn cache_hit_usage() -> Usage {
    Usage {
        input_tokens: 12_000,
        output_tokens: 3_000,
        total_tokens: 15_000,
        cache_read_tokens: Some(9_000),
        ..Default::default()
    }
}

pub(super) fn cache_hit(mut response: LlmResponse) -> LlmResponse {
    response.usage = Some(cache_hit_usage());
    response
}

/// `PRICE` with cache reads at a tenth of the input price.
pub(super) const CACHE_PRICE: Price = Price {
    cache_read_usd_per_mtok: Some(1.0),
    ..PRICE
};

/// The usage of every `llm_response_received` that reported one, in order.
pub(super) fn response_usages(sink: &InMemorySink) -> Vec<Usage> {
    sink.snapshot()
        .into_iter()
        .filter_map(|e| match e.event {
            Event::LlmResponseReceived { usage, .. } => usage,
            _ => None,
        })
        .collect()
}

pub(super) fn response_total_tokens(sink: &InMemorySink) -> Vec<u32> {
    response_usages(sink)
        .into_iter()
        .map(|usage| usage.total_tokens)
        .collect()
}

#[rstest::rstest]
#[case::cache_priced(Some(1.0), true)]
#[case::cache_unpriced(None, false)]
#[tokio::test]
async fn cached_prompt_tokens_count_at_the_cache_price(
    #[case] cache_price: Option<f64>,
    #[case] fits: bool,
) {
    // 15k raw tokens against a 10k cap; the 9k cache reads count as 900 at a
    // tenth of the input price, so the call charges 6.9k.
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![cache_hit(
        text_response("hi"),
    )]));
    let agent = agent_with_subagents(transport, sink.clone(), vec![], vec![]);
    let mut req = request();
    req.policy.max_total_tokens = 10_000;
    req.price = Some(Price {
        cache_read_usd_per_mtok: cache_price,
        ..PRICE
    });

    let result = agent.run("run_test", "n", req).await.result;

    assert_eq!(
        response_total_tokens(&sink),
        vec![15_000],
        "the per-request event keeps the provider's raw total"
    );
    if fits {
        let out = result.expect("cache reads fit the cap at their price");
        assert_eq!(
            out.total_tokens, 15_000,
            "AgentOutput.total_tokens is the raw provider total"
        );
        assert_eq!(
            out.budget_tokens, 6_900,
            "AgentOutput.budget_tokens is the price-weighted spend"
        );
    } else {
        assert!(
            matches!(
                result,
                Err(AgentError::BudgetExceeded {
                    kind: BudgetKind::Tokens
                })
            ),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn an_unpriced_agent_charges_the_raw_total_when_the_provider_total_is_short() {
    // The provider reports a 50-token total for a 100 + 25 split; the split wins.
    let mut reply = text_response("hi");
    reply.usage = Some(Usage {
        input_tokens: 100,
        output_tokens: 25,
        total_tokens: 50,
        ..Default::default()
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![reply]));
    let agent = agent_with_subagents(transport, Arc::new(InMemorySink::new()), vec![], vec![]);
    let mut req = request();
    req.policy.max_total_tokens = 1_000;

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("125 tokens fit a 1k cap");

    assert_eq!(out.total_tokens, 125, "raw total");
    assert_eq!(out.budget_tokens, 125, "unpriced spend is the raw total");
}

#[tokio::test]
async fn missing_usage_leaves_the_response_unmetered() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![text_response("hi")]));
    let agent = agent_with_subagents(transport, sink.clone(), vec![], vec![]);
    let mut req = request();
    req.policy.max_cost_usd = Some(0.1);
    req.price = Some(PRICE);

    let out = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect("without a usage block nothing can be charged");

    assert_eq!(out.total_cost_usd, Some(0.0));
    assert_eq!(response_costs(&sink), vec![None]);
}

/// 10k prompt tokens, 8k of them unsplit cache writes, and 5k completion tokens.
fn billed_with_cache_writes(mut response: LlmResponse) -> LlmResponse {
    response.usage = Some(Usage {
        input_tokens: 10_000,
        output_tokens: 5_000,
        total_tokens: 15_000,
        cache_write_tokens: Some(8_000),
        ..Default::default()
    });
    response
}

/// Five tool turns and a closing answer: six calls if no limit intervenes.
fn cache_writing_script() -> Vec<LlmResponse> {
    let mut script: Vec<_> = (1..=5)
        .map(|n| {
            billed_with_cache_writes(tool_calls_response(&[(
                &format!("c{n}"),
                "EchoTool",
                serde_json::json!({}),
            )]))
        })
        .collect();
    script.push(billed_with_cache_writes(text_response("done")));
    script
}

#[rstest::rstest]
// Writes at the input price: 0.20 per call (as `billed`), so 0.80 > 0.70 on call 4.
#[case::unset_write_prices(None, None, 4)]
// fresh 2k * 10 = 0.02, writes 8k * 25 = 0.20, out 5k * 20 = 0.10: 0.32 per call, 0.96 on call 3.
#[case::five_minute_price(Some(25.0), None, 3)]
// Unsplit writes default to 5m, whose unset price is the input price: same as unset.
#[case::only_one_hour_price(None, Some(40.0), 4)]
#[tokio::test]
async fn cache_write_prices_trip_the_cost_limit_earlier(
    #[case] write_price: Option<f64>,
    #[case] write_1h_price: Option<f64>,
    #[case] calls_until_breach: usize,
) {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(cache_writing_script()));
    let tool = Arc::new(EchoTool::new(ToolEffect::ReadOnly, "ok"));
    let agent = agent_with_tools(transport.clone(), sink.clone(), vec![tool]);
    let mut req = request();
    req.policy.max_iterations = 10;
    req.policy.max_tool_calls = 10;
    req.policy.max_total_tokens = 1_000_000;
    req.policy.max_cost_usd = Some(0.7);
    req.allowed_tools = vec!["EchoTool".into()];
    req.price = Some(Price {
        cache_write_usd_per_mtok: write_price,
        cache_write_1h_usd_per_mtok: write_1h_price,
        ..PRICE
    });

    let err = agent
        .run("run_test", "n", req)
        .await
        .result
        .expect_err("six calls cost more than 0.70 USD at any write price");

    assert!(
        matches!(
            err,
            AgentError::BudgetExceeded {
                kind: BudgetKind::Cost
            }
        ),
        "{err:?}"
    );
    assert_eq!(transport.max_tokens_seen().len(), calls_until_breach);
    assert_eq!(response_costs(&sink).len(), calls_until_breach);
}
