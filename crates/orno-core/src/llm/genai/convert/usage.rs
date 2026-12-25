//! Usage and cache-telemetry conversion from `genai` and raw wire bodies.

use genai::adapter::AdapterKind;
use serde_json::Value;

use crate::llm::Usage;
use crate::vocab::ReportedUsage;

/// Usage reported by a provider uses `Option<i32>` fields (genai
/// normalizes zero → None for cross-provider consistency). orno's
/// `Usage` is `u32`-tight because the budget enforcer math assumes
/// non-negative counters. Negative genai values — which shouldn't
/// happen but are representable — collapse to 0.
///
/// Returns `None` when the provider reported no usable token data so
/// downstream consumers can distinguish "the model used zero tokens"
/// from "the provider didn't say". Today no provider legitimately
/// reports `0/0/0`; collapsing that case to `None` keeps the budget
/// enforcer from charging zero against `max_total_tokens` and lets the
/// loop agent emit its degraded-enforcement `tracing::warn` rather than
/// silently bumping nothing.
pub(in crate::llm::genai) fn convert_usage(u: &genai::chat::Usage) -> Option<Usage> {
    #[expect(
        clippy::cast_sign_loss,
        reason = "negatives clamped to 0 by the guarded match arm above"
    )]
    fn nonneg(v: Option<i32>) -> u32 {
        match v {
            Some(n) if n > 0 => n as u32,
            _ => 0,
        }
    }
    let prompt = nonneg(u.prompt_tokens);
    let completion = nonneg(u.completion_tokens);
    let total = nonneg(u.total_tokens);
    if prompt == 0 && completion == 0 && total == 0 {
        return None;
    }
    let details = u.prompt_tokens_details.as_ref();
    let positive = |n: u32| (n > 0).then_some(n);
    let cache_read = details.and_then(|d| positive(nonneg(d.cached_tokens)));
    let cache_write = details.and_then(|d| positive(nonneg(d.cache_creation_tokens)));
    let cache_write_1h = details
        .and_then(|d| d.cache_creation_details.as_ref())
        .and_then(|split| positive(nonneg(split.ephemeral_1h_tokens)));
    Some(Usage {
        input_tokens: prompt,
        output_tokens: completion,
        // A missing or short provider total must not under-charge the budget.
        total_tokens: total.max(prompt.saturating_add(completion)),
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cache_write_1h_tokens: cache_write_1h,
    })
}

/// Read wire counts before adapter normalization can hide whether a field was reported.
pub(in crate::llm::genai) fn convert_reported_usage(
    adapter: AdapterKind,
    body: &Value,
) -> Option<ReportedUsage> {
    fn count(value: &Value) -> Option<u32> {
        u32::try_from(value.as_u64()?).ok()
    }

    let wire = &body["usage"];
    let usage = match adapter {
        AdapterKind::OpenAI => {
            let details = &wire["prompt_tokens_details"];
            // The OpenAI dialect already includes any cached tokens in the prompt count.
            ReportedUsage {
                input_tokens: count(&wire["prompt_tokens"]),
                output_tokens: count(&wire["completion_tokens"]),
                cache_read_tokens: count(&details["cached_tokens"]),
                cache_write_tokens: details
                    .get("cache_creation_tokens")
                    .or_else(|| details.get("cache_write_tokens"))
                    .and_then(count),
            }
        },
        AdapterKind::Anthropic => {
            let read = wire.get("cache_read_input_tokens");
            let write = wire.get("cache_creation_input_tokens");
            let cache_read_tokens = read.and_then(count);
            let cache_write_tokens = write.and_then(count);
            // Missing cache components contribute zero to Anthropic's total. An
            // invalid component leaves the total unknown to avoid undercounting.
            let input_tokens = count(&wire["input_tokens"]).and_then(|uncached| {
                let read = read.map_or(Some(0), |_| cache_read_tokens)?;
                let write = write.map_or(Some(0), |_| cache_write_tokens)?;
                uncached.checked_add(read)?.checked_add(write)
            });
            ReportedUsage {
                input_tokens,
                output_tokens: count(&wire["output_tokens"]),
                cache_read_tokens,
                cache_write_tokens,
            }
        },
        AdapterKind::Ollama => ReportedUsage {
            input_tokens: count(&body["prompt_eval_count"]),
            output_tokens: count(&body["eval_count"]),
            cache_read_tokens: count(&body["prompt_eval_cached_count"]),
            cache_write_tokens: None,
        },
        _ => return None,
    };
    (usage != ReportedUsage::default()).then_some(usage)
}

/// Usage a stream has reported so far, read like `convert_reported_usage`
/// with the total synthesized like `convert_usage`.
pub(in crate::llm::genai) fn convert_usage_snapshot(
    adapter: AdapterKind,
    body: &Value,
) -> Option<Usage> {
    let reported = convert_reported_usage(adapter, body)?;
    let input = reported.input_tokens.unwrap_or(0);
    let output = reported.output_tokens.unwrap_or(0);
    let upstream = body
        .pointer("/usage/total_tokens")
        .and_then(Value::as_u64)
        .and_then(|total| u32::try_from(total).ok())
        .unwrap_or(0);
    let positive = |n: Option<u32>| n.filter(|n| *n > 0);
    Some(Usage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: upstream.max(input.saturating_add(output)),
        cache_read_tokens: positive(reported.cache_read_tokens),
        cache_write_tokens: positive(reported.cache_write_tokens),
        cache_write_1h_tokens: None,
    })
}
