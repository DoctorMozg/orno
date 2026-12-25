//! Usage and cache-telemetry conversion from `genai` and raw wire bodies.

use genai::adapter::AdapterKind;
use serde_json::{Map, Value};

use crate::llm::Usage;
use crate::vocab::ReportedUsage;

/// Ollama reports usage as top-level fields of its final `done` line.
pub(in crate::llm::genai) const OLLAMA_USAGE_KEYS: [&str; 3] = [
    "prompt_eval_count",
    "eval_count",
    "prompt_eval_cached_count",
];

/// Adapter-decoded wire usage accumulated from one response body or a sequence of
/// streaming frames. Cache fields distinguish absent (`None`) from invalid
/// (`Some(Err(()))`), because Anthropic's input total sums uncached and cache counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::llm::genai) struct WireUsage {
    input: Option<u32>,
    output: Option<u32>,
    total: Option<u32>,
    cache_read: Option<Result<u32, ()>>,
    cache_write: Option<Result<u32, ()>>,
}

impl WireUsage {
    /// Decode one complete raw response body, treating explicit `null` cache keys as unreadable.
    pub(in crate::llm::genai) fn from_body(adapter: AdapterKind, body: &Value) -> Self {
        let mut parsed = Self::default();
        parsed.merge_fields(
            adapter,
            body.get("usage").and_then(Value::as_object),
            body,
            false,
        );
        parsed
    }

    /// Merge one streaming frame, ignoring `null` fields that gateways emit for uncounted metrics.
    pub(in crate::llm::genai) fn record_frame(
        &mut self,
        adapter: AdapterKind,
        usage: Option<&Map<String, Value>>,
        frame: &Value,
    ) -> bool {
        if !supports_wire_usage(adapter) {
            return false;
        }
        self.merge_fields(adapter, usage, frame, true);
        usage.is_some_and(|fields| fields.values().any(|value| !value.is_null()))
            || OLLAMA_USAGE_KEYS
                .iter()
                .any(|key| frame.get(key).is_some_and(|value| !value.is_null()))
    }

    fn merge_fields(
        &mut self,
        adapter: AdapterKind,
        usage: Option<&Map<String, Value>>,
        root: &Value,
        skip_nulls: bool,
    ) {
        if !supports_wire_usage(adapter) {
            return;
        }
        let count = |value: &Value| value.as_u64().and_then(|n| u32::try_from(n).ok()).ok_or(());
        let wire = |key: &str| {
            usage
                .and_then(|map| map.get(key))
                .filter(|value| !skip_nulls || !value.is_null())
        };
        let top = |key: &str| {
            root.get(key)
                .filter(|value| !skip_nulls || !value.is_null())
        };
        if let Some(total) = wire("total_tokens") {
            self.total = count(total).ok();
        }
        let (input, output) = match adapter {
            AdapterKind::OpenAI => {
                if let Some(details) = wire("prompt_tokens_details") {
                    self.cache_read = details.get("cached_tokens").map(count);
                    self.cache_write = details
                        .get("cache_creation_tokens")
                        .or_else(|| details.get("cache_write_tokens"))
                        .map(count);
                }
                (wire("prompt_tokens"), wire("completion_tokens"))
            },
            AdapterKind::Anthropic => {
                if let Some(read) = wire("cache_read_input_tokens") {
                    self.cache_read = Some(count(read));
                }
                if let Some(write) = wire("cache_creation_input_tokens") {
                    self.cache_write = Some(count(write));
                }
                (wire("input_tokens"), wire("output_tokens"))
            },
            AdapterKind::Ollama => {
                if let Some(read) = top("prompt_eval_cached_count") {
                    self.cache_read = Some(count(read));
                }
                (top("prompt_eval_count"), top("eval_count"))
            },
            _ => return,
        };
        if let Some(input) = input {
            self.input = count(input).ok();
        }
        if let Some(output) = output {
            self.output = count(output).ok();
        }
    }

    pub(in crate::llm::genai) fn into_reported(
        self,
        adapter: AdapterKind,
    ) -> Option<ReportedUsage> {
        if !supports_wire_usage(adapter) {
            return None;
        }
        let cache_read_tokens = self.cache_read.and_then(Result::ok);
        let cache_write_tokens = self.cache_write.and_then(Result::ok);
        // Missing cache components contribute zero to Anthropic's total. An invalid
        // component leaves the total unknown to avoid undercounting.
        let input_tokens = if adapter == AdapterKind::Anthropic {
            self.input.and_then(|uncached| {
                let read = self.cache_read.unwrap_or(Ok(0)).ok()?;
                let write = self.cache_write.unwrap_or(Ok(0)).ok()?;
                uncached.checked_add(read)?.checked_add(write)
            })
        } else {
            self.input
        };
        let reported = ReportedUsage {
            input_tokens,
            output_tokens: self.output,
            cache_read_tokens,
            cache_write_tokens,
        };
        (reported != ReportedUsage::default()).then_some(reported)
    }

    pub(in crate::llm::genai) fn into_usage(self, adapter: AdapterKind) -> Option<Usage> {
        let reported = self.into_reported(adapter)?;
        let input_tokens = reported.input_tokens.unwrap_or(0);
        let output_tokens = reported.output_tokens.unwrap_or(0);
        let positive = |n: Option<u32>| n.filter(|&n| n > 0);
        Some(Usage {
            input_tokens,
            output_tokens,
            total_tokens: self
                .total
                .unwrap_or(0)
                .max(input_tokens.saturating_add(output_tokens)),
            cache_read_tokens: positive(reported.cache_read_tokens),
            cache_write_tokens: positive(reported.cache_write_tokens),
            cache_write_1h_tokens: None,
        })
    }
}

fn supports_wire_usage(adapter: AdapterKind) -> bool {
    matches!(
        adapter,
        AdapterKind::OpenAI | AdapterKind::Anthropic | AdapterKind::Ollama
    )
}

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
    WireUsage::from_body(adapter, body).into_reported(adapter)
}

/// Usage a stream has reported so far, read like `convert_reported_usage`
/// with the total synthesized like `convert_usage`.
pub(in crate::llm::genai) fn convert_usage_snapshot(
    adapter: AdapterKind,
    body: &Value,
) -> Option<Usage> {
    WireUsage::from_body(adapter, body).into_usage(adapter)
}
