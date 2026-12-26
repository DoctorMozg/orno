//! Model pricing and cache-weighted cost/budget calculations.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::vocab::{CacheTtl, Usage};

/// Model prices in USD per million tokens. Without a cache-read price,
/// cached prompt tokens are charged at the input price.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Price {
    pub input_usd_per_mtok: f64,
    pub output_usd_per_mtok: f64,
    /// Price of prompt tokens served from the provider cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_usd_per_mtok: Option<f64>,
    /// Price of prompt tokens written to the provider cache with the 5-minute
    /// TTL; unset means the input price. Anthropic charges 1.25x input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_usd_per_mtok: Option<f64>,
    /// Price of prompt tokens written to the provider cache with the 1-hour
    /// TTL; unset means the input price. Anthropic charges 2x input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_usd_per_mtok: Option<f64>,
}

impl Price {
    /// Create a `Price` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(input_usd_per_mtok: f64, output_usd_per_mtok: f64) -> Self {
        Self {
            input_usd_per_mtok,
            output_usd_per_mtok,
            cache_read_usd_per_mtok: None,
            cache_write_usd_per_mtok: None,
            cache_write_1h_usd_per_mtok: None,
        }
    }
}

impl Price {
    /// Cost of one call's reported usage; writes without a TTL split count as 5m.
    #[must_use]
    pub fn cost_usd(self, usage: &Usage) -> f64 {
        self.cost_usd_with_write_ttl(usage, CacheTtl::FiveMinutes)
    }

    /// Cost of one call's reported usage, pricing cache writes the provider
    /// reported without a 5m/1h split at `unsplit_writes`.
    #[must_use]
    pub fn cost_usd_with_write_ttl(self, usage: &Usage, unsplit_writes: CacheTtl) -> f64 {
        let prompt = usage.input_tokens;
        let reads = usage.cache_read_tokens.unwrap_or(0).min(prompt);
        let writes = usage.cache_write_tokens.unwrap_or(0).min(prompt - reads);
        let writes_1h = match (usage.cache_write_1h_tokens, unsplit_writes) {
            (Some(reported), _) => reported.min(writes),
            (None, CacheTtl::OneHour) => writes,
            (None, CacheTtl::FiveMinutes) => 0,
        };
        let fresh = prompt - reads - writes;
        let input = self.input_usd_per_mtok;
        (f64::from(fresh) * input
            + f64::from(reads) * self.cache_read_usd_per_mtok.unwrap_or(input)
            + f64::from(writes - writes_1h) * self.cache_write_usd_per_mtok.unwrap_or(input)
            + f64::from(writes_1h) * self.cache_write_1h_usd_per_mtok.unwrap_or(input)
            + f64::from(usage.output_tokens) * self.output_usd_per_mtok)
            / 1_000_000.0
    }

    /// Tokens one call charges against `max_total_tokens`: the raw total, with
    /// cache reads at the cache-read to input price ratio and writes at 1:1.
    #[must_use]
    pub fn budget_tokens(self, usage: &Usage) -> u64 {
        let total = usage.raw_total_tokens();
        let cached = self.discounted_cache_reads(usage);
        let Some(cache_price) = self.cache_read_usd_per_mtok else {
            return total;
        };
        if cached == 0 || self.input_usd_per_mtok <= 0.0 {
            return total;
        }
        let ratio = (cache_price / self.input_usd_per_mtok).min(1.0);
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "ratio is in [0, 1], so the product stays within the u32 cache count"
        )]
        let weighted = (f64::from(cached) * ratio).ceil() as u64;
        total.saturating_sub(u64::from(cached)) + weighted
    }

    /// Cache reads that get the cache price, never more than the prompt.
    fn discounted_cache_reads(self, usage: &Usage) -> u32 {
        if self.cache_read_usd_per_mtok.is_none() {
            return 0;
        }
        usage.cache_read_tokens.unwrap_or(0).min(usage.input_tokens)
    }
}
