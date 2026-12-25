//! Usage summary attached to a script host call or tape entry.

use serde::{Deserialize, Serialize};

use crate::util::is_zero_u64;

/// What a call charged to the run budget, so a replay spends the same.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct CallUsage {
    /// Tokens charged to the token budget.
    pub total_tokens: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_read_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_write_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Raw provider total, kept only when it exceeds
    /// [`CallUsage::implied_raw_total`]; reporting only, never charged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_total_tokens: Option<u64>,
}

impl CallUsage {
    /// The raw total a line without `raw_total_tokens` stands for: older tapes
    /// and calls whose raw total is the larger of the charge and the split.
    #[must_use]
    pub fn implied_raw_total(&self) -> u64 {
        self.total_tokens
            .max(self.input_tokens.saturating_add(self.output_tokens))
    }
}
