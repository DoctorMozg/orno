//! Reasoning-effort levels, wire formats, and request option rendering.

use genai::chat::{ChatOptions, ReasoningEffort};
use serde_json::json;

use crate::llm::Effort;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Level {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

pub(super) const LEVELS: [(&str, Level); 7] = [
    ("none", Level::Off),
    ("minimal", Level::Minimal),
    ("low", Level::Low),
    ("medium", Level::Medium),
    ("high", Level::High),
    ("xhigh", Level::XHigh),
    ("max", Level::Max),
];

impl Level {
    pub(super) fn keyword(self) -> &'static str {
        LEVELS[self as usize].0
    }
}

impl From<Effort> for Level {
    fn from(effort: Effort) -> Self {
        match effort {
            Effort::None => Self::Off,
            Effort::Low => Self::Low,
            Effort::Medium => Self::Medium,
            Effort::High => Self::High,
            Effort::XHigh => Self::XHigh,
            Effort::Max => Self::Max,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum RequestFormat {
    Completions,
    AnthropicEffort { adaptive: bool },
    AnthropicBudget,
    OllamaLevel,
    OllamaSwitch,
}

#[derive(Clone)]
pub(in crate::llm::genai) struct Capabilities {
    pub(super) levels: Vec<Level>,
    pub(super) format: RequestFormat,
}

impl Capabilities {
    pub(super) fn new(format: RequestFormat, levels: &[Level]) -> Self {
        Self {
            format,
            levels: levels.to_vec(),
        }
    }

    pub(super) fn select(&self, effort: Effort) -> Option<Level> {
        let requested = Level::from(effort);
        let available = self.levels.iter().copied().filter(|&level| {
            // An enabled effort should never silently turn thinking off.
            level != Level::Off || requested == Level::Off
        });
        available
            .clone()
            .filter(|&level| level <= requested)
            .max()
            .or_else(|| available.min())
    }

    /// The level actually sent for `effort`; `None` leaves the endpoint default.
    pub(super) fn resolve(&self, effort: Effort, max_tokens: Option<u32>) -> Option<Level> {
        let level = self.select(effort)?;
        let budget_unfit = matches!(self.format, RequestFormat::AnthropicBudget)
            && level != Level::Off
            && max_tokens.is_some_and(|cap| cap <= 1024);
        (!budget_unfit).then_some(level)
    }

    pub(super) fn apply(
        &self,
        level: Level,
        options: ChatOptions,
        max_tokens: Option<u32>,
    ) -> ChatOptions {
        match self.format {
            RequestFormat::Completions => {
                options.with_extra_body(json!({"reasoning_effort": level.keyword()}))
            },
            RequestFormat::AnthropicBudget | RequestFormat::AnthropicEffort { .. }
                if level == Level::Off =>
            {
                options.with_extra_body(json!({"thinking": {"type": "disabled"}}))
            },
            RequestFormat::AnthropicEffort { adaptive } => {
                let mut body = json!({"output_config": {"effort": level.keyword()}});
                if adaptive {
                    body["thinking"] = json!({"type": "adaptive"});
                }
                options.with_extra_body(body)
            },
            RequestFormat::AnthropicBudget => {
                if max_tokens.is_some_and(|cap| cap <= 1024) {
                    tracing::warn!(
                        target: "orno_core::llm::genai::effort",
                        ?max_tokens,
                        "Completion cap cannot fit Anthropic's minimum thinking budget. Using the endpoint default.",
                    );
                    return options;
                }
                let budget = match level {
                    Level::Low => 1024,
                    Level::Medium => 8_000,
                    _ => 24_000,
                };
                // Extended thinking must fit inside the completion cap.
                let budget = max_tokens.map_or(budget, |cap| budget.min(cap.saturating_sub(1)));
                options.with_extra_body(json!({
                    "thinking": {"type": "enabled", "budget_tokens": budget}
                }))
            },
            RequestFormat::OllamaSwitch => options.with_reasoning_effort(if level == Level::Off {
                ReasoningEffort::Zero
            } else {
                ReasoningEffort::Budget(0) // The Ollama adapter renders a budget as `true`.
            }),
            RequestFormat::OllamaLevel => options.with_reasoning_effort(match level {
                Level::Off => ReasoningEffort::Zero,
                Level::Minimal | Level::Low => ReasoningEffort::Low,
                Level::Medium => ReasoningEffort::Medium,
                Level::High => ReasoningEffort::High,
                Level::XHigh | Level::Max => ReasoningEffort::Max,
            }),
        }
    }
}
