//! Fit provider requests within a context window and completion reserve.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::agent::loop_agent::wire_name;
use crate::agent::output_schema::RESPOND_TOOL;
use crate::error::AgentError;
use crate::llm::{ImagePart, LlmRequest, OrnoChatMessage, OrnoChatTool, RawBlock, ReasoningPart};
use crate::pipeline::checks::mcp_tool_parts;
pub(crate) use crate::util::json_bytes::byte_len as json_bytes;

/// A per-request context window and the capacity reserved for completion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextBudgetSettings {
    #[schemars(range(min = 2, max = "u32::MAX"))]
    pub window_tokens: u32,
    #[schemars(range(min = 1, max = "u32::MAX"))]
    pub completion_reserve: u32,
    /// Declaration-form names intersected with the authorized tool catalog.
    /// Omission keeps every authorized tool. An empty list selects none.
    #[serde(
        default,
        deserialize_with = "super::deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Vec<String>")]
    pub tools: Option<Vec<String>>,
}

impl ContextBudgetSettings {
    /// The intersection visible before MCP discovery. Retain the narrower
    /// declaration when one side is a wildcard.
    pub(super) fn selected_declarations<'a>(&'a self, allowed: &'a [String]) -> Vec<&'a str> {
        let names = self.tools.as_ref().map_or_else(
            || allowed.iter().map(String::as_str).collect(),
            |tools| {
                tools
                    .iter()
                    .flat_map(|selection| {
                        allowed.iter().filter_map(move |name| {
                            if selects_tool(name, selection) {
                                Some(selection.as_str())
                            } else if selects_tool(selection, name) {
                                Some(name.as_str())
                            } else {
                                None
                            }
                        })
                    })
                    .collect::<Vec<_>>()
            },
        );
        let mut seen = BTreeSet::new();
        names
            .into_iter()
            .filter(|name| seen.insert(*name))
            .collect()
    }

    pub(super) fn validate<'a>(
        &self,
        path: &str,
        declared: &(impl Iterator<Item = &'a str> + Clone),
        errors: &mut Vec<String>,
    ) {
        if self.window_tokens < 2 {
            errors.push(format!("{path}.window_tokens must be at least 2"));
        }
        if self.completion_reserve == 0 || self.completion_reserve >= self.window_tokens {
            errors.push(format!(
                "{path}.completion_reserve must be positive and smaller than window_tokens"
            ));
        }
        if let Some(tools) = &self.tools {
            for (index, tool) in tools.iter().enumerate() {
                if !declared.clone().any(|name| selects_tool(name, tool)) {
                    errors.push(format!(
                        "{path}.tools[{index}] is outside the declared tool allowlist"
                    ));
                }
            }
        }
    }
}

/// Match an exact declaration or a concrete MCP tool selected by a server wildcard.
#[must_use]
pub(crate) fn selects_tool(selection: &str, tool: &str) -> bool {
    if !selection.starts_with("mcp.") {
        return selection == tool;
    }
    matches!(
        (mcp_tool_parts(selection), mcp_tool_parts(tool)),
        (Some((server, selected)), Some((tool_server, name)))
            if server == tool_server && (selected == name || selected == "*")
    )
}

/// A request that cannot be sent within the configured context budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ContextBudgetError {
    #[error(
        "completion reserve {completion_reserve} must be positive and below context window {window_tokens}"
    )]
    InvalidCompletionReserve {
        window_tokens: u32,
        completion_reserve: u32,
    },
    #[error("the request has no completion capacity")]
    NoCompletionCapacity,
    #[error("the required Respond schema is missing from the request")]
    MissingRespondSchema,
    #[error(
        "protected input is estimated at {estimated_input_tokens} tokens, above the {available_input_tokens}-token input budget"
    )]
    ProtectedInputOverflow {
        estimated_input_tokens: u32,
        available_input_tokens: u32,
    },
}

/// Project provider-visible schemas in request order. `allowed` contains
/// concrete authorized declaration names after MCP expansion. Keep it and the
/// original dispatch mappings for authorization and validation during dispatch.
/// Set `require_respond` on requests that use the synthetic output contract.
pub(crate) fn select_tools(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
) -> Result<Arc<Vec<OrnoChatTool>>, ContextBudgetError> {
    if require_respond && !request.tools.iter().any(|tool| tool.name == RESPOND_TOOL) {
        return Err(ContextBudgetError::MissingRespondSchema);
    }
    if request.tools.is_empty() {
        return Ok(Arc::clone(&request.tools));
    }
    let selected: BTreeSet<_> = allowed
        .iter()
        .filter(|name| {
            settings.tools.as_ref().is_none_or(|selectors| {
                selectors
                    .iter()
                    .any(|selector| selects_tool(selector, name))
            })
        })
        .map(|name| wire_name(name))
        .collect();
    let keep = |tool: &OrnoChatTool| {
        (require_respond && tool.name == RESPOND_TOOL) || selected.contains(&tool.name)
    };
    if request.tools.iter().all(keep) {
        Ok(Arc::clone(&request.tools))
    } else {
        Ok(Arc::new(
            request
                .tools
                .iter()
                .filter(|tool| keep(tool))
                .cloned()
                .collect(),
        ))
    }
}

/// Request bytes on a transport's wire; see `LlmTransport::estimate_input_bytes`.
pub(crate) type InputBytes<'a> = &'a dyn Fn(&LlmRequest) -> usize;

/// Fit a request copy while protecting its system prompt, task, selected
/// schemas and newest history unit. Successful requests carry a positive
/// completion cap and fit within the window according to [`estimate_input_tokens`]
/// over `input_bytes`, which also measures each evicted unit.
#[cfg(test)]
pub(crate) fn fit(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
    input_bytes: InputBytes<'_>,
) -> Result<LlmRequest, ContextBudgetError> {
    let plan = FitPlan {
        cut: 0,
        history_len: request.messages.len(),
        scale_milli: UNSCALED,
        batch: false,
        pinned: None,
        input_bytes,
    };
    fit_with(request, settings, allowed, require_respond, plan).map(|(fitted, _)| fitted)
}

/// No calibration yet: one estimated token per provider token.
const UNSCALED: u32 = 1000;
/// Calibration never trusts a provider to count more than four tokens per estimated one.
const MAX_SCALE_MILLI: u32 = 4000;

/// One agent's context fitting across its turns. It learns how the
/// provider's token count compares with the byte estimate, and once a turn
/// overflows it evicts old turns in a batch and keeps that cut, so the
/// prefix the provider cached stays identical for several turns.
#[derive(Debug)]
pub(crate) struct ContextFit {
    /// Leading history messages left out of every later turn.
    evicted: AtomicUsize,
    /// Provider tokens per estimated token, in thousandths.
    scale_milli: AtomicU32,
}

impl Default for ContextFit {
    fn default() -> Self {
        Self {
            evicted: AtomicUsize::new(0),
            scale_milli: AtomicU32::new(UNSCALED),
        }
    }
}

impl ContextFit {
    /// Fit one conversation turn. On overflow, old turns are evicted until the
    /// input is at three quarters of its budget, and later turns keep that cut.
    /// The pin and cut index the existing history, excluding request-local appended messages.
    #[expect(
        clippy::too_many_arguments,
        reason = "the history boundary is per turn; the other inputs are shared with fit_once"
    )]
    pub(crate) fn fit_turn(
        &self,
        request: &LlmRequest,
        settings: &ContextBudgetSettings,
        allowed: &[String],
        require_respond: bool,
        (history_len, pinned): (usize, Option<usize>),
        input_bytes: InputBytes<'_>,
    ) -> Result<LlmRequest, AgentError> {
        let plan = FitPlan {
            cut: self.evicted.load(Ordering::Relaxed),
            history_len,
            scale_milli: self.scale_milli.load(Ordering::Relaxed),
            batch: true,
            pinned,
            input_bytes,
        };
        let (fitted, evicted) = fit_with(request, settings, allowed, require_respond, plan)
            .map_err(AgentError::ContextOverflow)?;
        self.evicted.store(evicted, Ordering::Relaxed);
        Ok(fitted)
    }

    /// Fit a request outside the conversation, such as a history summary.
    #[expect(
        clippy::too_many_arguments,
        reason = "the same inputs as fit, plus the calibrated state"
    )]
    pub fn fit_once(
        &self,
        request: &LlmRequest,
        settings: &ContextBudgetSettings,
        allowed: &[String],
        require_respond: bool,
        input_bytes: InputBytes<'_>,
    ) -> Result<LlmRequest, ContextBudgetError> {
        let plan = FitPlan {
            cut: 0,
            history_len: request.messages.len(),
            scale_milli: self.scale_milli.load(Ordering::Relaxed),
            batch: false,
            pinned: None,
            input_bytes,
        };
        fit_with(request, settings, allowed, require_respond, plan).map(|(fitted, _)| fitted)
    }

    /// The calibrated estimate for `request`, measured with `input_bytes`.
    #[must_use]
    pub fn estimate(&self, request: &LlmRequest, input_bytes: InputBytes<'_>) -> u32 {
        scaled_tokens(
            input_bytes(request),
            self.scale_milli.load(Ordering::Relaxed),
        )
    }

    /// Learn from a reply: the provider counted `reported` input tokens for a
    /// request [`estimate_input_tokens`] put at `estimated`. The scale never
    /// drops below the plain byte estimate.
    pub fn observe(&self, estimated: u32, reported: u32) {
        if estimated == 0 {
            return;
        }
        let ratio = u64::from(reported) * u64::from(UNSCALED) / u64::from(estimated);
        let scale = u32::try_from(ratio)
            .unwrap_or(MAX_SCALE_MILLI)
            .clamp(UNSCALED, MAX_SCALE_MILLI);
        let previous = self.scale_milli.swap(scale, Ordering::Relaxed);
        if previous != scale {
            tracing::debug!(
                estimated,
                reported,
                scale_milli = scale,
                "calibrated context estimate against provider usage"
            );
        }
    }

    /// Forget the cut after the history itself lost its oldest turns.
    pub fn reset_cut(&self) {
        self.evicted.store(0, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy)]
struct FitPlan<'a> {
    /// Leading messages already left out; always a unit boundary.
    cut: usize,
    history_len: usize,
    scale_milli: u32,
    /// Evict down to the low watermark instead of just under the budget.
    batch: bool,
    /// Message index that is never evicted and goes first when the cut passes it.
    pinned: Option<usize>,
    input_bytes: InputBytes<'a>,
}

/// Returns the fitted copy and how many leading messages it leaves out.
fn fit_with(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
    plan: FitPlan<'_>,
) -> Result<(LlmRequest, usize), ContextBudgetError> {
    check_capacity(request, settings)?;
    let mut fitted = request.clone();
    fitted.tools = select_tools(request, settings, allowed, require_respond)?;
    let available_input_tokens = settings.window_tokens - settings.completion_reserve;
    let tokens = |bytes| scaled_tokens(bytes, plan.scale_milli);
    let units = UnitBytes::new(request, plan.input_bytes);
    let history = &request.messages[..plan.history_len];
    let cut = plan.cut;
    debug_assert!(cut == 0 || cut < history.len());
    let pinned = plan.pinned.filter(|&pin| pin < history.len());
    let pinned_bytes = pinned
        .filter(|&pin| pin < cut)
        .map_or(0, |pin| units.of(&request.messages[pin..=pin]));
    let mut remaining_bytes =
        (plan.input_bytes)(&fitted).saturating_sub(units.of(&history[..cut])) + pinned_bytes;
    let mut evicted = cut;
    if tokens(remaining_bytes) > available_input_tokens {
        let target = if plan.batch {
            available_input_tokens / 4 * 3
        } else {
            available_input_tokens
        };
        (evicted, remaining_bytes) =
            evict_until(history, &units, (cut, pinned), remaining_bytes, |bytes| {
                tokens(bytes) <= target
            });
    }
    let estimated_input_tokens = tokens(remaining_bytes);
    if estimated_input_tokens > available_input_tokens {
        return Err(ContextBudgetError::ProtectedInputOverflow {
            estimated_input_tokens,
            available_input_tokens,
        });
    }
    if evicted > 0 {
        fitted.messages = Arc::new(kept_messages(&request.messages, pinned, evicted));
    }
    fitted.max_tokens = Some(
        settings
            .completion_reserve
            .min(request.max_tokens.unwrap_or(u32::MAX)),
    );
    tracing::debug!(
        estimated_input_tokens,
        evicted_messages = evicted,
        pinned_message = ?pinned,
        omitted_tool_schemas = request.tools.len() - fitted.tools.len(),
        "fitted provider request to context budget"
    );
    Ok((fitted, evicted))
}

/// Measures what a run of history messages adds to the request with the
/// transport's own estimate, so eviction and the final estimate always agree.
struct UnitBytes<'a> {
    /// The request reduced to its framing: no prompt, system prompt, tools or history.
    scratch: LlmRequest,
    empty_bytes: usize,
    input_bytes: InputBytes<'a>,
}

impl<'a> UnitBytes<'a> {
    fn new(request: &LlmRequest, input_bytes: InputBytes<'a>) -> Self {
        let mut scratch = request.clone();
        scratch.prompt = Arc::from("");
        scratch.system = None;
        scratch.tools = Arc::new(Vec::new());
        scratch.messages = Arc::new(Vec::new());
        let empty_bytes = input_bytes(&scratch);
        Self {
            scratch,
            empty_bytes,
            input_bytes,
        }
    }

    /// Bytes `unit` adds: the estimate with only these messages minus the estimate with none.
    fn of(&self, unit: &[OrnoChatMessage]) -> usize {
        if unit.is_empty() {
            return 0;
        }
        let mut scratch = self.scratch.clone();
        scratch.messages = Arc::new(unit.to_vec());
        (self.input_bytes)(&scratch).saturating_sub(self.empty_bytes)
    }
}

/// Evicts the oldest units after `cut`, never the `pinned` one, until `fits`
/// accepts the bytes left. Returns the new cut and those bytes.
fn evict_until(
    messages: &[OrnoChatMessage],
    units: &UnitBytes<'_>,
    (cut, pinned): (usize, Option<usize>),
    mut remaining_bytes: usize,
    fits: impl Fn(usize) -> bool,
) -> (usize, usize) {
    let mut evicted = cut;
    let mut history = evictable_history_units(
        &messages[cut..],
        pinned.and_then(|pin| pin.checked_sub(cut)),
    );
    while !fits(remaining_bytes)
        && let Some((start, unit)) = history.next()
    {
        remaining_bytes = remaining_bytes.saturating_sub(units.of(unit));
        evicted = cut + start + unit.len();
    }
    (evicted, remaining_bytes)
}

/// The messages after the first `evicted`. The cut stays the prefix boundary, so a pin
/// behind it is put back in front on every turn and the cached prefix stays stable.
fn kept_messages(
    messages: &[OrnoChatMessage],
    pinned: Option<usize>,
    evicted: usize,
) -> Vec<OrnoChatMessage> {
    pinned
        .filter(|&pin| pin < evicted)
        .map(|pin| &messages[pin])
        .into_iter()
        .chain(&messages[evicted..])
        .cloned()
        .collect()
}

/// Checks the limits before computing how much of the window is available for input.
pub(crate) fn check_capacity(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
) -> Result<(), ContextBudgetError> {
    let ContextBudgetSettings {
        window_tokens,
        completion_reserve,
        ..
    } = *settings;
    if completion_reserve == 0 || completion_reserve >= window_tokens {
        return Err(ContextBudgetError::InvalidCompletionReserve {
            window_tokens,
            completion_reserve,
        });
    }
    if request.max_tokens == Some(0) {
        return Err(ContextBudgetError::NoCompletionCapacity);
    }
    Ok(())
}

/// Estimate input size for the request as supplied, including after a final
/// privacy pass. The estimate rounds up four UTF-8 bytes per token over the
/// bytes `input_bytes` reports for the provider-shaped model input. This is a
/// byte proxy for context use; [`ContextFit`] scales it by what the provider reports.
#[must_use]
pub(crate) fn estimate_input_tokens(request: &LlmRequest, input_bytes: InputBytes<'_>) -> u32 {
    tokens(input_bytes(request))
}

fn tokens(bytes: usize) -> u32 {
    scaled_tokens(bytes, UNSCALED)
}

fn scaled_tokens(bytes: usize, scale_milli: u32) -> u32 {
    const BYTES_PER_TOKEN: u64 = 4;
    let raw = u64::try_from(bytes)
        .unwrap_or(u64::MAX)
        .div_ceil(BYTES_PER_TOKEN);
    let scaled = (raw * u64::from(scale_milli)).div_ceil(u64::from(UNSCALED));
    u32::try_from(scaled).unwrap_or(u32::MAX)
}

/// Generic `OpenAI`-compatible wire estimate: the `LlmTransport::estimate_input_bytes`
/// default. Ollama and custom transports are sized with this shape too.
#[must_use]
pub fn wire_input_bytes(request: &LlmRequest) -> usize {
    let mut bytes = r#"{"messages":[]}"#.len() + text_message_bytes("user", &request.prompt);
    if let Some(system) = &request.system {
        bytes += text_message_bytes("system", system) + 1;
    }
    bytes += request
        .messages
        .iter()
        .map(|message| message_bytes(message) + 1)
        .sum::<usize>();
    if !request.tools.is_empty() {
        bytes += r#","tools":[]"#.len() + request.tools.len() - 1;
        bytes += request
            .tools
            .iter()
            .map(|tool| {
                json_bytes(&json!({"type": "function", "function": {
                    "name": tool.name, "description": tool.description, "parameters": tool.schema, "strict": false
                }}))
            })
            .sum::<usize>();
    }
    bytes
}

pub(crate) fn text_message_bytes(role: &str, content: &str) -> usize {
    json_bytes(&json!({"role": role, "content": content}))
}

/// One history message in the generic shape.
pub(crate) fn message_bytes(message: &OrnoChatMessage) -> usize {
    match message {
        OrnoChatMessage::User { content, images } => {
            text_message_bytes("user", content) + images_bytes(images)
        },
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => text_message_bytes("assistant", content) + reasoning_bytes(reasoning) + raw_bytes(raw),
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            let calls: Vec<_> = calls
                .iter()
                .map(|call| {
                    json!({"type": "function", "id": call.call_id, "function": {
                        "name": call.fn_name, "arguments": call.fn_arguments.to_string()
                    }})
                })
                .collect();
            reasoning_bytes(reasoning)
                + raw_bytes(raw)
                + json_bytes(&json!({"role": "assistant", "content": content, "tool_calls": calls}))
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => {
            json_bytes(&json!({"role": "tool", "tool_call_id": call_id, "content": content}))
                + images_bytes(images)
        },
    }
}

/// Base64 length only: the wrapping JSON is small next to the data it carries.
pub(crate) fn images_bytes(images: &[ImagePart]) -> usize {
    images.iter().map(ImagePart::byte_len).sum()
}

pub(crate) fn raw_bytes(raw: &[RawBlock]) -> usize {
    raw.iter().map(RawBlock::byte_len).sum()
}

pub(crate) fn reasoning_bytes(reasoning: &[ReasoningPart]) -> usize {
    reasoning.iter().map(ReasoningPart::byte_len).sum()
}

/// Oldest-first history units with their start index, shared with byte-based
/// compaction. Results stay with their call batch; the unit holding `pinned`
/// and the newest unit are never yielded.
pub(crate) fn evictable_history_units(
    messages: &[OrnoChatMessage],
    pinned: Option<usize>,
) -> impl Iterator<Item = (usize, &[OrnoChatMessage])> {
    let mut next = 0usize;
    std::iter::from_fn(move || {
        loop {
            let (first, tail) = messages[next..].split_first()?;
            let len = if matches!(first, OrnoChatMessage::ToolCalls { .. }) {
                1 + tail
                    .iter()
                    .take_while(|m| matches!(m, OrnoChatMessage::ToolResult { .. }))
                    .count()
            } else {
                1
            };
            let start = next;
            next += len;
            if next == messages.len() {
                return None;
            }
            if !pinned.is_some_and(|pin| (start..next).contains(&pin)) {
                return Some((start, &messages[start..next]));
            }
        }
    })
}

#[cfg(test)]
mod tests;
