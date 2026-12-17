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
use crate::middleware::pipeline::HistoryShift;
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
    /// The `pinned` message is protected like the task and sent first once older turns are cut.
    /// `pinned` indexes a single `User` message of the live history: the seeded run's task.
    /// `shift` maps live history indexes into `request.messages`, so the pin and the kept cut
    /// follow messages a stage inserted or removed. Eviction groups by position, so each
    /// `ToolCalls` message must be followed directly by its results.
    #[expect(
        clippy::too_many_arguments,
        reason = "pinned is per turn; allowed/require_respond are shared with fit and fit_once"
    )]
    pub(crate) fn fit_turn(
        &self,
        request: &LlmRequest,
        settings: &ContextBudgetSettings,
        allowed: &[String],
        require_respond: bool,
        (live, pinned, shift): (&[OrnoChatMessage], Option<usize>, HistoryShift),
        input_bytes: InputBytes<'_>,
    ) -> Result<LlmRequest, AgentError> {
        if !shift.is_simple() {
            return Err(HistoryShift::unmappable());
        }
        let whole_unit = |messages: &[OrnoChatMessage], cut| {
            !matches!(messages.get(cut), Some(OrnoChatMessage::ToolResult { .. }))
        };
        let saved_cut = self.evicted.load(Ordering::Relaxed);
        let cut = shift
            .staged_cut(saved_cut)
            .filter(|&cut| whole_unit(&request.messages, cut))
            .ok_or_else(HistoryShift::unmappable)?;
        let pinned = pinned
            .map(|pin| shift.staged_index(pin).ok_or_else(HistoryShift::unmappable))
            .transpose()?;
        let plan = FitPlan {
            cut,
            scale_milli: self.scale_milli.load(Ordering::Relaxed),
            batch: true,
            pinned,
            input_bytes,
        };
        let (fitted, evicted) = fit_with(request, settings, allowed, require_respond, plan)
            .map_err(AgentError::ContextOverflow)?;
        let evicted = shift
            .input_cut(evicted)
            .map(|cut| cut.max(saved_cut))
            .filter(|&cut| whole_unit(live, cut))
            .ok_or_else(HistoryShift::unmappable)?;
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
    let ContextBudgetSettings {
        window_tokens,
        completion_reserve,
        ..
    } = *settings;
    let mut fitted = request.clone();
    fitted.tools = select_tools(request, settings, allowed, require_respond)?;
    let available_input_tokens = window_tokens - completion_reserve;
    let tokens = |bytes| scaled_tokens(bytes, plan.scale_milli);
    let units = UnitBytes::new(request, plan.input_bytes);
    let cut = Some(plan.cut)
        .filter(|&cut| cut < request.messages.len())
        .unwrap_or(0);
    let pinned = plan.pinned.filter(|&pin| pin < request.messages.len());
    let pinned_bytes = pinned
        .filter(|&pin| pin < cut)
        .map_or(0, |pin| units.of(&request.messages[pin..=pin]));
    let mut remaining_bytes = (plan.input_bytes)(&fitted)
        .saturating_sub(units.of(&request.messages[..cut]))
        + pinned_bytes;
    let mut evicted = cut;
    if tokens(remaining_bytes) > available_input_tokens {
        let target = if plan.batch {
            available_input_tokens / 4 * 3
        } else {
            available_input_tokens
        };
        (evicted, remaining_bytes) = evict_until(
            &request.messages,
            &units,
            (cut, pinned),
            remaining_bytes,
            |bytes| tokens(bytes) <= target,
        );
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
        completion_reserve
            .min(window_tokens - estimated_input_tokens)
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

fn check_capacity(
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
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::llm::{
        ImagePart, LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, RawBlock,
    };

    fn generic_tokens(request: &LlmRequest) -> u32 {
        estimate_input_tokens(request, &wire_input_bytes)
    }

    fn generic_fit(
        request: &LlmRequest,
        settings: &ContextBudgetSettings,
        allowed: &[String],
        require_respond: bool,
    ) -> Result<LlmRequest, ContextBudgetError> {
        fit(
            request,
            settings,
            allowed,
            require_respond,
            &wire_input_bytes,
        )
    }

    fn generic_fit_turn(
        fit: &ContextFit,
        request: &LlmRequest,
        settings: &ContextBudgetSettings,
        pinned: Option<usize>,
    ) -> Result<LlmRequest, AgentError> {
        fit.fit_turn(
            request,
            settings,
            &[],
            false,
            (&request.messages, pinned, HistoryShift::default()),
            &wire_input_bytes,
        )
    }

    fn settings(window_tokens: u32) -> ContextBudgetSettings {
        ContextBudgetSettings {
            window_tokens,
            completion_reserve: 16,
            tools: None,
        }
    }

    fn tool(name: &str, schema: serde_json::Value) -> OrnoChatTool {
        OrnoChatTool {
            name: name.into(),
            description: format!("Definition for {name}"),
            schema,
        }
    }

    fn turn(ids: &[&str], content: &str) -> Vec<OrnoChatMessage> {
        let mut messages = vec![OrnoChatMessage::tool_calls(
            ids.iter()
                .map(|id| OrnoChatToolCall {
                    call_id: (*id).into(),
                    fn_name: "Read".into(),
                    fn_arguments: json!({"path": "a\\b"}),
                })
                .collect(),
            Vec::new(),
        )];
        messages.extend(
            ids.iter()
                .rev()
                .map(|id| OrnoChatMessage::tool_result(*id, content)),
        );
        messages
    }

    #[test]
    fn estimator_counts_serialized_input_once() {
        let mut request =
            LlmRequest::from_prompt("openai", "fake-model", "Original task\nλ").with_tools(vec![
                tool("Read", json!({"type": "object", "title": "a\"b"})),
            ]);
        request.system = Some(Arc::from("System instruction"));
        let argument = json!({"path": "\\\"".repeat(32)});
        let mut history = turn(&["first", "second"], "result \"quoted\"");
        if let OrnoChatMessage::ToolCalls { calls, .. } = &mut history[0] {
            for call in calls {
                call.fn_arguments = argument.clone();
            }
        }
        request.messages = Arc::new(history);
        let argument_text = argument.to_string();
        let serialized = json!({
            "messages": [
                {"role": "system", "content": "System instruction"},
                {"role": "user", "content": "Original task\nλ"},
                {"role": "assistant", "content": "", "tool_calls": [
                    {"type":"function","id":"first","function":{"name":"Read","arguments":argument_text}},
                    {"type":"function","id":"second","function":{"name":"Read","arguments":argument_text}}
                ]},
                {"role": "tool", "tool_call_id": "second", "content": "result \"quoted\""},
                {"role": "tool", "tool_call_id": "first", "content": "result \"quoted\""}
            ],
            "tools": [{"type":"function","function":{
                "name":"Read","description":"Definition for Read",
                "parameters":{"type":"object","title":"a\"b"},"strict":false
            }}],
        });
        let expected = u32::try_from(serialized.to_string().len().div_ceil(4)).unwrap();
        assert_eq!(generic_tokens(&request), expected);
        assert!(matches!(
            generic_fit(&request, &settings(expected + 15), &["Read".into()], false),
            Err(ContextBudgetError::ProtectedInputOverflow { .. })
        ));
        assert_eq!(
            generic_fit(&request, &settings(expected + 16), &["Read".into()], false)
                .unwrap()
                .max_tokens,
            Some(16)
        );

        request.max_tokens = Some(200);
        assert_eq!(generic_tokens(&request), expected);
        request.messages = Arc::new(turn(&["first", "second"], "[redacted]"));
        assert!(generic_tokens(&request) < expected);
    }

    #[rstest]
    #[case::absent(None, 16)]
    #[case::higher(Some(32), 16)]
    #[case::lower(Some(5), 5)]
    fn exact_fit_keeps_history_and_caps_completion(
        #[case] previous_cap: Option<u32>,
        #[case] expected_cap: u32,
    ) {
        let mut request = LlmRequest::from_prompt("anthropic", "fake-model", "Original task")
            .with_tools(vec![tool("Read", json!({"type": "object"}))]);
        request.system = Some(Arc::from("System instruction"));
        request.messages = Arc::new(turn(&["first", "second"], "small result"));
        request.max_tokens = previous_cap;
        let budget = settings(generic_tokens(&request) + 16);

        let fitted = generic_fit(&request, &budget, &["Read".into()], false).unwrap();

        assert_eq!(fitted.max_tokens, Some(expected_cap));
        assert_eq!(request.max_tokens, previous_cap);
        assert!(Arc::ptr_eq(&request.messages, &fitted.messages));
        assert!(Arc::ptr_eq(&request.tools, &fitted.tools));
        assert_eq!(generic_tokens(&fitted) + 16, budget.window_tokens);
        assert!(generic_tokens(&fitted) + expected_cap <= budget.window_tokens);
    }

    #[test]
    fn evicts_only_the_oldest_complete_units() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.system = Some(Arc::from("System instruction"));
        let kept = [
            turn(&["middle"], "middle"),
            turn(&["new1", "new2"], "newest"),
        ]
        .concat();
        let oldest = [
            vec![OrnoChatMessage::user("older summary")],
            turn(&["old1", "old2"], &"old".repeat(100)),
        ]
        .concat();
        request.messages = Arc::new(kept);
        let budget = settings(generic_tokens(&request) + 16);
        let expected_messages = serde_json::to_value(&request.messages).unwrap();
        request.messages = Arc::new([oldest, request.messages.to_vec()].concat());

        let fitted = generic_fit(&request, &budget, &[], false).unwrap();

        assert_eq!(
            serde_json::to_value(&fitted.messages).unwrap(),
            expected_messages
        );
        assert_eq!(request.messages.len(), 9);
        assert_eq!(fitted.prompt, request.prompt);
        assert_eq!(fitted.system, request.system);
        assert_eq!(
            generic_tokens(&fitted) + fitted.max_tokens.unwrap(),
            budget.window_tokens
        );
    }

    #[test]
    fn protected_multi_call_turn_overflow_keeps_the_request_intact() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.messages = Arc::new(turn(&["new1", "new2"], &"large result".repeat(100)));
        let protected_tokens = generic_tokens(&request);
        let budget = settings(protected_tokens + 15);
        Arc::make_mut(&mut request.messages)
            .insert(0, OrnoChatMessage::assistant("evictable previous reply"));

        assert_eq!(
            generic_fit(&request, &budget, &[], false).unwrap_err(),
            ContextBudgetError::ProtectedInputOverflow {
                estimated_input_tokens: protected_tokens,
                available_input_tokens: protected_tokens - 1,
            },
        );
        assert_eq!(request.messages.len(), 4);
    }

    #[test]
    fn schema_projection_uses_expanded_names_and_preserves_wire_order() {
        let request = LlmRequest::from_prompt("openai", "fake-model", "Original task").with_tools(
            [
                "mcp_repo_z",
                "Omit",
                "mcp_repo_a",
                "mcp_other_a",
                "Respond",
                "Unlisted",
            ]
            .into_iter()
            .map(|name| tool(name, json!({"type": "object"})))
            .collect(),
        );
        let allowed = ["mcp.repo.a", "Omit", "mcp.repo.z", "mcp.other.a"].map(String::from);
        let budget = ContextBudgetSettings {
            tools: Some(vec![
                "mcp.repo.a".into(),
                "mcp.repo.*".into(),
                "Unlisted".into(),
            ]),
            ..settings(4096)
        };

        let selected = select_tools(&request, &budget, &allowed, true).unwrap();
        let fitted = generic_fit(&request, &budget, &allowed, true).unwrap();

        assert_eq!(
            selected
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["mcp_repo_z", "mcp_repo_a", "Respond"]
        );
        assert_eq!(
            serde_json::to_value(&fitted.tools).unwrap(),
            serde_json::to_value(&selected).unwrap()
        );
        assert_eq!(request.tools.len(), 6);
        assert!(allowed.iter().any(|name| name == "Omit"));
    }

    #[test]
    fn large_selected_schema_is_protected_even_without_history() {
        let bare = LlmRequest::from_prompt("openai", "fake-model", "");
        let budget = settings(generic_tokens(&bare) + 16);
        let request = bare.with_tools(vec![tool("Read", json!({"title": "x".repeat(8192)}))]);
        let allowed = ["Read".into()];

        assert_eq!(
            generic_fit(&request, &budget, &allowed, false).unwrap_err(),
            ContextBudgetError::ProtectedInputOverflow {
                estimated_input_tokens: generic_tokens(&request),
                available_input_tokens: budget.window_tokens - budget.completion_reserve,
            },
        );
        let budget = ContextBudgetSettings {
            tools: Some(Vec::new()),
            ..budget
        };
        let fitted = generic_fit(&request, &budget, &allowed, false).unwrap();
        assert!(fitted.tools.is_empty());
        assert_eq!(fitted.max_tokens, Some(16));
    }

    fn history_of(units: usize, content: &str) -> Vec<OrnoChatMessage> {
        (0..units)
            .flat_map(|i| turn(&[&format!("call{i}")], content))
            .collect()
    }

    fn first_call_id(request: &LlmRequest) -> String {
        match &request.messages[0] {
            OrnoChatMessage::ToolCalls { calls, .. } => calls[0].call_id.clone(),
            other => panic!("history must start at a turn boundary: {other:?}"),
        }
    }

    #[test]
    fn calibration_scales_the_estimate_but_never_below_bytes() {
        let request = LlmRequest::from_prompt("openai", "fake-model", "x".repeat(4000));
        let raw = generic_tokens(&request);
        let fit = ContextFit::default();
        assert_eq!(fit.estimate(&request, &wire_input_bytes), raw);

        fit.observe(raw, raw * 3 / 2);
        assert_eq!(fit.estimate(&request, &wire_input_bytes), raw * 3 / 2);

        fit.observe(raw, raw / 2);
        assert_eq!(
            fit.estimate(&request, &wire_input_bytes),
            raw,
            "an overcount keeps the byte estimate"
        );
        fit.observe(raw, raw * 100);
        assert_eq!(
            fit.estimate(&request, &wire_input_bytes),
            raw * 4,
            "a wild count is capped"
        );
    }

    #[test]
    fn calibrated_turn_evicts_what_the_byte_estimate_would_keep() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
        request.messages = Arc::new(history_of(6, &"code ".repeat(40)));
        let budget = settings(generic_tokens(&request) + 16);
        let fit = ContextFit::default();
        assert_eq!(
            generic_fit_turn(&fit, &request, &budget, None)
                .unwrap()
                .messages
                .len(),
            12
        );

        let raw = generic_tokens(&request);
        fit.observe(raw, raw * 3 / 2);
        let fitted = generic_fit_turn(&fit, &request, &budget, None).unwrap();

        assert!(fitted.messages.len() < 12);
        assert!(fit.estimate(&fitted, &wire_input_bytes) + 16 <= budget.window_tokens);
    }

    #[test]
    fn turn_eviction_keeps_its_cut_until_the_budget_overflows_again() {
        let unit = "result ".repeat(30);
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
        request.messages = Arc::new(history_of(8, &unit));
        let budget = settings(generic_tokens(&request) + 16);
        let available = budget.window_tokens - budget.completion_reserve;
        let fit = ContextFit::default();

        // Two more turns push the request over its budget.
        let mut grown = request.clone();
        grown.messages = Arc::new(history_of(10, &unit));
        let first = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
        assert!(
            generic_tokens(&first) <= available / 4 * 3,
            "a batch eviction lands at the low watermark"
        );
        let head = first_call_id(&first);

        // The next turn fits under the cut, so the prefix stays the same.
        grown.messages = Arc::new(history_of(11, &unit));
        let next = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
        assert_eq!(first_call_id(&next), head);
        assert_eq!(next.messages.len(), first.messages.len() + 2);

        // Once it overflows again, the cut moves forward.
        grown.messages = Arc::new(history_of(16, &unit));
        let later = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
        assert_ne!(first_call_id(&later), head);

        fit.reset_cut();
        grown.messages = Arc::new(history_of(4, &unit));
        assert_eq!(
            generic_fit_turn(&fit, &grown, &budget, None)
                .unwrap()
                .messages
                .len(),
            8,
            "after a reset the cut no longer applies to a shorter history"
        );
    }

    /// A seeded request: evictable seed, then the pinned task at index 1, then `history`.
    fn seeded_with_task(history: Vec<OrnoChatMessage>) -> LlmRequest {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
        request.messages = Arc::new(
            [
                vec![
                    OrnoChatMessage::user("seed ".repeat(200)),
                    OrnoChatMessage::user("task ".repeat(100)),
                ],
                history,
            ]
            .concat(),
        );
        request
    }

    fn starts_with_task(request: &LlmRequest) -> bool {
        matches!(
            request.messages.first(),
            Some(OrnoChatMessage::User { content, .. }) if content.starts_with("task ")
        )
    }

    /// `request` without its seed: the pinned task and everything after it.
    fn without_seed(request: &LlmRequest) -> LlmRequest {
        let mut kept = request.clone();
        kept.messages = Arc::new(request.messages[1..].to_vec());
        kept
    }

    #[test]
    fn pinned_message_survives_turn_fitting() {
        let request = seeded_with_task(turn(&["c1"], "result"));
        let kept = without_seed(&request);
        // Room for exactly the task and the newest turn, so only the seed can go.
        let budget = settings(generic_tokens(&kept) + 16);

        let fitted = generic_fit_turn(&ContextFit::default(), &request, &budget, Some(1)).unwrap();

        assert_eq!(fitted.messages.len(), 3, "{:?}", fitted.messages);
        assert!(starts_with_task(&fitted), "{:?}", fitted.messages);
        assert_eq!(generic_tokens(&fitted), generic_tokens(&kept));

        let unpinned = generic_fit_turn(&ContextFit::default(), &request, &budget, None).unwrap();
        assert!(
            matches!(
                unpinned.messages.as_slice(),
                [
                    OrnoChatMessage::ToolCalls { .. },
                    OrnoChatMessage::ToolResult { .. }
                ]
            ),
            "without the pin the task is evicted: {:?}",
            unpinned.messages,
        );
    }

    #[rstest]
    #[case::edit_seed_and_insert_after_result(false)]
    #[case::delete_seed_and_insert_after_result(true)]
    fn mixed_stage_edits_refuse_before_fitting_the_pinned_task(#[case] delete_seed: bool) {
        let mut live = seeded_with_task(turn(&["c1"], "result"));
        Arc::make_mut(&mut live.messages).push(OrnoChatMessage::user("newer"));
        let mut staged = live.clone();
        let messages = Arc::make_mut(&mut staged.messages);
        if delete_seed {
            messages.remove(0);
        } else {
            messages[0] = OrnoChatMessage::user("changed seed");
        }
        messages.insert(messages.len() - 1, OrnoChatMessage::user("stage note"));

        let fit = ContextFit::default();
        let shift = HistoryShift::between(&live.messages, &staged.messages);
        let budget = settings(generic_tokens(&staged) - 20);
        assert!(matches!(
            fit.fit_turn(
                &staged,
                &budget,
                &[],
                false,
                (&live.messages, Some(1), shift),
                &wire_input_bytes,
            ),
            Err(AgentError::HookAborted { hook, .. }) if hook == "middleware.request"
        ));
        assert_eq!(fit.evicted.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn stages_cannot_map_a_cached_cut_into_a_tool_result() {
        let live = seeded_with_task(turn(&["c1"], "result"));
        let mut staged = live.clone();
        Arc::make_mut(&mut staged.messages).remove(2);
        let fit = ContextFit::default();
        fit.evicted.store(2, Ordering::Relaxed);
        let shift = HistoryShift::between(&live.messages, &staged.messages);

        assert!(matches!(
            fit.fit_turn(
                &staged,
                &settings(generic_tokens(&staged) + 16),
                &[],
                false,
                (&live.messages, Some(1), shift),
                &wire_input_bytes,
            ),
            Err(AgentError::HookAborted { hook, .. }) if hook == "middleware.request"
        ));
        assert_eq!(fit.evicted.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn stage_deletion_cannot_move_the_saved_cut_backward() {
        let live = seeded_with_task(turn(&["c1"], "result"));
        let staged = without_seed(&live);
        let fit = ContextFit::default();
        fit.evicted.store(1, Ordering::Relaxed);
        let shift = HistoryShift::between(&live.messages, &staged.messages);

        let fitted = fit
            .fit_turn(
                &staged,
                &settings(generic_tokens(&staged) + 16),
                &[],
                false,
                (&live.messages, Some(1), shift),
                &wire_input_bytes,
            )
            .unwrap();

        assert_eq!(fitted.messages, staged.messages);
        assert_eq!(fit.evicted.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn pinned_message_and_newest_turn_over_the_window_overflow() {
        let request = seeded_with_task(turn(&["c1"], "result"));
        let protected_tokens = generic_tokens(&without_seed(&request));
        // One token short of the task plus the newest turn.
        let budget = settings(protected_tokens + 15);

        assert!(matches!(
            generic_fit_turn(&ContextFit::default(), &request, &budget, Some(1)),
            Err(AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow {
                estimated_input_tokens,
                available_input_tokens,
            })) if estimated_input_tokens == protected_tokens
                && available_input_tokens == protected_tokens - 1
        ));
        let unpinned = generic_fit_turn(&ContextFit::default(), &request, &budget, None)
            .expect("without the pin the task can be evicted");
        assert!(
            matches!(
                unpinned.messages.as_slice(),
                [
                    OrnoChatMessage::ToolCalls { .. },
                    OrnoChatMessage::ToolResult { .. }
                ]
            ),
            "{:?}",
            unpinned.messages,
        );
    }

    #[test]
    fn pinned_message_stays_first_under_a_kept_cut() {
        let unit = "result ".repeat(30);
        let with_turns = |n| seeded_with_task(history_of(n, &unit));
        let budget = settings(generic_tokens(&with_turns(8)) + 16);
        let available = budget.window_tokens - budget.completion_reserve;
        let fit = ContextFit::default();
        let call_id_after_task = |request: &LlmRequest| match &request.messages[1] {
            OrnoChatMessage::ToolCalls { calls, .. } => calls[0].call_id.clone(),
            other => panic!("the pinned task must be followed by a turn: {other:?}"),
        };

        let first = generic_fit_turn(&fit, &with_turns(10), &budget, Some(1)).unwrap();
        assert!(starts_with_task(&first), "{:?}", first.messages);
        assert!(
            generic_tokens(&first) <= available / 4 * 3,
            "a batch eviction lands at the low watermark"
        );
        let head = call_id_after_task(&first);

        // The cut lies past the pin, so the pin is put back in front of the kept prefix.
        let next = generic_fit_turn(&fit, &with_turns(11), &budget, Some(1)).unwrap();
        assert!(starts_with_task(&next), "{:?}", next.messages);
        assert_eq!(call_id_after_task(&next), head);
        assert_eq!(next.messages.len(), first.messages.len() + 2);
    }

    /// A seeded conversation (results out of call order), the task at index 7, then a new turn.
    fn seeded_paired_messages(seed: &str, result: &str) -> Vec<OrnoChatMessage> {
        [
            vec![OrnoChatMessage::user(seed)],
            turn(&["s1", "s2"], result),
            vec![OrnoChatMessage::assistant("noted")],
            turn(&["s3"], result),
            vec![OrnoChatMessage::user("task")],
            turn(&["c1"], result),
        ]
        .concat()
    }

    /// Whether every `ToolCalls` is followed directly by exactly its own results, and no
    /// result stands anywhere else.
    fn tool_pairs_intact(messages: &[OrnoChatMessage]) -> bool {
        let mut open: Vec<&str> = Vec::new();
        for message in messages {
            match message {
                OrnoChatMessage::ToolCalls { calls, .. } => {
                    if !open.is_empty() {
                        return false;
                    }
                    open = calls.iter().map(|call| call.call_id.as_str()).collect();
                },
                OrnoChatMessage::ToolResult { call_id, .. } => {
                    let Some(at) = open.iter().position(|id| id == call_id) else {
                        return false;
                    };
                    open.remove(at);
                },
                _ if !open.is_empty() => return false,
                _ => {},
            }
        }
        open.is_empty()
    }

    #[test]
    fn units_keep_seeded_results_with_their_batch() {
        let messages = seeded_paired_messages("seed", "x");

        let units: Vec<(usize, usize)> = evictable_history_units(&messages, Some(7))
            .map(|(start, unit)| (start, unit.len()))
            .collect();

        assert_eq!(units, [(0, 1), (1, 3), (4, 1), (5, 2)]);
    }

    #[test]
    fn fit_turn_never_orphans_a_seeded_result() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
        request.messages = Arc::new(seeded_paired_messages(
            &"seed ".repeat(50),
            &"r".repeat(200),
        ));
        assert!(tool_pairs_intact(&request.messages));
        assert!(
            !tool_pairs_intact(&request.messages[3..]),
            "a cut inside the s1/s2 batch must count as broken"
        );
        let mut protected = request.clone();
        protected.messages = Arc::new(request.messages[7..].to_vec());
        let lowest = generic_tokens(&protected) + 16;
        let highest = generic_tokens(&request) + 16;
        let mut evicted_any = false;

        for window in lowest..=highest {
            let fitted =
                generic_fit_turn(&ContextFit::default(), &request, &settings(window), Some(7))
                    .unwrap_or_else(|err| panic!("window {window}: {err:?}"));

            assert!(
                tool_pairs_intact(&fitted.messages),
                "window {window}: {:?}",
                fitted.messages
            );
            evicted_any |= fitted.messages.len() < request.messages.len();
        }
        assert!(evicted_any, "some window must evict seeded units");
    }

    #[test]
    fn rejects_zero_completion_capacity() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
        request.max_tokens = Some(0);
        let budget = settings(4096);

        assert_eq!(
            generic_fit(&request, &budget, &[], false).unwrap_err(),
            ContextBudgetError::NoCompletionCapacity
        );
        let invalid = ContextBudgetSettings {
            completion_reserve: 0,
            ..budget
        };
        assert_eq!(
            generic_fit(&request, &invalid, &[], false).unwrap_err(),
            ContextBudgetError::InvalidCompletionReserve {
                window_tokens: 4096,
                completion_reserve: 0
            },
        );
    }

    fn search_block() -> RawBlock {
        RawBlock {
            provider: "anthropic".into(),
            model: "fake-model".into(),
            data: json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1",
                "content": [{"type": "web_search_result", "url": "https://example.com/q"}]}),
        }
    }

    fn read_calls() -> OrnoChatMessage {
        let call = OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Read".into(),
            fn_arguments: json!({"path": "a"}),
        };
        OrnoChatMessage::tool_calls(vec![call], Vec::new())
    }

    #[rstest]
    #[case::assistant(OrnoChatMessage::assistant("Found it."))]
    #[case::tool_calls(read_calls())]
    fn estimator_counts_raw_blocks(#[case] plain: OrnoChatMessage) {
        let mut with_raw = plain.clone();
        match &mut with_raw {
            OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => {
                raw.push(search_block());
            },
            other => panic!("no raw blocks on {other:?}"),
        }

        assert_eq!(
            wire_input_bytes(&with_history(vec![with_raw])),
            wire_input_bytes(&with_history(vec![plain])) + search_block().data.to_string().len(),
        );
    }

    fn png() -> ImagePart {
        ImagePart {
            media_type: "image/png".into(),
            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ".into(),
        }
    }

    #[rstest]
    #[case::user(OrnoChatMessage::user("what is this?"))]
    #[case::tool_result(OrnoChatMessage::tool_result("c1", "screenshot"))]
    fn estimator_counts_image_base64_length(#[case] plain: OrnoChatMessage) {
        let mut with_image = plain.clone();
        match &mut with_image {
            OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
                images.push(png());
            },
            other => panic!("no images on {other:?}"),
        }

        assert_eq!(
            wire_input_bytes(&with_history(vec![with_image])),
            wire_input_bytes(&with_history(vec![plain])) + png().data.len(),
        );
    }

    fn with_history(messages: Vec<OrnoChatMessage>) -> LlmRequest {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
        request.messages = Arc::new(messages);
        request
    }

    #[test]
    fn estimate_input_tokens_uses_the_given_estimator() {
        let request = LlmRequest::from_prompt("openai", "fake-model", "Task");

        assert_eq!(estimate_input_tokens(&request, &|_| 4000), 1000);
        assert_eq!(ContextFit::default().estimate(&request, &|_| 4000), 1000);
    }

    #[rstest]
    #[case::openai("openai")]
    #[case::anthropic("anthropic")]
    #[case::ollama("ollama")]
    #[case::custom("mycorp")]
    fn generic_estimate_ignores_the_provider_name(#[case] provider: &str) {
        let mut request = LlmRequest::from_prompt(provider, "fake-model", "Original task")
            .with_tools(vec![tool("Read", json!({"type": "object"}))]);
        request.system = Some(Arc::from("System instruction"));
        request.messages = Arc::new(turn(&["first"], "result"));
        let mut openai = request.clone();
        openai.provider = Arc::from("openai");

        assert_eq!(wire_input_bytes(&request), wire_input_bytes(&openai));
    }

    /// Generic bytes plus a surcharge for each user message mentioning `heavy`.
    fn heavy_weighted(request: &LlmRequest) -> usize {
        let heavy = request
            .messages
            .iter()
            .filter(
                |m| matches!(m, OrnoChatMessage::User { content, .. } if content.contains("heavy")),
            )
            .count();
        wire_input_bytes(request) + heavy * 40_000
    }

    // Eviction must measure each unit with the same estimator as the total, or the heavy
    // unit's surcharge is never subtracted and every evictable unit goes with it.
    #[test]
    fn eviction_measures_units_with_the_given_estimator() {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
        let kept = [turn(&["c1"], "one"), turn(&["c2"], "two")].concat();
        request.messages = Arc::new(kept.clone());
        let budget = settings(estimate_input_tokens(&request, &heavy_weighted) + 16);
        request.messages =
            Arc::new([vec![OrnoChatMessage::user("heavy seed")], kept.clone()].concat());

        let fitted = fit(&request, &budget, &[], false, &heavy_weighted)
            .expect("evicting the heavy seed is enough");

        assert_eq!(
            serde_json::to_value(&fitted.messages).unwrap(),
            serde_json::to_value(&kept).unwrap()
        );
        assert!(
            estimate_input_tokens(&fitted, &heavy_weighted) + 16 <= budget.window_tokens,
            "the fitted request fits under the same estimator"
        );
    }

    #[test]
    fn an_estimator_reporting_more_bytes_evicts_more_turns() {
        let doubled = |request: &LlmRequest| wire_input_bytes(request) * 2;
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
        request.messages = Arc::new(history_of(6, &"code ".repeat(40)));
        let budget = settings(generic_tokens(&request) + 16);

        let generic = generic_fit_turn(&ContextFit::default(), &request, &budget, None).unwrap();
        let heavier = ContextFit::default()
            .fit_turn(
                &request,
                &budget,
                &[],
                false,
                (&request.messages, None, HistoryShift::default()),
                &doubled,
            )
            .unwrap();

        assert_eq!(generic.messages.len(), 12);
        assert!(heavier.messages.len() < generic.messages.len());
        assert!(estimate_input_tokens(&heavier, &doubled) + 16 <= budget.window_tokens);
    }

    // Conversation content sizing tests begin.
    const PROSE: &str = "Let me read the notes before answering.";

    fn thinking() -> Vec<ReasoningPart> {
        vec![
            ReasoningPart::Text {
                text: "the notes say Friday, so answer Friday".into(),
            },
            ReasoningPart::Signature {
                signature: "sig-final".into(),
            },
        ]
    }

    fn history_bytes(message: OrnoChatMessage) -> usize {
        let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
        request.messages = Arc::new(vec![message]);
        wire_input_bytes(&request)
    }

    fn prose_calls() -> Vec<OrnoChatToolCall> {
        vec![OrnoChatToolCall {
            call_id: "c1".into(),
            fn_name: "Read".into(),
            fn_arguments: json!({"path": "notes.txt"}),
        }]
    }

    #[test]
    fn assistant_reasoning_counts_toward_the_wire_estimate() {
        let plain = history_bytes(OrnoChatMessage::Assistant {
            content: "Friday.".into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        });
        let reasoned = history_bytes(OrnoChatMessage::Assistant {
            content: "Friday.".into(),
            reasoning: thinking(),
            raw: Vec::new(),
        });

        let reasoning: usize = thinking().iter().map(ReasoningPart::byte_len).sum();
        assert_eq!(
            reasoned,
            plain + reasoning,
            "{reasoned} must count exactly the {reasoning} reasoning bytes over {plain}"
        );
    }

    #[test]
    fn tool_turn_prose_counts_toward_the_wire_estimate() {
        let silent = history_bytes(OrnoChatMessage::ToolCalls {
            calls: prose_calls(),
            content: String::new(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        });
        let explained = history_bytes(OrnoChatMessage::ToolCalls {
            calls: prose_calls(),
            content: PROSE.into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        });

        assert_eq!(
            explained,
            silent + PROSE.len(),
            "{explained} must count exactly the {} prose bytes over {silent}",
            PROSE.len()
        );
    }
    // Conversation content sizing tests end.
}
