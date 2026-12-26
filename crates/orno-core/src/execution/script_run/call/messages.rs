//! Per-message history/transcript validation and reasoning privacy filtering.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::events::{NodeFailure, Redactor};
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{Boundary, FieldRule};
use crate::script::HostCall;

macro_rules! call_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run::call", tracing::Level::DEBUG, $($tt)*)
    };
}

macro_rules! call_info {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::execution::script_run::call", tracing::Level::INFO, $($tt)*)
    };
}

/// The `history` option as chat messages; `null` is an empty history. The
/// error names the first bad message, never its content.
pub(super) fn parse_history(value: &Value) -> Result<Vec<OrnoChatMessage>, String> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let Some(items) = value.as_array() else {
        return Err("`history` must be an array of chat messages".to_string());
    };
    chat_messages(items)
        .collect::<Result<_, _>>()
        .map_err(|index| format!("`history[{index}]` is not a chat message"))
}

/// Each item parsed lazily as a chat message; `Err` is the item's index alone,
/// since serde's text quotes the offending content.
fn chat_messages(items: &[Value]) -> impl Iterator<Item = Result<OrnoChatMessage, usize>> {
    items
        .iter()
        .enumerate()
        .map(|(index, item)| OrnoChatMessage::deserialize(item).map_err(|_| index))
}

/// Runs before any privacy step, so neither a rewrite nor a refused input can
/// mask a malformed `history` as `privacy_blocked`.
pub(super) fn check_history_shape(call: &HostCall) -> Result<(), NodeFailure> {
    let Some(history) = call.payload.get("history") else {
        return Ok(());
    };
    parse_history(history).map(drop).map_err(|error| {
        call_debug!(node.id = %call.node_id(), "agent call has a malformed history");
        NodeFailure::ExecutorError { error }
    })
}

/// Rejects a `transcript` that is not a list of chat messages. The error never echoes
/// serde's text, which quotes the offending content.
pub(super) fn check_transcript(value: &Value) -> Result<(), NodeFailure> {
    let Some(items) = value.as_array() else {
        return Err(NodeFailure::ExecutorError {
            error:
                "the agent executor returned a `transcript` that is not an array of chat messages"
                    .to_string(),
        });
    };
    chat_messages(items)
        .try_for_each(|message| message.map(drop))
        .map_err(|index| NodeFailure::ExecutorError {
            error: format!("`transcript[{index}]` from the agent executor is not a chat message"),
        })
}

/// Remove `key` from an object when it holds an array; any other value stays put.
pub(super) fn take_array(value: &mut Value, key: &str) -> Option<Vec<Value>> {
    let map = value.as_object_mut()?;
    if !map.get(key).is_some_and(Value::is_array) {
        return None;
    }
    match map.remove(key) {
        Some(Value::Array(items)) => Some(items),
        _ => None,
    }
}

/// `{field: [item]}`, so a field rule's list path reaches `item` at index 0.
/// An array, not an index-keyed object: privacy scans object keys as text.
fn in_slot(field: &str, item: Value) -> Value {
    Value::Object(Map::from_iter([(
        field.to_string(),
        Value::Array(vec![item]),
    )]))
}

/// The pointers a policy must not rewrite in the message at `at`.
fn identity_pointers(at: &str, message: &Value) -> Vec<String> {
    let calls = message
        .get("calls")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let mut pointers = vec![format!("{at}/call_id")];
    for k in 0..calls {
        pointers.push(format!("{at}/calls/{k}/call_id"));
        pointers.push(format!("{at}/calls/{k}/fn_name"));
    }
    pointers
}

/// The array index `serde_json` resolves `token` to; `-`, `01` and `+1` resolve to none.
fn array_index(token: &str) -> Option<usize> {
    let canonical = token.bytes().all(|byte| byte.is_ascii_digit())
        && (token == "0" || !token.starts_with('0'));
    canonical.then(|| token.parse().ok()).flatten()
}

/// The policy each message gets at slot 0: a rule on `/<field>/<i>/…` is
/// rewritten to `/<field>/0/…` and applies to message `i` alone.
struct SlotPolicies<'a> {
    base: std::borrow::Cow<'a, ResolvedMiddleware>,
    by_index: BTreeMap<usize, ResolvedMiddleware>,
}

impl<'a> SlotPolicies<'a> {
    fn new(policy: &'a ResolvedMiddleware, field: &str) -> Self {
        let prefix = format!("/{field}/");
        let (listed, kept): (Vec<&FieldRule>, Vec<&FieldRule>) = policy
            .pii
            .iter()
            .flat_map(|pii| &pii.fields)
            .partition(|rule| rule.pointer.starts_with(&prefix));
        if listed.is_empty() {
            return Self {
                base: std::borrow::Cow::Borrowed(policy),
                by_index: BTreeMap::new(),
            };
        }
        let mut rewritten = BTreeMap::<usize, Vec<FieldRule>>::new();
        for rule in listed {
            let rest = &rule.pointer[prefix.len()..];
            let (token, tail) = rest.find('/').map_or((rest, ""), |at| rest.split_at(at));
            // A token no array index resolves to matched nothing on the whole list either.
            let Some(index) = array_index(token) else {
                continue;
            };
            let mut rule = rule.clone();
            rule.pointer = format!("{prefix}0{tail}");
            rewritten.entry(index).or_default().push(rule);
        }
        let with_fields = |fields: Vec<FieldRule>| {
            let mut scoped = policy.clone();
            if let Some(pii) = scoped.pii.as_mut() {
                pii.fields = fields;
            }
            scoped
        };
        let by_index = rewritten
            .into_iter()
            .map(|(index, rules)| {
                (
                    index,
                    with_fields(kept.iter().copied().cloned().chain(rules).collect()),
                )
            })
            .collect();
        Self {
            base: std::borrow::Cow::Owned(with_fields(kept.into_iter().cloned().collect())),
            by_index,
        }
    }

    fn at(&self, index: usize) -> &ResolvedMiddleware {
        self.by_index.get(&index).unwrap_or(&self.base)
    }
}

/// Protects chat messages one at a time, so the privacy size cap applies per message.
pub(super) struct MessageGuard<'a> {
    pub(super) redactor: &'a Redactor,
    pub(super) policy: &'a ResolvedMiddleware,
    pub(super) call: &'a HostCall,
}

impl MessageGuard<'_> {
    /// The protected messages under `field`, or `None` when the policy blocks one of them.
    pub(super) fn protect(&self, field: &str, messages: Vec<Value>) -> Option<Vec<Value>> {
        if self.policy.pii.is_none() && self.redactor.is_noop() {
            return Some(messages);
        }
        let policies = SlotPolicies::new(self.policy, field);
        let mut dropped = 0;
        let mut staged = Vec::with_capacity(messages.len());
        for (index, message) in messages.into_iter().enumerate() {
            let (message, lost) = self.protect_one(field, index, message, policies.at(index))?;
            dropped += lost;
            staged.push(message);
        }
        if dropped > 0 {
            call_info!(
                node.id = %self.call.node_id(),
                field,
                dropped_parts = dropped,
                "dropped reasoning the privacy policy would change"
            );
        }
        Some(staged)
    }

    /// Message `index` under `policy`, with how many reasoning parts it lost.
    fn protect_one(
        &self,
        field: &str,
        index: usize,
        mut message: Value,
        policy: &ResolvedMiddleware,
    ) -> Option<(Value, usize)> {
        let mut dropped = 0;
        let reasoning = take_array(&mut message, "reasoning").map(|parts| {
            let total = parts.len();
            let kept = self.kept_reasoning(field, parts, policy);
            dropped = total - kept.len();
            kept
        });
        let at = format!("/{field}/0");
        let pointers = identity_pointers(&at, &message);
        let protected = pointers.iter().map(String::as_str).collect::<Vec<_>>();
        let boundary = Boundary::Structured {
            protected: &protected,
            is_valid: &|wrapper| {
                wrapper
                    .pointer(&at)
                    .is_some_and(|message| OrnoChatMessage::deserialize(message).is_ok())
            },
        };
        let mut wrapper = in_slot(field, message);
        if !self.redactor.protect_json(&mut wrapper, policy, boundary) {
            call_debug!(node.id = %self.call.node_id(), field, index, "privacy blocked a chat message");
            return None;
        }
        let mut message = wrapper.pointer_mut(&at).map(Value::take)?;
        if let (Some(kept), Some(map)) = (reasoning, message.as_object_mut())
            && !kept.is_empty()
        {
            map.insert("reasoning".to_string(), Value::Array(kept));
        }
        Some((message, dropped))
    }

    /// PII rules see only readable reasoning; secrets are checked everywhere.
    /// A changed text or signature drops all.
    fn kept_reasoning(
        &self,
        field: &str,
        parts: Vec<Value>,
        policy: &ResolvedMiddleware,
    ) -> Vec<Value> {
        let mut kept = Vec::with_capacity(parts.len());
        for (k, part) in parts.into_iter().enumerate() {
            let mut redacted = part.clone();
            self.redactor.redact_json(&mut redacted);
            let unchanged = redacted == part
                && (policy.pii.is_none()
                    || readable_reasoning(&part)
                        .is_none_or(|readable| self.unchanged_at(field, k, &readable, policy)));
            if unchanged {
                kept.push(part);
            } else if matches!(part["type"].as_str(), Some("text" | "signature")) {
                // A signature over altered thinking is invalid, and providers refuse unsigned thinking.
                return Vec::new();
            }
        }
        kept
    }

    /// Whether `policy` leaves `part` as is at `/<field>/0/reasoning/<k>`.
    fn unchanged_at(
        &self,
        field: &str,
        k: usize,
        part: &Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        let mut holder = vec![Value::Null; k];
        holder.push(part.clone());
        let mut wrapper = in_slot(field, json!({ "reasoning": holder }));
        self.redactor
            .protect_json(&mut wrapper, policy, Boundary::Content)
            && wrapper.pointer(&format!("/{field}/0/reasoning/{k}")) == Some(part)
    }
}

// Same denylist as `BLOCK_OPAQUE_KEYS` in `agent/loop_agent/turns/blocks.rs`.
const REASONING_OPAQUE_KEYS: [&str; 7] = [
    "type",
    "id",
    "index",
    "format",
    "signature",
    "data",
    "encrypted_content",
];

/// The part PII rules may scan: none for a signature or an opaque block, a block's
/// readable entries in its own shape, any other part as is.
fn readable_reasoning(part: &Value) -> Option<Value> {
    match part["type"].as_str() {
        Some("signature") => None,
        Some("block") => {
            let projection: Map<String, Value> = part["data"]
                .as_object()?
                .iter()
                .filter(|(key, value)| {
                    !REASONING_OPAQUE_KEYS.contains(&key.as_str())
                        && !value.is_null()
                        && value.as_str() != Some("")
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            (!projection.is_empty()).then(|| json!({ "type": "block", "data": projection }))
        },
        _ => Some(part.clone()),
    }
}
