//! Projections for scanning readable text in provider reasoning and raw blocks.

use serde_json::{Map, Value};

use crate::llm::ReasoningPart;

/// Provider-block keys that hold metadata or opaque payloads, never readable text. A denylist,
/// so text under a key no provider used before is still checked.
const BLOCK_OPAQUE_KEYS: [&str; 7] = [
    "type",
    "id",
    "index",
    "format",
    "signature",
    "data",
    "encrypted_content",
];

/// Raw-block keys beyond [`BLOCK_OPAQUE_KEYS`]: a server tool call's id, and signed or encrypted
/// fields that must round-trip byte-identical.
const RAW_BLOCK_OPAQUE_KEYS: [&str; 3] = ["tool_use_id", "thoughtSignature", "encrypted_index"];

/// The key a raw block's readable entries sit under in [`raw_block_text`].
const RAW_BLOCK_NAMESPACE: &str = "raw_block";

/// A reasoning block's non-opaque, non-empty entries nested under `reasoning`, or `None` for an
/// opaque or non-object block. The namespace keeps field rules written for tool arguments off it.
pub(in crate::agent::loop_agent) fn block_text(data: &Value) -> Option<Value> {
    let fields = data.as_object()?;
    let projection: Map<String, Value> = fields
        .iter()
        .filter(|(key, value)| !BLOCK_OPAQUE_KEYS.contains(&key.as_str()) && !is_empty_value(value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    (!projection.is_empty()).then(|| namespaced("reasoning", Value::Object(projection)))
}

/// A raw block's readable entries nested under [`RAW_BLOCK_NAMESPACE`], or `None` for an object
/// block holding no readable entry. Non-object data is scanned whole.
pub(in crate::agent::loop_agent) fn raw_block_text(data: &Value) -> Option<Value> {
    let projection = raw_projection(data);
    if projection.as_object().is_some_and(Map::is_empty) {
        return None;
    }
    Some(namespaced(RAW_BLOCK_NAMESPACE, projection))
}

/// Writes the strings of a redacted [`raw_block_text`] projection back to their paths in `data`.
pub(in crate::agent::loop_agent) fn write_raw_block_text(data: &mut Value, mut redacted: Value) {
    write_strings(data, redacted[RAW_BLOCK_NAMESPACE].take());
}

// Opaque keys are dropped at every depth, as providers sign nested payloads too; arrays keep
// every slot so a redacted projection maps back onto `data` positionally.
fn raw_projection(value: &Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, value)| !is_raw_opaque(key) && !is_empty_value(value))
                .map(|(key, value)| (key.clone(), raw_projection(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(raw_projection).collect()),
        scalar => scalar.clone(),
    }
}

// Redaction only rewrites strings, so walking the projection's own keys and slots reaches every
// change while the opaque values it left out stay untouched.
fn write_strings(target: &mut Value, redacted: Value) {
    match (target, redacted) {
        (Value::Object(fields), Value::Object(redacted)) => {
            for (key, value) in redacted {
                if let Some(slot) = fields.get_mut(&key) {
                    write_strings(slot, value);
                }
            }
        },
        (Value::Array(items), Value::Array(redacted)) => {
            for (slot, value) in items.iter_mut().zip(redacted) {
                write_strings(slot, value);
            }
        },
        (slot @ Value::String(_), value @ Value::String(_)) => *slot = value,
        _ => {},
    }
}

fn is_raw_opaque(key: &str) -> bool {
    BLOCK_OPAQUE_KEYS.contains(&key) || RAW_BLOCK_OPAQUE_KEYS.contains(&key)
}

fn is_empty_value(value: &Value) -> bool {
    value.is_null() || value.as_str() == Some("")
}

fn namespaced(namespace: &str, projection: Value) -> Value {
    let mut wrapper = Map::new();
    wrapper.insert(namespace.to_owned(), projection);
    Value::Object(wrapper)
}

pub(in crate::agent::loop_agent) fn is_text_block(part: &ReasoningPart) -> bool {
    matches!(part, ReasoningPart::Block { data } if block_text(data).is_some())
}
