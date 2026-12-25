//! Provider wire naming and call-kind vocabulary shared across `llm`, `middleware`, `pipeline`, and `agent`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use super::output_schema::RESPOND_TOOL;

/// What a model request is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LlmCallKind {
    /// A conversation turn.
    Turn,
    /// The history-compaction summary request.
    Summary,
}

/// Translate a declared tool name (possibly containing dots, as
/// in `subagent.contributor_vibes`) into the wire-safe form the LLM
/// schema presents. Dotless names are returned unchanged; a new
/// allocation only happens for the subagent case.
#[must_use]
pub fn wire_name(tool_name: &str) -> String {
    if tool_name.contains('.') {
        tool_name.replace('.', "_")
    } else {
        tool_name.to_string()
    }
}

/// Register one provider alias, keeping the first name for further diagnostics.
pub(crate) fn check_tool_alias<'a>(
    names: &mut HashMap<String, &'a str>,
    name: &'a str,
    has_output_schema: bool,
) -> impl Iterator<Item = String> {
    let wire = wire_name(name);
    let reserved = (has_output_schema && wire == RESPOND_TOOL)
        .then(|| format!("allowed tool `{name}` is reserved by output_schema"));
    let duplicate = match names.entry(wire) {
        Entry::Occupied(first) if *first.get() == name => {
            Some(format!("duplicate tool `{name}` in allowed_tools"))
        },
        Entry::Occupied(first) => Some(format!(
            "allowed_tools `{}` and `{name}` both map to tool name `{}`",
            first.get(),
            first.key()
        )),
        Entry::Vacant(entry) => {
            entry.insert(name);
            None
        },
    };
    [reserved, duplicate].into_iter().flatten()
}
