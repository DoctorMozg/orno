//! Small utilities used by more than one subsystem and not large enough
//! to warrant their own module.

pub(crate) mod child_env;
pub(crate) mod child_guard;
pub(crate) mod git;
pub(crate) mod ids;
pub(crate) mod json_bytes;
pub(crate) mod json_scan;
#[cfg(unix)]
pub(crate) mod process_group;
pub mod tape;
#[cfg(test)]
pub(crate) mod test_counters;

pub use tape::TapeFile;
#[cfg(test)]
pub(crate) use tape::read_tape;

/// Default cap on diagnostic excerpts in failure logs and event-stream excerpt fields (2 KiB).
pub(crate) const DEFAULT_MAX_OUTPUT_BYTES: usize = 2048;

/// Parse the MCP namespace before discovery. Runtime expansion recognizes
/// `mcp.<server>.*`; dots in concrete tool names belong to the tool, not the server.
pub(crate) fn mcp_tool_parts(tool: &str) -> Option<(&str, &str)> {
    let (server, name) = tool.strip_prefix("mcp.")?.split_once('.')?;
    if server.is_empty() || server.contains('*') {
        return None;
    }
    if name == "*" || (!name.contains('*') && name.split('.').all(|part| !part.is_empty())) {
        return Some((server, name));
    }
    None
}

/// Render an error with its full `source()` chain. `thiserror`'s `Display`
/// only emits the top-level variant, so a `NodeError::Execution` wrapping
/// `AgentError::BudgetExceeded` would read as `node `digest` failed` and hide
/// the budget breach the operator needs to see. Links are joined with `: `.
pub(crate) fn render_error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut out = err.to_string();
    let mut current = err.source();
    while let Some(src) = current {
        out.push_str(": ");
        out.push_str(&src.to_string());
        current = src.source();
    }
    out
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
pub(crate) const fn is_zero_u64(count: &u64) -> bool {
    *count == 0
}

/// Serialize a `serde_json::Value` with object keys sorted at every level.
/// Tape keys hash this form, so a `schemars` bump that reorders tool-schema
/// keys cannot invalidate recorded tapes.
#[must_use]
pub fn canonical_json(value: &serde_json::Value) -> String {
    let mut out = String::new();
    write_canonical(&mut out, value);
    out
}

fn write_canonical(out: &mut String, value: &serde_json::Value) {
    use serde_json::Value;
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => {
            out.push_str(&serde_json::to_string(s).expect("string serialization is infallible"));
        },
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(out, item);
            }
            out.push(']');
        },
        Value::Object(map) => {
            // BTreeMap collapses any insertion-order accident in the
            // input map into deterministic alphabetic order. The
            // collected references avoid cloning keys or values.
            let sorted: std::collections::BTreeMap<&String, &Value> = map.iter().collect();
            out.push('{');
            for (i, (k, v)) in sorted.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(
                    &serde_json::to_string(k).expect("string serialization is infallible"),
                );
                out.push(':');
                write_canonical(out, v);
            }
            out.push('}');
        },
    }
}

#[cfg(test)]
mod tests;
