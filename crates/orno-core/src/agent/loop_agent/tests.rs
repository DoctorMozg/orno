mod arc_invariant;
mod cancel;
mod command_tools;
mod cost_budget;
mod events;
pub(crate) mod helpers;
mod history_compaction;
mod hooks;
mod images;
mod llm_request_fields;
mod output_schema;
mod parse_retry;
mod raw_blocks;
mod streaming;
mod strictness_effects;
mod strictness_iteration;
mod strictness_resources;
mod strictness_tools;
mod subagent;
mod tool_denials;
mod tool_errors;
mod tool_images;
mod transcript;

use super::wire_name;

#[test]
fn wire_name_replaces_dots_with_underscores() {
    assert_eq!(
        wire_name("mcp.filesystem.read_file"),
        "mcp_filesystem_read_file"
    );
}

#[test]
fn wire_name_passes_through_dotless_names() {
    assert_eq!(wire_name("Bash"), "Bash");
}
