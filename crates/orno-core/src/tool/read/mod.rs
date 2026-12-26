//! `Read` tool — read a file, or a window of its lines. Read-only effect.

mod render;
mod scan;

use std::ops::Range;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::instrument;

use super::fs_util::{MAX_FILE_BYTES, run_blocking};
use super::path_guard::{Access, jail_file_with_trace};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;
use crate::events::redactor::ReadMatcher;
use crate::middleware::privacy::{BlockReason, Decision, Disposition};

use render::render;
use scan::read_window;

/// Room kept free under the loop's output cap for the continuation marker.
const MARKER_RESERVE_BYTES: usize = 256;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    #[schemars(description = "File path to read.")]
    path: String,
    #[schemars(
        description = "1-based line number to start reading from. Defaults to 1.",
        range(min = 1)
    )]
    #[serde(default)]
    offset: Option<u64>,
    #[schemars(
        description = "Maximum number of lines to return. Defaults to as many as fit in the output cap.",
        range(min = 1)
    )]
    #[serde(default)]
    limit: Option<u64>,
}

/// Which lines to return and how many bytes they may take.
#[derive(Debug, Clone, Copy)]
struct Window {
    first_line: u64,
    max_lines: Option<u64>,
    max_bytes: usize,
}

#[derive(Debug, Default, Clone)]
pub struct ReadHandler;

#[async_trait]
impl ToolHandler for ReadHandler {
    fn name(&self) -> &str {
        "Read"
    }
    fn description(&self) -> &str {
        "Read a text file at the given path. Use `offset` and `limit` to read a window of lines; \
         when more of the file remains, the output ends with a marker naming the next `offset`."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(ReadArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into()]
    }

    fn skip_output_compression(&self) -> bool {
        true
    }

    #[instrument(skip(self, args), fields(tool.name = "Read", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let ReadArgs {
            path,
            offset,
            limit,
        } = serde_json::from_value(args).map_err(|e| invalid_args(e.to_string()))?;
        if offset == Some(0) {
            return Err(invalid_args(
                "`offset` is 1-based and must be at least 1".to_string(),
            ));
        }
        if limit == Some(0) {
            return Err(invalid_args("`limit` must be at least 1".to_string()));
        }
        let window = Window {
            first_line: offset.unwrap_or(1),
            max_lines: limit,
            max_bytes: byte_budget(inv.output_cap),
        };

        let privacy = inv.privacy();
        let protected = privacy.has_identity_protection();
        let resolved = jail_file_with_trace(inv.roots, &path, Access::Read, protected)
            .await
            .map_err(|e| privacy.protect_jail_diagnostic(e))?;
        privacy.check_identity(&resolved.to_string_lossy())?;
        let scan = if privacy.pii_policy().is_some() {
            Scan::Configured
        } else if let Some(redactor) = inv.redactor.filter(|_| protected) {
            let matcher = redactor.snapshot_for_read();
            Scan::Credentials {
                context: credential_context(matcher.snapshot().max_secret_len())?,
                matcher,
            }
        } else {
            Scan::Plain
        };
        let page = run_blocking("Read", move || read_window(&resolved, window, scan))
            .await
            .map_err(|e| privacy.protect_jail_diagnostic(e))?;
        match inv.redactor {
            Some(redactor) => {
                redactor.with_snapshot(|snapshot| render(page, window, &inv, Some(snapshot)))
            },
            None => render(page, window, &inv, None),
        }
    }
}

fn invalid_args(message: String) -> ToolError {
    ToolError::InvalidArgs {
        name: "Read".to_string(),
        message,
    }
}

/// Bytes of file content one call may return: whatever fits under the
/// loop's output cap beside the marker, and never more than `MAX_FILE_BYTES`.
fn byte_budget(output_cap: Option<usize>) -> usize {
    let file_cap = usize::try_from(MAX_FILE_BYTES).unwrap_or(usize::MAX);
    output_cap.map_or(file_cap, |cap| {
        cap.saturating_sub(MARKER_RESERVE_BYTES).clamp(1, file_cap)
    })
}

fn credential_context(longest_pattern: usize) -> Result<usize, ToolError> {
    let overlap = longest_pattern.saturating_sub(1);
    if overlap > byte_budget(None) {
        return Err(protection_error(BlockReason::Limit));
    }
    Ok(overlap + 3)
}

fn protection_error(reason: BlockReason) -> ToolError {
    ToolError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(reason),
            rules: Vec::new(),
        },
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WindowEnd {
    Eof,
    More,
    LineTruncated,
}

enum ReadPage {
    PastEof(u64),
    Lines { bytes: Vec<u8>, end: WindowEnd },
    Configured(Vec<u8>),
    Credentials(CredentialPage),
}

enum Scan {
    Plain,
    Configured,
    Credentials {
        context: usize,
        matcher: ReadMatcher,
    },
}

struct CredentialPage {
    bytes: Vec<u8>,
    selected: Range<usize>,
    start_of_file: bool,
    end_of_file: bool,
    end: WindowEnd,
}

#[cfg(test)]
mod tests;
