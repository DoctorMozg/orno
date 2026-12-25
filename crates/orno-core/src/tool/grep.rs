//! `Grep` tool — regex search over file contents. Read-only effect.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::ops::ControlFlow;
use std::path::Path;

use async_trait::async_trait;
use regex::bytes::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, open_nofollow};
use super::path_guard::{Access, jail_path};
use super::search_util::{
    PathMatcher, Skipped, push_skipped_line, run_search, visit_ordered_files,
};
use super::{ToolEffect, ToolHandler, ToolInvocation, protect_jail_diagnostic};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::pipeline::SearchPolicy;

const DEFAULT_MAX_RESULTS: u32 = 200;
const HARD_MAX_RESULTS: u32 = 2000;
/// A minified bundle is one huge line; clipping keeps one match from
/// consuming the whole output budget.
const MAX_LINE_BYTES: usize = 500;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct GrepArgs {
    #[schemars(description = "Regular expression (Rust regex syntax) to search for.")]
    pattern: String,
    #[schemars(
        description = "File or directory to search. Defaults to the first root. Relative paths resolve against the first root."
    )]
    path: Option<String>,
    #[schemars(
        description = "Only search files matching this glob, e.g. `*.rs` (any depth) or `src/**/*.rs`."
    )]
    glob: Option<String>,
    #[schemars(description = "Match case-insensitively. Default false.")]
    case_insensitive: Option<bool>,
    #[schemars(description = "Maximum matching lines to return. Default 200, at most 2000.")]
    max_results: Option<u32>,
}

#[derive(Debug, Default, Clone)]
pub struct GrepHandler;

#[async_trait]
impl ToolHandler for GrepHandler {
    fn name(&self) -> &str {
        "Grep"
    }
    fn description(&self) -> &str {
        "Search file contents with a regular expression. Returns `path:line:text` lines. \
         Respects .gitignore, skips hidden and binary files."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(GrepArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into(), "/glob".into()]
    }

    #[instrument(skip(self, args), fields(tool.name = "Grep", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let GrepArgs {
            pattern,
            path,
            glob,
            case_insensitive,
            max_results,
        } = serde_json::from_value(args).map_err(|e| invalid_args(e.to_string()))?;

        let query = Query {
            regex: compile_regex(&pattern, case_insensitive.unwrap_or(false))?,
            matcher: glob
                .as_deref()
                .map(|g| PathMatcher::new("Grep", g, true))
                .transpose()?,
            policy: inv.search,
            limit: effective_limit(max_results)?,
        };
        let limit = query.limit;

        let pii = inv.pii_policy();
        let safe_error = |error| {
            if pii.is_some() {
                protect_jail_diagnostic(&inv, error)
            } else {
                error
            }
        };
        let requested = path.as_deref().unwrap_or(".");
        let search_root = jail_path(inv.roots, requested, Access::Read)
            .await
            .map_err(safe_error)?;
        let primary_error = |error| match error {
            ToolError::Recoverable { name, kind, .. } if pii.is_some() => ToolError::Recoverable {
                name,
                kind,
                message: "Grep could not resolve the primary search root".into(),
            },
            other => safe_error(other),
        };
        let Some(middleware) = pii else {
            debug!(search.root = %search_root.display(), search.limit = limit, "grep started");
            return run_search(
                "Grep",
                inv.roots,
                requested,
                search_root,
                move |search_root, primary_root| {
                    let mut out = String::new();
                    let (truncated, skipped) =
                        query.search([search_root, primary_root], |path, line, bytes| {
                            let text = clip_line(String::from_utf8_lossy(bytes));
                            let _ = writeln!(out, "{}:{line}:{text}", path.display());
                            true
                        });
                    Ok(finish_search(out, truncated, skipped, limit))
                },
            )
            .await
            .map_err(primary_error);
        };

        debug!(search.limit = limit, "grep started");
        // Keep complete matches bounded in flight while the caller borrows the redactor.
        let (matches, mut received) = mpsc::channel(1);
        let scan = run_search(
            "Grep",
            inv.roots,
            requested,
            search_root,
            move |search_root, primary_root| {
                // The shared walker and no-follow opener can log unchecked paths.
                tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                    let result = query.search([search_root, primary_root], |path, line, bytes| {
                        let hit = match (path.to_str(), std::str::from_utf8(bytes)) {
                            (Some(path), Ok(text)) => SearchHit::Text {
                                path: path.to_owned(),
                                line,
                                text: text.to_owned(),
                            },
                            _ => SearchHit::UnsupportedEncoding,
                        };
                        matches.blocking_send(hit).is_ok()
                    });
                    Ok(result)
                })
            },
        );
        let render = async {
            let mut out = String::new();
            while let Some(hit) = received.recv().await {
                let SearchHit::Text {
                    mut path,
                    line,
                    mut text,
                } = hit
                else {
                    out.push_str("[Grep match omitted: unsupported text encoding]\n");
                    continue;
                };
                protect_match(&mut path, middleware, inv.redactor)?;
                protect_match(&mut text, middleware, inv.redactor)?;
                let text = clip_line(Cow::Owned(text));
                let _ = writeln!(out, "{path}:{line}:{text}");
            }
            Ok(out)
        };
        let ((truncated, skipped), out) = tokio::try_join!(scan, render).map_err(primary_error)?;
        Ok(finish_search(out, truncated, skipped, limit))
    }
}

fn invalid_args(message: String) -> ToolError {
    ToolError::InvalidArgs {
        name: "Grep".to_string(),
        message,
    }
}

fn compile_regex(pattern: &str, case_insensitive: bool) -> Result<Regex, ToolError> {
    if pattern.is_empty() {
        return Err(invalid_args("`pattern` must not be empty".to_string()));
    }
    RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .build()
        .map_err(|e| invalid_args(format!("invalid regex `{pattern}`: {e}")))
}

fn effective_limit(requested: Option<u32>) -> Result<usize, ToolError> {
    match requested {
        Some(0) => Err(invalid_args("`max_results` must be at least 1".to_string())),
        Some(n) => Ok(n.min(HARD_MAX_RESULTS) as usize),
        None => Ok(DEFAULT_MAX_RESULTS as usize),
    }
}

enum SearchHit {
    Text {
        path: String,
        line: usize,
        text: String,
    },
    UnsupportedEncoding,
}

fn protect_match(
    text: &mut String,
    middleware: &ResolvedMiddleware,
    redactor: Option<&Redactor>,
) -> Result<(), ToolError> {
    let decision = privacy::apply(Payload::Text(text), Boundary::Content, middleware, redactor);
    if matches!(decision.disposition, Disposition::Blocked(_)) {
        return Err(ToolError::PrivacyBlocked { decision });
    }
    Ok(())
}

/// What one call searches for, applied to every file the walk visits.
struct Query {
    regex: Regex,
    matcher: Option<PathMatcher>,
    policy: SearchPolicy,
    limit: usize,
}

impl Query {
    fn search(
        &self,
        [search_root, primary_root]: [&Path; 2],
        mut emit: impl FnMut(&Path, usize, &[u8]) -> bool,
    ) -> (bool, Skipped) {
        let mut found = 0;
        let mut truncated = false;
        let skipped =
            visit_ordered_files(search_root, self.policy, self.matcher.as_ref(), |file| {
                let path = file.strip_prefix(primary_root).unwrap_or(&file);
                let on_match = |line, bytes: &[u8]| {
                    // One match past the limit proves the output is truncated.
                    if found == self.limit {
                        return ControlFlow::Break(true);
                    }
                    if !emit(path, line, bytes) {
                        return ControlFlow::Break(false);
                    }
                    found += 1;
                    ControlFlow::Continue(())
                };
                if let ControlFlow::Break(overflow) = matching_lines(&self.regex, &file, on_match) {
                    truncated = overflow;
                    return false;
                }
                true
            });
        (truncated, skipped)
    }
}

fn finish_search(mut out: String, truncated: bool, skipped: Skipped, limit: usize) -> String {
    if truncated {
        let _ = writeln!(
            out,
            "[truncated: showing first {limit} matches; narrow `pattern`, `path` or `glob`]"
        );
    } else if out.is_empty() {
        out.push_str("No matches found.");
    }
    push_skipped_line(&mut out, skipped);
    out
}

fn matching_lines(
    regex: &Regex,
    file: &Path,
    mut on_match: impl FnMut(usize, &[u8]) -> ControlFlow<bool>,
) -> ControlFlow<bool> {
    let Some(mut reader) = open_text_candidate(file) else {
        return ControlFlow::Continue(());
    };
    let mut buf = Vec::new();
    let mut line_no = 0usize;
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf) {
            Ok(0) => break,
            Ok(_) => {},
            Err(error) => {
                debug!(file.path = %file.display(), %error, "grep stopped reading file");
                break;
            },
        }
        line_no += 1;
        // NUL anywhere means a binary file; drop the rest like ripgrep.
        if buf.contains(&0) {
            break;
        }
        let line = buf.strip_suffix(b"\n").unwrap_or(&buf);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if regex.is_match(line) {
            on_match(line_no, line)?;
        }
    }
    ControlFlow::Continue(())
}

/// Reader positioned at the start of a file worth scanning, or `None` when
/// it is unreadable, oversized, or binary by its first buffer.
fn open_text_candidate(file: &Path) -> Option<BufReader<File>> {
    // Oversized files are almost always generated or data blobs; scanning
    // them would stall the call.
    let opened = open_nofollow("Grep", file).and_then(|f| {
        let len = f
            .metadata()
            .map_err(|e| ToolError::from_io("Grep", &file.display().to_string(), e))?
            .len();
        Ok((f, len))
    });
    let (handle, len) = match opened {
        Ok(pair) => pair,
        Err(error) => {
            debug!(file.path = %file.display(), %error, "grep skipped unreadable file");
            return None;
        },
    };
    if len > MAX_FILE_BYTES {
        debug!(file.path = %file.display(), file.bytes = len, "grep skipped oversized file");
        return None;
    }
    let mut reader = BufReader::new(handle);
    match reader.fill_buf() {
        Ok(head) if head.contains(&0) => None,
        Ok(_) => Some(reader),
        Err(error) => {
            debug!(file.path = %file.display(), %error, "grep skipped unreadable file");
            None
        },
    }
}

fn clip_line(text: Cow<'_, str>) -> Cow<'_, str> {
    if text.len() <= MAX_LINE_BYTES {
        return text;
    }
    let cut = text.floor_char_boundary(MAX_LINE_BYTES);
    Cow::Owned(format!("{}... [line truncated]", &text[..cut]))
}

#[cfg(test)]
mod tests;
