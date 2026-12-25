//! `Glob` tool — list files matching a glob. Read-only effect.

use std::collections::BinaryHeap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::invocation::ToolPrivacy;
use super::path_guard::{Access, jail_path};
use super::search_util::{PathMatcher, display_path, push_skipped_line, run_search, visit_files};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;
use crate::middleware::privacy::{BlockReason, Decision, Disposition};

const MAX_PATHS: usize = 2000;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct GlobArgs {
    #[schemars(
        description = "Glob matched against paths relative to `path`, e.g. `**/*.rs` or `src/*.toml`. `*` does not cross `/`."
    )]
    pattern: String,
    #[schemars(
        description = "Directory to search. Defaults to the first root. Relative paths resolve against the first root."
    )]
    path: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct GlobHandler;

#[async_trait]
impl ToolHandler for GlobHandler {
    fn name(&self) -> &str {
        "Glob"
    }
    fn description(&self) -> &str {
        "List files whose path matches a glob pattern, sorted. \
         Respects .gitignore and skips hidden files."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(GlobArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into(), "/pattern".into()]
    }

    #[instrument(skip(self, args), fields(tool.name = "Glob", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let privacy = inv.privacy();
        let protected = privacy.has_identity_protection();
        let GlobArgs { pattern, path } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: "Glob".to_string(),
                message: if protected {
                    "invalid Glob arguments".into()
                } else {
                    e.to_string()
                },
            })?;

        let matcher = PathMatcher::new("Glob", &pattern, false).map_err(|error| {
            if protected {
                ToolError::InvalidArgs {
                    name: "Glob".into(),
                    message: "invalid glob pattern".into(),
                }
            } else {
                error
            }
        })?;
        let safe_error = |error| {
            if protected {
                privacy.protect_jail_diagnostic(error)
            } else {
                error
            }
        };
        let requested = path.as_deref().unwrap_or(".");
        let search_root = jail_path(inv.roots, requested, Access::Read)
            .await
            .map_err(safe_error)?;
        if protected {
            check_path_identity(privacy, &search_root)?;
        } else {
            debug!(search.root = %search_root.display(), "glob started");
        }
        let policy = inv.search;

        let (paths, skipped, total) = run_search(
            "Glob",
            inv.roots,
            requested,
            search_root,
            move |search_root, primary_root| {
                let walk = || {
                    let mut paths = BinaryHeap::new();
                    let mut total = 0;
                    let skipped = visit_files(search_root, policy, Some(&matcher), |file| {
                        total += 1;
                        retain_path(&mut paths, (display_path(&file, primary_root), file));
                    });
                    Ok((paths.into_sorted_vec(), skipped, total))
                };
                if protected {
                    tracing::dispatcher::with_default(&tracing::Dispatch::none(), walk)
                } else {
                    walk()
                }
            },
        )
        .await
        .map_err(safe_error)?;

        let paths = paths
            .into_iter()
            .map(|(shown, file)| {
                if protected {
                    check_path_identity(privacy, &file)?;
                    if file.as_os_str() != shown.as_str() {
                        privacy.check_identity(&shown)?;
                    }
                }
                Ok(shown)
            })
            .collect::<Result<Vec<_>, ToolError>>()?;
        let mut out = render(&paths, total);
        push_skipped_line(&mut out, skipped);
        Ok(out)
    }
}

fn check_path_identity(privacy: ToolPrivacy<'_>, path: &Path) -> Result<(), ToolError> {
    let text = path.to_str().ok_or_else(|| ToolError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(BlockReason::Malformed),
            rules: Vec::new(),
        },
    })?;
    privacy.check_identity(text)
}

fn retain_path(paths: &mut BinaryHeap<(String, PathBuf)>, path: (String, PathBuf)) {
    if paths.len() < MAX_PATHS {
        paths.push(path);
    } else if let Some(mut largest) = paths.peek_mut()
        && path < *largest
    {
        *largest = path;
    }
}

fn render(paths: &[String], total: usize) -> String {
    if paths.is_empty() {
        return "No files matched.".to_string();
    }
    let mut out = paths.join("\n");
    if total > MAX_PATHS {
        let _ = write!(
            out,
            "\n[truncated: showing first {MAX_PATHS} of {total} matches; narrow `pattern` or `path`]"
        );
    }
    out
}

#[cfg(test)]
mod tests;
