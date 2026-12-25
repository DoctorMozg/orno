//! Glob matching, skipped-path formatting, and blocking search dispatch for `Grep`/`Glob`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobMatcher};

use crate::error::ToolError;
use crate::pipeline::Root;

use super::super::fs_util::run_blocking;
use super::Skipped;

/// Add the skipped count or incomplete marker, preserving the trailing newline.
pub(in crate::tool) fn push_skipped_line(out: &mut String, skipped: Skipped) {
    if skipped.paths == 0 && !skipped.capped {
        return;
    }
    let ended_with_newline = out.ends_with('\n');
    if !out.is_empty() && !ended_with_newline {
        out.push('\n');
    }
    if skipped.paths == 0 {
        out.push_str("(ignored-path count incomplete)");
    } else {
        let plus = if skipped.capped { "+" } else { "" };
        let _ = write!(
            out,
            "({}{plus} paths skipped by ignore rules)",
            skipped.paths
        );
    }
    if ended_with_newline {
        out.push('\n');
    }
}

/// Compiled glob applied to a file's path relative to the search directory.
pub(in crate::tool) struct PathMatcher {
    matcher: GlobMatcher,
    name_only: bool,
    directory_prefix: PathBuf,
}

impl PathMatcher {
    /// `bare_matches_name` makes a pattern without `/` match the file name
    /// at any depth, like `rg --glob`; otherwise the whole relative path
    /// must match.
    pub(in crate::tool) fn new(
        tool: &str,
        pattern: &str,
        bare_matches_name: bool,
    ) -> Result<Self, ToolError> {
        let glob: Glob = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|e| ToolError::InvalidArgs {
                name: tool.to_string(),
                message: format!("invalid glob `{pattern}`: {e}"),
            })?;
        Ok(Self {
            matcher: glob.compile_matcher(),
            name_only: bare_matches_name && !pattern.contains('/'),
            directory_prefix: literal_directory_prefix(pattern),
        })
    }

    pub(super) fn wants_directory(&self, relative: &Path) -> bool {
        relative.starts_with(&self.directory_prefix) || self.directory_prefix.starts_with(relative)
    }

    pub(in crate::tool) fn is_match(&self, search_dir: &Path, file: &Path) -> bool {
        let relative = file.strip_prefix(search_dir).unwrap_or(file);
        if self.name_only {
            return relative
                .file_name()
                .is_some_and(|name| self.matcher.is_match(name));
        }
        // A search path that is itself a file strips to an empty path.
        if relative.as_os_str().is_empty() {
            return file
                .file_name()
                .is_some_and(|name| self.matcher.is_match(name));
        }
        self.matcher.is_match(relative)
    }
}

fn literal_directory_prefix(pattern: &str) -> PathBuf {
    let Some((directories, _)) = pattern.rsplit_once('/') else {
        return PathBuf::new();
    };
    directories
        .split('/')
        .take_while(|component| {
            !matches!(*component, "" | "." | "..")
                && !component.bytes().any(|byte| b"*?[]{}\\".contains(&byte))
        })
        .collect()
}

/// Render `file` for the model: relative to `roots[0]` (what `Read` and the
/// other tools resolve relative paths against), absolute under any other root.
pub(in crate::tool) fn display_path(file: &Path, primary_root: &Path) -> String {
    file.strip_prefix(primary_root)
        .unwrap_or(file)
        .display()
        .to_string()
}

/// Resolve the display prefix on the same blocking task that walks the search root.
pub(in crate::tool) async fn run_search<T: Send + 'static>(
    tool: &'static str,
    roots: &[Root],
    requested: &str,
    search: PathBuf,
    scan: impl FnOnce(&Path, &Path) -> Result<T, ToolError> + Send + 'static,
) -> Result<T, ToolError> {
    let primary = (requested != ".").then(|| roots[0].path().to_path_buf());
    run_blocking(tool, move || {
        let primary = primary
            .map(|root| {
                root.canonicalize()
                    .map_err(|error| ToolError::from_io(tool, &root.display().to_string(), error))
            })
            .transpose()?;
        scan(&search, primary.as_deref().unwrap_or(&search))
    })
    .await
}
