//! Walk, glob and path-display helpers shared by `Grep` and `Glob`.

use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobMatcher};
use ignore::WalkBuilder;
use tracing::warn;

use crate::error::ToolError;

/// Which entries the walkers skip by default; both switches reveal more.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct WalkOptions {
    pub(super) include_hidden: bool,
    pub(super) no_ignore: bool,
}

/// Files visited in stable path order, honoring `.gitignore`, `.ignore` and
/// hidden-file rules unless `options` relax them.
pub(super) fn walk_files(
    dir: &Path,
    options: WalkOptions,
) -> impl Iterator<Item = PathBuf> + use<> {
    walk_paths(dir, options, false)
}

/// Like [`walk_files`], optionally yielding directories too (never `dir`
/// itself). Symlinks are not followed, so a link inside a root cannot lead
/// the walk out of it. `.git` is never entered, even with hidden files shown.
pub(super) fn walk_paths(
    dir: &Path,
    options: WalkOptions,
    include_dirs: bool,
) -> impl Iterator<Item = PathBuf> + use<> {
    // `require_git(false)`: a checkout without `.git` (tarball, CI cache)
    // must still have its `.gitignore` honored. `git_global(false)`: the
    // host's personal ignore file must not change what a recorded run sees.
    let mut builder = WalkBuilder::new(dir);
    builder
        .require_git(false)
        .git_global(false)
        .hidden(!options.include_hidden)
        .sort_by_file_path(Ord::cmp)
        .filter_entry(|entry| entry.depth() == 0 || entry.file_name() != ".git");
    if options.no_ignore {
        builder
            .ignore(false)
            .git_ignore(false)
            .git_exclude(false)
            .parents(false);
    }
    builder.build().filter_map(move |entry| match entry {
        Ok(entry) => {
            let kind = entry.file_type()?;
            let wanted = kind.is_file() || (include_dirs && kind.is_dir() && entry.depth() > 0);
            wanted.then(|| entry.into_path())
        },
        Err(error) => {
            warn!(%error, "skipping unreadable entry during tool walk");
            None
        },
    })
}

/// Compiled glob applied to a file's path relative to the search directory.
pub(super) struct PathMatcher {
    matcher: GlobMatcher,
    name_only: bool,
}

impl PathMatcher {
    /// `bare_matches_name` makes a pattern without `/` match the file name
    /// at any depth, like `rg --glob`; otherwise the whole relative path
    /// must match.
    pub(super) fn new(
        tool: &str,
        pattern: &str,
        bare_matches_name: bool,
    ) -> Result<Self, ToolError> {
        let glob: Glob = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|e| {
                ToolError::invalid_input(tool, format!("invalid glob `{pattern}`: {e}"))
            })?;
        Ok(Self {
            matcher: glob.compile_matcher(),
            name_only: bare_matches_name && !pattern.contains('/'),
        })
    }

    pub(super) fn is_match(&self, search_dir: &Path, file: &Path) -> bool {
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

/// Render `file` for the model: relative to `roots[0]` (what `Read` and the
/// other tools resolve relative paths against), absolute under any other root.
pub(super) fn display_path(file: &Path, primary_root: &Path) -> String {
    file.strip_prefix(primary_root)
        .unwrap_or(file)
        .display()
        .to_string()
}

/// Canonical form of `roots[0]`, the prefix `display_path` strips.
pub(super) fn canonical_primary_root(tool: &str, roots: &[PathBuf]) -> Result<PathBuf, ToolError> {
    let root = roots.first().ok_or_else(|| ToolError::Denied {
        code: crate::events::ToolDenialCode::NoRoots,
        reason: "no jail boundary is configured: `roots` is empty".to_string(),
    })?;
    root.canonicalize()
        .map_err(|e| ToolError::from_io(tool, &root.display().to_string(), e))
}

#[cfg(test)]
pub(super) mod fixtures {
    use std::path::PathBuf;

    use tempfile::TempDir;

    /// Tree shared by the `Grep` and `Glob` tests:
    /// `a.rs`, `sub/b.rs`, `sub/c.txt` are visible; `ignored/`, `.hidden/`
    /// and `bin.dat` must be skipped.
    pub(crate) fn sample_tree() -> TempDir {
        let tmp = TempDir::new().expect("create tempdir");
        let write = |rel: &str, body: &[u8]| {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
            std::fs::write(path, body).expect("seed file");
        };
        write("a.rs", b"fn main() {}\nlet needle = 1;\n");
        write("sub/b.rs", b"Needle here\n");
        write("sub/c.txt", b"nothing\n");
        write(".gitignore", b"ignored/\n");
        write("ignored/x.rs", b"needle ignored\n");
        write(".hidden/h.rs", b"needle hidden\n");
        write("bin.dat", b"needle\0\x01\n");
        tmp
    }

    /// Hidden and gitignored content that only the relaxed walks see:
    /// `.github/workflows/ci.yml` and `target/debug/out.txt`.
    pub(crate) fn hidden_and_ignored_tree() -> TempDir {
        let tmp = TempDir::new().expect("create tempdir");
        let write = |rel: &str, body: &str| {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
            std::fs::write(path, body).expect("seed file");
        };
        write("src/main.rs", "name: build\n");
        write(".github/workflows/ci.yml", "name: build\n");
        write(".gitignore", "target/\n");
        write("target/debug/out.txt", "name: build\n");
        tmp
    }

    pub(crate) fn roots_of(dirs: &[&TempDir]) -> Vec<PathBuf> {
        dirs.iter().map(|d| d.path().to_path_buf()).collect()
    }
}
