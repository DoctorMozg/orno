//! Walk, glob and path-display helpers shared by `Grep` and `Glob`.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobMatcher};
use ignore::WalkBuilder;
use tracing::{debug, warn};

use crate::error::ToolError;
use crate::pipeline::{Root, SearchPolicy};

/// Files visited in stable path order under the agent's `search` policy.
/// Symlinks are not followed, so a link inside a root cannot lead the walk
/// out of it.
pub(super) fn walk_files(dir: &Path, opts: SearchPolicy) -> impl Iterator<Item = PathBuf> + use<> {
    // Only ignore files inside the root count: not the ones above it, nor the host's global
    // file. `require_git(false)` keeps `.gitignore` honored in a checkout without `.git`.
    WalkBuilder::new(dir)
        .hidden(!opts.hidden)
        .parents(false)
        .ignore(opts.respect_ignore)
        .git_ignore(opts.respect_ignore)
        .git_exclude(opts.respect_ignore)
        .require_git(false)
        .git_global(false)
        .sort_by_file_path(Ord::cmp)
        .build()
        .filter_map(|entry| match entry {
            Ok(entry) => entry
                .file_type()
                .is_some_and(|t| t.is_file())
                .then(|| entry.into_path()),
            Err(error) => {
                warn!(%error, "skipping unreadable entry during tool walk");
                None
            },
        })
}

/// Files under `dir` that the ignore rules kept out of [`walk_files`] and
/// that pass `wanted`; zero when the policy does not respect ignore files.
pub(super) fn count_ignored(
    dir: &Path,
    opts: SearchPolicy,
    wanted: impl Fn(&Path) -> bool,
) -> usize {
    if !opts.respect_ignore {
        return 0;
    }
    // A full second walk keeps the count exact even when the search itself stopped early.
    let kept: HashSet<PathBuf> = walk_files(dir, opts).collect();
    let unfiltered = SearchPolicy {
        respect_ignore: false,
        ..opts
    };
    let skipped = walk_files(dir, unfiltered)
        .filter(|file| !kept.contains(file) && wanted(file))
        .count();
    debug!(
        search.skipped = skipped,
        "counted paths skipped by ignore rules"
    );
    skipped
}

/// End a tool result with the skipped-count line when ignore rules hid any path.
pub(super) fn push_skipped_line(out: &mut String, skipped: usize) {
    if skipped == 0 {
        return;
    }
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    let _ = write!(out, "({skipped} paths skipped by ignore rules)");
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
            .map_err(|e| ToolError::InvalidArgs {
                name: tool.to_string(),
                message: format!("invalid glob `{pattern}`: {e}"),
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
pub(super) fn canonical_primary_root(tool: &str, roots: &[Root]) -> Result<PathBuf, ToolError> {
    let root = roots
        .first()
        .map(Root::path)
        .ok_or_else(|| ToolError::Denied {
            code: crate::events::ToolDenialCode::NoRoots,
            reason: "no jail boundary is configured: `roots` is empty".to_string(),
        })?;
    root.canonicalize()
        .map_err(|e| ToolError::from_io(tool, &root.display().to_string(), e))
}

#[cfg(test)]
pub(super) mod fixtures {
    use tempfile::TempDir;

    use crate::pipeline::Root;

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

    pub(crate) fn roots_of(dirs: &[&TempDir]) -> Vec<Root> {
        dirs.iter().map(|d| Root::rw(d.path())).collect()
    }

    /// The parent `*` must no longer hide `plain.rs`; `.secret/` is hidden and ignored so the
    /// skipped count shows whether it honors the hidden setting.
    pub(crate) struct ParentIgnoreTree {
        _tmp: TempDir,
        pub(crate) root: std::path::PathBuf,
    }

    impl ParentIgnoreTree {
        pub(crate) fn roots(&self) -> Vec<Root> {
            vec![Root::rw(&self.root)]
        }
    }

    pub(crate) fn parent_ignore_tree(parent_ignore_file: &str) -> ParentIgnoreTree {
        let tmp = TempDir::new().expect("create tempdir");
        let write = |rel: &str, body: &str| {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
            std::fs::write(path, body).expect("seed file");
        };
        write(parent_ignore_file, "*\n");
        write("root/.gitignore", "ignored.rs\nbuild/\n.secret/\n");
        write("root/plain.rs", "needle plain\n");
        write("root/ignored.rs", "needle ignored\n");
        write("root/build/out1.rs", "needle build one\n");
        write("root/build/out2.rs", "needle build two\n");
        write("root/.hidden/h.rs", "needle hidden\n");
        write("root/.secret/s.rs", "needle secret\n");
        let root = tmp.path().join("root");
        ParentIgnoreTree { _tmp: tmp, root }
    }

    #[test]
    fn parent_ignore_tree_puts_the_star_rule_above_the_walk_root() {
        for name in [".gitignore", ".ignore"] {
            let tree = parent_ignore_tree(name);
            let parent = tree.root.parent().expect("root has a parent");
            assert_eq!(std::fs::read_to_string(parent.join(name)).unwrap(), "*\n");
            assert!(!tree.root.join(".ignore").exists());
            for rel in [
                "plain.rs",
                "ignored.rs",
                "build/out1.rs",
                ".hidden/h.rs",
                ".secret/s.rs",
            ] {
                let body = std::fs::read_to_string(tree.root.join(rel)).unwrap();
                assert!(body.contains("needle"), "{rel}: {body}");
            }
        }
    }
}
