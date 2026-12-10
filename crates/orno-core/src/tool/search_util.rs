//! Walk, glob and path-display helpers shared by `Grep` and `Glob`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobMatcher};
use ignore::WalkBuilder;
use tracing::{debug, warn};

use crate::error::ToolError;
use crate::pipeline::{Root, SearchPolicy};

/// Most ignored paths a search counts; past it the skipped line reads `N+`.
pub(super) const SKIPPED_COUNT_CAP: usize = 10_000;

/// Most files the skipped count walks, so a huge ignored tree cannot stall the call.
const SKIPPED_SCAN_LIMIT: usize = 10 * SKIPPED_COUNT_CAP;

/// Paths the ignore rules kept out of a search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct Skipped {
    /// Ignored paths counted before the count stopped.
    pub(super) paths: usize,
    /// The count stopped early, at the cap or the scan limit, so `paths` is a lower bound.
    pub(super) capped: bool,
}

/// Files visited in stable path order under the agent's `search` policy.
/// Symlinks are not followed, so a link inside a root cannot lead the walk
/// out of it. `.git` is never walked, even with hidden files on.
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
        .filter_entry(|entry| entry.file_name() != ".git")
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
/// that pass `wanted`, counted up to [`SKIPPED_COUNT_CAP`].
pub(super) fn count_ignored(
    dir: &Path,
    opts: SearchPolicy,
    wanted: impl Fn(&Path) -> bool,
) -> Skipped {
    count_ignored_capped(dir, opts, wanted, SKIPPED_COUNT_CAP)
}

/// [`count_ignored`] with the cap as a parameter; nothing is counted when the
/// policy does not respect ignore files.
pub(super) fn count_ignored_capped(
    dir: &Path,
    opts: SearchPolicy,
    wanted: impl Fn(&Path) -> bool,
    cap: usize,
) -> Skipped {
    let mut skipped = Skipped::default();
    if !opts.respect_ignore {
        return skipped;
    }
    let unfiltered = SearchPolicy {
        respect_ignore: false,
        ..opts
    };
    // Both walks yield paths in component order, which is `Path`'s `Ord`, so one merge pass
    // finds the files only the unfiltered walk has, without holding either walk in memory.
    let mut kept = walk_files(dir, opts).peekable();
    for (visited, file) in walk_files(dir, unfiltered).enumerate() {
        if visited == SKIPPED_SCAN_LIMIT {
            skipped.capped = true;
            break;
        }
        while kept.next_if(|k| k < &file).is_some() {}
        if kept.next_if_eq(&file).is_some() || !wanted(&file) {
            continue;
        }
        skipped.paths += 1;
        if skipped.paths == cap {
            skipped.capped = true;
            break;
        }
    }
    debug!(
        search.skipped = skipped.paths,
        search.skipped_capped = skipped.capped,
        "counted paths skipped by ignore rules"
    );
    skipped
}

/// End a tool result with the skipped-count line when ignore rules hid any
/// path, keeping the result's own trailing-newline convention.
pub(super) fn push_skipped_line(out: &mut String, skipped: Skipped) {
    if skipped.paths == 0 {
        return;
    }
    let ended_with_newline = out.ends_with('\n');
    if !out.is_empty() && !ended_with_newline {
        out.push('\n');
    }
    let plus = if skipped.capped { "+" } else { "" };
    let _ = write!(
        out,
        "({}{plus} paths skipped by ignore rules)",
        skipped.paths
    );
    if ended_with_newline {
        out.push('\n');
    }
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tempfile::TempDir;

    use super::*;

    fn tree_of(files: &[&str]) -> TempDir {
        let tmp = TempDir::new().expect("create tempdir");
        for rel in files {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
            std::fs::write(path, "needle\n").expect("seed file");
        }
        std::fs::write(tmp.path().join(".gitignore"), "ignored/\n").expect("seed .gitignore");
        tmp
    }

    fn policy(hidden: bool, respect_ignore: bool) -> SearchPolicy {
        SearchPolicy {
            hidden,
            respect_ignore,
        }
    }

    fn relative_walk(dir: &Path, opts: SearchPolicy) -> Vec<String> {
        walk_files(dir, opts)
            .map(|file| display_path(&file, dir))
            .collect()
    }

    const SIX_IGNORED: &[&str] = &[
        "ignored/f0.rs",
        "ignored/f1.rs",
        "ignored/f2.rs",
        "ignored/f3.rs",
        "ignored/f4.rs",
        "ignored/f5.txt",
    ];

    #[test]
    fn skipped_count_cap_is_ten_thousand() {
        assert_eq!(SKIPPED_COUNT_CAP, 10_000);
    }

    #[test]
    fn count_stops_at_the_cap_when_more_paths_are_ignored() {
        let tree = tree_of(SIX_IGNORED);

        let skipped = count_ignored_capped(tree.path(), policy(false, true), |_| true, 3);

        assert_eq!(
            skipped,
            Skipped {
                paths: 3,
                capped: true
            }
        );
    }

    #[test]
    fn count_below_the_cap_is_exact_and_not_capped() {
        let mut files = SIX_IGNORED.to_vec();
        files.push("kept.rs");
        let tree = tree_of(&files);

        let skipped = count_ignored_capped(tree.path(), policy(false, true), |_| true, 10);

        assert_eq!(
            skipped,
            Skipped {
                paths: 6,
                capped: false
            }
        );
    }

    #[test]
    fn count_only_includes_paths_passing_the_filter() {
        let mut files = SIX_IGNORED.to_vec();
        files.push("kept.rs");
        let tree = tree_of(&files);
        let only_txt = |file: &Path| file.extension().is_some_and(|e| e == "txt");

        let skipped = count_ignored_capped(tree.path(), policy(false, true), only_txt, 10);

        assert_eq!(
            skipped,
            Skipped {
                paths: 1,
                capped: false
            }
        );
    }

    #[test]
    fn count_is_zero_when_ignore_rules_are_off() {
        let tree = tree_of(SIX_IGNORED);

        let skipped = count_ignored(tree.path(), policy(false, false), |_| true);

        assert_eq!(skipped, Skipped::default());
    }

    #[test]
    fn default_counter_reports_an_exact_small_count() {
        let tree = tree_of(SIX_IGNORED);

        let skipped = count_ignored(tree.path(), policy(false, true), |_| true);

        assert_eq!(
            skipped,
            Skipped {
                paths: 6,
                capped: false
            }
        );
    }

    /// Ignored paths interleave with kept ones and nest: four are ignored for
    /// `hidden: false` (`b.log`, `ignored/d.rs`, `ignored/sub/f.rs`, `z.log`), five with
    /// `.secret/s.rs` once hidden files are walked.
    fn interleaved_tree() -> TempDir {
        let tmp = TempDir::new().expect("create tempdir");
        for rel in [
            "a.rs",
            "b.log",
            "c.rs",
            "ignored/d.rs",
            "e.rs",
            "ignored/sub/f.rs",
            "z.log",
            ".secret/s.rs",
        ] {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
            std::fs::write(path, "needle\n").expect("seed file");
        }
        std::fs::write(tmp.path().join(".gitignore"), "ignored/\n*.log\n.secret/\n")
            .expect("seed .gitignore");
        tmp
    }

    // `capped` is true iff the count reached the cap, so N == cap reads `N+`.
    #[rstest::rstest]
    #[case::exact_count_below_a_large_cap(policy(false, true), 100, 4, false)]
    #[case::cap_hit_mid_walk_after_kept_files(policy(false, true), 2, 2, true)]
    #[case::count_equal_to_the_cap_is_capped(policy(false, true), 4, 4, true)]
    #[case::one_below_the_count_is_capped(policy(false, true), 3, 3, true)]
    #[case::hidden_on_counts_the_hidden_ignored_file(policy(true, true), 100, 5, false)]
    #[case::hidden_on_count_equal_to_the_cap_is_capped(policy(true, true), 5, 5, true)]
    fn capped_count_over_interleaved_and_nested_ignores(
        #[case] opts: SearchPolicy,
        #[case] cap: usize,
        #[case] paths: usize,
        #[case] capped: bool,
    ) {
        let tree = interleaved_tree();

        let skipped = count_ignored_capped(tree.path(), opts, |_| true, cap);

        assert_eq!(skipped, Skipped { paths, capped });
    }

    #[test]
    fn skipped_line_at_the_cap_reads_cap_plus() {
        let mut out = "a.rs".to_string();

        push_skipped_line(
            &mut out,
            Skipped {
                paths: SKIPPED_COUNT_CAP,
                capped: true,
            },
        );

        assert_eq!(out, "a.rs\n(10000+ paths skipped by ignore rules)");
    }

    #[test]
    fn skipped_line_below_the_cap_has_no_plus() {
        let mut out = "a.rs".to_string();

        push_skipped_line(
            &mut out,
            Skipped {
                paths: 5,
                capped: false,
            },
        );

        assert_eq!(out, "a.rs\n(5 paths skipped by ignore rules)");
    }

    #[test]
    fn nothing_skipped_adds_no_line() {
        let mut out = "a.rs".to_string();

        push_skipped_line(&mut out, Skipped::default());

        assert_eq!(out, "a.rs");
    }

    #[test]
    fn walk_skips_the_git_directory_even_when_hidden_files_are_shown() {
        let tree = tree_of(&[".git/config", ".git/HEAD", ".hidden/h.rs", "a.rs"]);

        for opts in [policy(true, false), policy(true, true)] {
            let files = relative_walk(tree.path(), opts);
            assert_eq!(files, [".gitignore", ".hidden/h.rs", "a.rs"], "{opts:?}");
        }
    }
}
