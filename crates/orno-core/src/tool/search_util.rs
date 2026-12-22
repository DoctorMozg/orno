//! Walk, glob and path-display helpers shared by `Grep` and `Glob`.

use std::fmt::Write as _;
use std::fs::{self, DirEntry, FileType, ReadDir};
use std::io;
use std::path::{Path, PathBuf};

use globset::{Glob, GlobBuilder, GlobMatcher};
use ignore::{IncrementalIgnore, WalkBuilder};
use tracing::{debug, warn};

use super::fs_util::run_blocking;
use crate::error::ToolError;
use crate::pipeline::{Root, SearchPolicy};

/// Most ignored paths a search counts; past it the skipped line reads `N+`.
pub(super) const SKIPPED_COUNT_CAP: usize = 10_000;

/// Raw directory entries the optional count may inspect across all ignored subtrees.
const IGNORED_ENTRY_LIMIT: usize = 1_024;

/// Directory opens and entry reads allowed in the normal walk after ordered results stop.
const FOOTER_WALK_LIMIT: usize = 100_000;

/// Paths the ignore rules kept out of a search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct Skipped {
    /// Ignored paths counted before the count stopped.
    pub(super) paths: usize,
    /// The count stopped early, at the count cap or the entry limit, so `paths` is a lower bound.
    pub(super) capped: bool,
}

/// Visit all matches without sorting or collecting them.
pub(super) fn visit_files(
    root: &Path,
    policy: SearchPolicy,
    matcher: Option<&PathMatcher>,
    mut visit: impl FnMut(PathBuf),
) -> Skipped {
    Search {
        root,
        matcher,
        policy,
    }
    .walk(false, SKIPPED_COUNT_CAP, |path| {
        visit(path);
        true
    })
}

#[cfg(test)]
/// Select files with one normal walk and optionally count matches under ignored paths.
/// Callers sort the selected paths in their output order.
pub(super) fn search_files(
    root: &Path,
    policy: SearchPolicy,
    matcher: Option<&PathMatcher>,
) -> (Vec<PathBuf>, Skipped) {
    search_files_capped(root, policy, matcher, SKIPPED_COUNT_CAP)
}

/// Visit matches in path component order. A stopped visitor only leaves footer work.
pub(super) fn visit_ordered_files(
    root: &Path,
    policy: SearchPolicy,
    matcher: Option<&PathMatcher>,
    visit: impl FnMut(PathBuf) -> bool,
) -> Skipped {
    Search {
        root,
        matcher,
        policy,
    }
    .walk(true, SKIPPED_COUNT_CAP, visit)
}

#[cfg(test)]
fn search_files_capped(
    root: &Path,
    policy: SearchPolicy,
    matcher: Option<&PathMatcher>,
    count_cap: usize,
) -> (Vec<PathBuf>, Skipped) {
    let mut kept = Vec::new();
    let skipped = Search {
        root,
        matcher,
        policy,
    }
    .walk(false, count_cap, |path| {
        kept.push(path);
        true
    });
    (kept, skipped)
}

struct WalkEntry {
    path: PathBuf,
    kind: FileType,
    hidden_ancestor: bool,
}

struct Search<'a> {
    root: &'a Path,
    matcher: Option<&'a PathMatcher>,
    policy: SearchPolicy,
}

impl Search<'_> {
    fn walk(
        &self,
        ordered: bool,
        count_cap: usize,
        mut visit: impl FnMut(PathBuf) -> bool,
    ) -> Skipped {
        #[cfg(test)]
        measurement::record(&measurement::WALKS);

        let Ok(kind) = self
            .root
            .symlink_metadata()
            .inspect_err(
                |error| warn!(%error, path = %self.root.display(), "could not inspect search root"),
            )
            .map(|metadata| metadata.file_type())
        else {
            return Skipped::default();
        };
        if !kind.is_dir() {
            if kind.is_file() && self.select_file(self.root) {
                visit(self.root.to_path_buf());
            }
            return Skipped::default();
        }

        let mut ignore = self
            .policy
            .respect_ignore
            .then(|| ignore_matcher(self.root));
        let mut probe = SkippedProbe {
            search: self,
            entries_left: IGNORED_ENTRY_LIMIT,
            footer_steps_left: None,
            count_cap,
            skipped: Skipped::default(),
        };
        let mut pending = vec![WalkEntry {
            path: self.root.to_path_buf(),
            kind,
            hidden_ancestor: false,
        }];
        while let Some(entry) = pending.pop() {
            if entry.kind.is_dir() {
                let first_child = pending.len();
                self.push_children(&entry, &mut ignore, &mut probe, &mut pending);
                if probe.footer_steps_left.is_some() && probe.skipped.capped {
                    break;
                }
                if ordered && probe.footer_steps_left.is_none() {
                    // The stack yields siblings in ascending component order.
                    pending[first_child..].sort_unstable_by(|a, b| b.path.cmp(&a.path));
                }
            } else if probe.footer_steps_left.is_none() && !visit(entry.path) {
                if !self.policy.respect_ignore || probe.skipped.capped {
                    break;
                }
                probe.footer_steps_left = Some(FOOTER_WALK_LIMIT);
            }
        }
        debug!(
            search.skipped = probe.skipped.paths,
            search.skipped_capped = probe.skipped.capped,
            "counted paths skipped by ignore rules"
        );
        probe.skipped
    }

    fn push_children(
        &self,
        dir: &WalkEntry,
        ignore: &mut Option<IncrementalIgnore>,
        probe: &mut SkippedProbe<'_>,
        pending: &mut Vec<WalkEntry>,
    ) {
        if !probe.take_walk_step() {
            return;
        }
        let Some(mut entries) = read_dir(&dir.path) else {
            return;
        };
        while probe.take_walk_step()
            && let Some(raw) = entries.next()
        {
            #[cfg(all(test, debug_assertions))]
            NORMAL_READ_DIR_ENTRIES.set(NORMAL_READ_DIR_ENTRIES.get() + 1);
            let Some((entry, kind)) = search_entry(raw) else {
                continue;
            };
            let path = entry.path();
            let relative = path
                .strip_prefix(self.root)
                .expect("entry below the search root");
            if kind.is_dir() && !self.wants_directory(relative) {
                continue;
            }
            let rule = ignore.as_mut().map(|ignore| {
                let (rule, error) = ignore.matched_with_errors(relative, kind.is_dir());
                if let Some(error) = error {
                    warn!(%error, "could not load some ignore rules during tool walk");
                }
                rule
            });
            let hidden = !self.policy.hidden && is_hidden(&entry);
            if rule
                .as_ref()
                .is_some_and(ignore::IncrementalMatch::is_ignore)
            {
                // Only paths the ignore-off walk would have seen count as skipped.
                if !dir.hidden_ancestor && !hidden {
                    if kind.is_dir() {
                        probe.visit(path);
                    } else {
                        probe.count_file(&path);
                    }
                }
            } else if (!hidden || rule.is_some_and(|rule| rule.is_whitelist()))
                && (kind.is_dir() || (probe.footer_steps_left.is_none() && self.select_file(&path)))
            {
                pending.push(WalkEntry {
                    path,
                    kind,
                    hidden_ancestor: dir.hidden_ancestor || hidden,
                });
            }
        }
    }

    fn wants_file(&self, path: &Path) -> bool {
        self.matcher
            .is_none_or(|matcher| matcher.is_match(self.root, path))
    }

    fn wants_directory(&self, relative: &Path) -> bool {
        self.matcher
            .is_none_or(|matcher| matcher.wants_directory(relative))
    }

    fn select_file(&self, path: &Path) -> bool {
        #[cfg(test)]
        measurement::record(&measurement::NORMAL_FILES);

        self.wants_file(path)
    }
}

fn ignore_matcher(root: &Path) -> IncrementalIgnore {
    // Leave the hidden check to the walk so it can distinguish ignore matches from dotfiles.
    WalkBuilder::new(root)
        .hidden(false)
        .parents(false)
        .require_git(false)
        .git_global(false)
        .build_matchers()
        .pop()
        .expect("one matcher for one search root")
}

struct SkippedProbe<'a> {
    search: &'a Search<'a>,
    entries_left: usize,
    footer_steps_left: Option<usize>,
    count_cap: usize,
    skipped: Skipped,
}

impl SkippedProbe<'_> {
    fn take_walk_step(&mut self) -> bool {
        let Some(left) = &mut self.footer_steps_left else {
            return true;
        };
        if *left == 0 {
            self.skipped.capped = true;
        }
        if self.skipped.capped {
            return false;
        }
        *left -= 1;
        true
    }

    fn visit(&mut self, dir: PathBuf) {
        if self.skipped.capped {
            return;
        }
        let mut pending = vec![dir];
        while let Some(dir) = pending.pop() {
            let Some(entries) = read_dir(&dir) else {
                continue;
            };
            // `take` prevents a lookahead. Charge before inspecting names, types or paths.
            for raw in entries.take(self.entries_left) {
                self.entries_left -= 1;
                #[cfg(test)]
                measurement::record(&measurement::IGNORED_READ_DIR_ENTRIES);

                if let Some((entry, kind)) = search_entry(raw) {
                    #[cfg(test)]
                    if kind.is_file() {
                        measurement::record(&measurement::PROBE_FILES);
                    }
                    if self.search.policy.hidden || !is_hidden(&entry) {
                        let path = entry.path();
                        if kind.is_dir() {
                            let relative = path
                                .strip_prefix(self.search.root)
                                .expect("entry in the probe");
                            if self.search.wants_directory(relative) {
                                pending.push(path);
                            }
                        } else {
                            self.count_file(&path);
                        }
                    }
                }
                if self.entries_left == 0 || self.skipped.capped {
                    self.skipped.capped = true;
                    return;
                }
            }
        }
    }

    fn count_file(&mut self, path: &Path) {
        if !self.skipped.capped && self.search.wants_file(path) {
            self.skipped.paths += 1;
            self.skipped.capped = self.skipped.paths == self.count_cap;
        }
    }
}

fn read_dir(path: &Path) -> Option<ReadDir> {
    fs::read_dir(path)
        .inspect_err(
            |error| warn!(%error, path = %path.display(), "could not open search directory"),
        )
        .ok()
}

fn search_entry(entry: io::Result<DirEntry>) -> Option<(DirEntry, FileType)> {
    let entry = entry
        .inspect_err(|error| warn!(%error, "skipping unreadable entry during tool walk"))
        .ok()?;
    if entry.file_name() == ".git" {
        return None;
    }
    let kind = entry
        .file_type()
        .inspect_err(|error| warn!(%error, "could not inspect search entry"))
        .ok()?;
    (kind.is_dir() || kind.is_file()).then_some((entry, kind))
}

fn is_hidden(entry: &DirEntry) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        const FILE_ATTRIBUTE_HIDDEN: u32 = 0x2;
        if entry
            .metadata()
            .is_ok_and(|metadata| metadata.file_attributes() & FILE_ATTRIBUTE_HIDDEN != 0)
        {
            return true;
        }
    }
    entry.file_name().as_encoded_bytes().starts_with(b".")
}

#[cfg(all(test, debug_assertions))]
thread_local! {
    static NORMAL_READ_DIR_ENTRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod measurement {
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    pub(super) static ACTIVE: AtomicBool = AtomicBool::new(false);
    pub(super) static WALKS: AtomicUsize = AtomicUsize::new(0);
    pub(super) static NORMAL_FILES: AtomicUsize = AtomicUsize::new(0);
    pub(super) static PROBE_FILES: AtomicUsize = AtomicUsize::new(0);
    pub(super) static IGNORED_READ_DIR_ENTRIES: AtomicUsize = AtomicUsize::new(0);

    pub(super) fn record(counter: &AtomicUsize) {
        if ACTIVE.load(Relaxed) {
            counter.fetch_add(1, Relaxed);
        }
    }
}

/// Add the skipped count or incomplete marker, preserving the trailing newline.
pub(super) fn push_skipped_line(out: &mut String, skipped: Skipped) {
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
pub(super) struct PathMatcher {
    matcher: GlobMatcher,
    name_only: bool,
    directory_prefix: PathBuf,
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
            directory_prefix: literal_directory_prefix(pattern),
        })
    }

    fn wants_directory(&self, relative: &Path) -> bool {
        relative.starts_with(&self.directory_prefix) || self.directory_prefix.starts_with(relative)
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
pub(super) fn display_path(file: &Path, primary_root: &Path) -> String {
    file.strip_prefix(primary_root)
        .unwrap_or(file)
        .display()
        .to_string()
}

/// Resolve the display prefix on the same blocking task that walks the search root.
pub(super) async fn run_search<T: Send + 'static>(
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

    pub(crate) fn skipped_footer_tree(capped: bool) -> TempDir {
        let tmp = TempDir::new().expect("create footer fixture");
        std::fs::write(tmp.path().join("kept.rs"), "needle\n").unwrap();
        std::fs::write(tmp.path().join(".gitignore"), "ignored/\n").unwrap();
        let dir = tmp.path().join("ignored");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("nonmatch.txt"), "needle\n").unwrap();
        if capped {
            // The probe exhausts its budget reading the parent before opening any child.
            for index in 0..super::IGNORED_ENTRY_LIMIT {
                std::fs::write(dir.join(format!("{index}.txt")), "").unwrap();
            }
            let child = dir.join("later");
            std::fs::create_dir(&child).unwrap();
            std::fs::write(child.join("sentinel.rs"), "needle\n").unwrap();
        }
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
    use std::path::{Path, PathBuf};

    use tempfile::TempDir;

    use super::{
        IGNORED_ENTRY_LIMIT, PathMatcher, Root, SKIPPED_COUNT_CAP, SearchPolicy, Skipped,
        display_path, fixtures, measurement, push_skipped_line, search_files, search_files_capped,
    };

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
        let (mut selected, _) = search_files(dir, opts, None);
        selected.sort_unstable();
        selected
            .into_iter()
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

        let skipped = search_files_capped(tree.path(), policy(false, true), None, 3).1;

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

        let skipped = search_files_capped(tree.path(), policy(false, true), None, 10).1;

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
        let only_txt = PathMatcher::new("Glob", "**/*.txt", false).unwrap();

        let skipped = search_files_capped(tree.path(), policy(false, true), Some(&only_txt), 10).1;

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

        let skipped = search_files(tree.path(), policy(false, false), None).1;

        assert_eq!(skipped, Skipped::default());
    }

    #[test]
    fn default_counter_reports_an_exact_small_count() {
        let tree = tree_of(SIX_IGNORED);

        let skipped = search_files(tree.path(), policy(false, true), None).1;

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

        let skipped = search_files_capped(tree.path(), opts, None, cap).1;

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

    #[test]
    fn respects_ignore_source_precedence_and_nested_whitelists() {
        let tree = tree_of(&[
            "exact.rs",
            "local.rs",
            "outer.rs",
            "child/outer.rs",
            "child/local.rs",
            "child/include.rs",
            "child/drop.rs",
            ".visible/keep.rs",
            ".visible/outer.rs",
            ".ignored/invisible.rs",
            ".git/info/exclude",
        ]);
        let root = tree.path();
        for (file, rules) in [
            (".git/info/exclude", "*.rs\n"),
            (
                ".gitignore",
                "!exact.rs\nouter.rs\n!local.rs\n!.visible/\n!.visible/keep.rs\n",
            ),
            (".ignore", "local.rs\n.ignored/\n"),
            ("child/.gitignore", "!outer.rs\n!local.rs\n!include.rs\n"),
        ] {
            std::fs::write(root.join(file), rules).unwrap();
        }

        let (mut kept, skipped) = search_files(root, policy(false, true), None);
        kept.sort_unstable();
        let rendered: Vec<_> = kept.iter().map(|path| display_path(path, root)).collect();
        let expected = [
            ".visible/keep.rs",
            "child/include.rs",
            "child/outer.rs",
            "exact.rs",
        ]
        .map(|path| {
            Path::new(path)
                .components()
                .collect::<PathBuf>()
                .display()
                .to_string()
        });
        assert_eq!(rendered, expected);
        assert_eq!(
            skipped,
            Skipped {
                paths: 4,
                capped: false
            }
        );
    }

    #[test]
    fn literal_prefix_prunes_disjoint_ignored_subtrees() {
        let tree = fixtures::skipped_footer_tree(true);
        std::fs::create_dir(tree.path().join("src")).unwrap();
        std::fs::write(tree.path().join("src/code.rs"), "needle\n").unwrap();
        let matcher = PathMatcher::new("Glob", "src/**/*.rs", false).unwrap();

        let (kept, skipped) = search_files(tree.path(), policy(false, true), Some(&matcher));

        assert_eq!(kept, [tree.path().join("src/code.rs")]);
        assert_eq!(skipped, Skipped::default());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stopping_an_ordered_search_with_ignore_off_leaves_later_directories_unopened() {
        use std::mem::MaybeUninit;

        use rustix::{fs::inotify, io::Errno};

        let tree = tree_of(&["a.rs", "z/later.rs"]);
        let later = tree.path().join("z");
        let watch =
            inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC).unwrap();
        inotify::add_watch(&watch, &later, inotify::WatchFlags::OPEN).unwrap();
        let mut buffer = [MaybeUninit::uninit(); 128];
        let mut events = inotify::Reader::new(watch, &mut buffer);
        let mut visited = Vec::new();
        let skipped = super::visit_ordered_files(tree.path(), policy(false, false), None, |file| {
            visited.push(file);
            false
        });
        assert_eq!(visited, [tree.path().join("a.rs")]);
        assert_eq!(skipped, Skipped::default());
        assert!(matches!(events.next(), Err(Errno::AGAIN)));

        let _opened = std::fs::read_dir(&later).unwrap();
        assert!(
            events
                .next()
                .unwrap()
                .events()
                .contains(inotify::ReadFlags::OPEN)
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn stopped_ordered_search_bounds_footer_only_directory_entries() {
        let tree = tree_of(&["a.rs"]);
        let later = tree.path().join("z");
        std::fs::create_dir(&later).unwrap();
        for file in 0..100_002 {
            std::fs::write(later.join(format!("{file}.txt")), "").unwrap();
        }

        let mut visited = Vec::new();
        super::NORMAL_READ_DIR_ENTRIES.set(0);
        let skipped =
            super::visit_ordered_files(tree.path(), SearchPolicy::default(), None, |file| {
                visited.push(file);
                false
            });
        let enumerated = super::NORMAL_READ_DIR_ENTRIES.get() - 3;

        assert_eq!(visited, [tree.path().join("a.rs")]);
        assert_eq!(enumerated, 99_999, "one step opened the directory");
        assert_eq!(
            skipped,
            Skipped {
                paths: 0,
                capped: true
            }
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    fn stopped_ordered_search_stops_reading_the_directory_when_the_count_caps() {
        let tree = tree_of(&["a.rs", "z/one.rs", "z/two.rs", "z/three.rs", "z/four.rs"]);
        std::fs::write(tree.path().join(".gitignore"), "z/*.rs\n").unwrap();
        let search = super::Search {
            root: tree.path(),
            matcher: None,
            policy: SearchPolicy::default(),
        };

        super::NORMAL_READ_DIR_ENTRIES.set(0);
        let skipped = search.walk(true, 2, |_| false);
        let enumerated = super::NORMAL_READ_DIR_ENTRIES.get() - 3;

        assert_eq!(
            skipped,
            Skipped {
                paths: 2,
                capped: true
            }
        );
        assert_eq!(enumerated, 2, "entries in the footer-only directory");
    }

    #[test]
    fn probe_budget_is_shared_across_ignored_directories() {
        let tree = tree_of(&[]);
        std::fs::write(tree.path().join(".gitignore"), "left/\nright/\n").unwrap();
        for dir in ["left", "right"] {
            std::fs::create_dir(tree.path().join(dir)).unwrap();
            for file in 0..=IGNORED_ENTRY_LIMIT / 2 {
                std::fs::write(tree.path().join(dir).join(format!("{file}.txt")), "").unwrap();
            }
        }
        let matcher = PathMatcher::new("Glob", "**/*.txt", false).unwrap();

        let (kept, skipped) = search_files(tree.path(), policy(false, true), Some(&matcher));

        assert!(kept.is_empty());
        assert_eq!(
            skipped,
            Skipped {
                paths: IGNORED_ENTRY_LIMIT,
                capped: true
            }
        );
    }

    const MEASURE_VISIBLE_FILES: usize = 1_000;
    const MEASURE_IGNORED_FILES: usize = 101_024;
    const MEASURE_FIXTURE_SEED: &str = "u13-search-v1";

    fn search_measurement_fixture() -> (TempDir, blake3::Hash) {
        let tmp = TempDir::new().expect("create measurement directory");
        let mut hasher = blake3::Hasher::new();
        hasher.update(MEASURE_FIXTURE_SEED.as_bytes());
        let mut write = |rel: &str, body: &[u8]| {
            std::fs::write(tmp.path().join(rel), body).expect("write measurement file");
            hasher.update(rel.as_bytes());
            hasher.update(b"\0");
            hasher.update(body);
            hasher.update(b"\0");
        };
        std::fs::create_dir(tmp.path().join("z-ignored")).expect("create ignored directory");
        write(".gitignore", b"z-ignored/\n");
        for index in (0..MEASURE_VISIBLE_FILES).rev() {
            write(&format!("a-{index:04}.rs"), b"needle\n");
        }
        for index in 0..MEASURE_IGNORED_FILES - 1 {
            write(&format!("z-ignored/{index:06}.log"), b"needle\n");
        }
        write("z-ignored/zz-sentinel.rs", b"needle\n");
        (tmp, hasher.finalize())
    }

    async fn measure_search_walk() -> (blake3::Hash, String, u128) {
        use crate::tool::{GlobHandler, ToolHandler, ToolInvocation};

        let (tree, hash) = search_measurement_fixture();
        let roots = [Root::rw(tree.path())];
        let args = serde_json::json!({"pattern": "**/*.rs"});
        let started = std::time::Instant::now();
        let out = GlobHandler
            .invoke(
                ToolInvocation::for_test_with_roots("measure-glob", &roots),
                args,
            )
            .await
            .expect("Glob measurement");
        let elapsed_ns = started.elapsed().as_nanos();
        (hash, out, elapsed_ns)
    }

    async fn search_measurement_grep_control() {
        use crate::tool::{GrepHandler, ToolHandler, ToolInvocation};

        let tmp = TempDir::new().expect("create Grep control directory");
        for (name, body) in [
            ("keep.rs", "quiet\nneedle\n"),
            ("quiet.rs", "quiet\n"),
            ("filtered.txt", "needle\n"),
        ] {
            std::fs::write(tmp.path().join(name), body).expect("write Grep control file");
        }
        let roots = [Root::rw(tmp.path())];
        let out = GrepHandler
            .invoke(
                ToolInvocation::for_test_with_roots("measure-grep-control", &roots),
                serde_json::json!({"pattern": "needle", "glob": "*.rs"}),
            )
            .await
            .expect("Grep path and content control");
        assert_eq!(out, "keep.rs:2:needle\n");
    }

    fn search_measurement_visible_paths(out: &str) -> std::str::Lines<'_> {
        let mut lines = out.lines();
        for index in 0..MEASURE_VISIBLE_FILES {
            assert_eq!(lines.next(), Some(format!("a-{index:04}.rs").as_str()));
        }
        lines
    }

    #[tokio::test]
    #[ignore = "release measurement: run with --ignored --exact --nocapture --test-threads=1"]
    #[expect(
        clippy::print_stdout,
        reason = "the measurement line is the test output"
    )]
    async fn search_walk_measurement() {
        use std::sync::atomic::Ordering::Relaxed;

        measurement::ACTIVE.store(true, Relaxed);
        let (hash, out, elapsed_ns) = measure_search_walk().await;
        measurement::ACTIVE.store(false, Relaxed);
        let walks = measurement::WALKS.load(Relaxed);
        let normal = measurement::NORMAL_FILES.load(Relaxed);
        let probe_files = measurement::PROBE_FILES.load(Relaxed);
        let ignored_read_dir_entries = measurement::IGNORED_READ_DIR_ENTRIES.load(Relaxed);
        let mut lines = search_measurement_visible_paths(&out);
        let skipped_paths = match lines.next() {
            Some("(ignored-path count incomplete)") => 0,
            Some("(1+ paths skipped by ignore rules)") => 1,
            footer => panic!("unexpected measurement footer: {footer:?}"),
        };

        assert_eq!(lines.next(), None);
        assert_eq!(walks, 1);
        assert_eq!(normal, MEASURE_VISIBLE_FILES);
        assert_eq!(ignored_read_dir_entries, IGNORED_ENTRY_LIMIT);
        assert_eq!(probe_files, ignored_read_dir_entries);
        search_measurement_grep_control().await;

        println!(
            "\nsearch_walk_measurement: seed={MEASURE_FIXTURE_SEED} fixture_blake3={} \
             elapsed_ns={elapsed_ns} walks={walks} normal_files={normal} \
             comparison_kept_files=0 unfiltered_files_visited=0 \
             unfiltered_files_processed=0 unfiltered_lookahead=0 \
             ignored_probe_files={probe_files} ignored_read_dir_entries={ignored_read_dir_entries} \
             ignored_read_dir_entries_applicable=true matched_files={MEASURE_VISIBLE_FILES} \
             skipped_paths={skipped_paths} skipped_capped=true",
            hash.to_hex()
        );
    }
}
