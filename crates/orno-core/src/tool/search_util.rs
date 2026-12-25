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
mod measurement;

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
pub(super) mod fixtures;

#[cfg(test)]
mod tests;
