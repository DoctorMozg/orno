//! Directory traversal, `.gitignore` matching, and bounded skipped-path probing.

use std::fs::{self, DirEntry, FileType, ReadDir};
use std::io;
use std::path::{Path, PathBuf};

use ignore::{IncrementalIgnore, WalkBuilder};

use crate::pipeline::SearchPolicy;

#[cfg(all(test, debug_assertions))]
use super::NORMAL_READ_DIR_ENTRIES;
#[cfg(test)]
use super::measurement;
use super::{FOOTER_WALK_LIMIT, IGNORED_ENTRY_LIMIT, PathMatcher, SKIPPED_COUNT_CAP};

macro_rules! search_warn {
    ($($tt:tt)*) => {
        tracing::warn!(target: "orno_core::tool::search_util", $($tt)*)
    };
}

macro_rules! search_debug {
    ($($tt:tt)*) => {
        tracing::event!(target: "orno_core::tool::search_util", tracing::Level::DEBUG, $($tt)*)
    };
}

/// Paths the ignore rules kept out of a search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(in crate::tool) struct Skipped {
    /// Ignored paths counted before the count stopped.
    pub(in crate::tool) paths: usize,
    /// The count stopped early, at the count cap or the entry limit, so `paths` is a lower bound.
    pub(in crate::tool) capped: bool,
}

/// Visit all matches without sorting or collecting them.
pub(in crate::tool) fn visit_files(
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
pub(in crate::tool) fn search_files(
    root: &Path,
    policy: SearchPolicy,
    matcher: Option<&PathMatcher>,
) -> (Vec<PathBuf>, Skipped) {
    search_files_capped(root, policy, matcher, SKIPPED_COUNT_CAP)
}

/// Visit matches in path component order. A stopped visitor only leaves footer work.
pub(in crate::tool) fn visit_ordered_files(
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
pub(super) fn search_files_capped(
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

pub(super) struct Search<'a> {
    pub(super) root: &'a Path,
    pub(super) matcher: Option<&'a PathMatcher>,
    pub(super) policy: SearchPolicy,
}

impl Search<'_> {
    pub(super) fn walk(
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
            .inspect_err(|error| {
                search_warn!(%error, path = %self.root.display(), "could not inspect search root");
            })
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
        search_debug!(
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
                    search_warn!(%error, "could not load some ignore rules during tool walk");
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
        .inspect_err(|error| {
            search_warn!(%error, path = %path.display(), "could not open search directory");
        })
        .ok()
}

fn search_entry(entry: io::Result<DirEntry>) -> Option<(DirEntry, FileType)> {
    let entry = entry
        .inspect_err(|error| search_warn!(%error, "skipping unreadable entry during tool walk"))
        .ok()?;
    if entry.file_name() == ".git" {
        return None;
    }
    let kind = entry
        .file_type()
        .inspect_err(|error| search_warn!(%error, "could not inspect search entry"))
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
