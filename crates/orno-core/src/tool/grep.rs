//! `Grep` tool — regex search over file contents. Read-only effect.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::ops::ControlFlow;
use std::path::Path;

use async_trait::async_trait;
use regex::bytes::{Regex, RegexBuilder};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, open_nofollow, run_blocking};
use super::path_guard::jail_path;
use super::search_util::{PathMatcher, WalkOptions, canonical_primary_root, walk_files};
use super::{ToolEffect, ToolHandler, ToolInvocation, protect_jail_diagnostic};
use crate::error::ToolError;
use crate::events::Redactor;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};

const DEFAULT_MAX_RESULTS: u32 = 200;
const HARD_MAX_RESULTS: u32 = 2000;
const MAX_CONTEXT_LINES: u32 = 10;
/// A minified bundle is one huge line; clipping keeps one match from
/// consuming the whole output budget.
const MAX_LINE_BYTES: usize = 500;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum OutputMode {
    #[default]
    Content,
    FilesWithMatches,
    Count,
}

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
    #[schemars(
        description = "Maximum matching lines (files in `files_with_matches` and `count` modes) to return. Default 200, at most 2000."
    )]
    max_results: Option<u32>,
    #[schemars(
        description = "`content` (default): matching lines. `files_with_matches`: one path per file. `count`: `path:N` per file."
    )]
    output_mode: Option<OutputMode>,
    #[schemars(description = "Lines of context before each match, 0 to 10. Content mode only.")]
    before: Option<u32>,
    #[schemars(description = "Lines of context after each match, 0 to 10. Content mode only.")]
    after: Option<u32>,
    #[schemars(
        description = "Context lines before and after each match, 0 to 10; `before` and `after` override it. Content mode only."
    )]
    context: Option<u32>,
    #[schemars(
        description = "Let the pattern match across lines (`.` matches newline). Reports the line where each match starts. Default false."
    )]
    multiline: Option<bool>,
    #[schemars(
        description = "Search hidden files and directories (except `.git`). Default false."
    )]
    include_hidden: Option<bool>,
    #[schemars(description = "Do not honor .gitignore and .ignore files. Default false.")]
    no_ignore: Option<bool>,
}

#[derive(Debug, Default, Clone)]
pub struct GrepHandler;

#[async_trait]
impl ToolHandler for GrepHandler {
    fn name(&self) -> &str {
        "Grep"
    }
    fn description(&self) -> &str {
        "Search file contents with a regular expression. Returns `path:line:text` lines, plus \
         `path-line-text` context lines when `before`, `after` or `context` is set. Respects \
         .gitignore, skips hidden and binary files unless `no_ignore` or `include_hidden` is set."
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

    #[instrument(skip(self, args), fields(tool.name = "Grep", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let args: GrepArgs =
            serde_json::from_value(args).map_err(|e| invalid_args(e.to_string()))?;
        let plan = SearchPlan::from_args(&args)?;
        let (mode, limit) = (plan.mode, plan.limit);

        let pii = inv.pii_policy();
        let safe_error = |error| {
            if pii.is_some() {
                protect_jail_diagnostic(&inv, error)
            } else {
                error
            }
        };
        let search_root = jail_path(inv.roots, args.path.as_deref().unwrap_or("."))
            .await
            .map_err(safe_error)?;
        let primary_root =
            canonical_primary_root("Grep", inv.roots).map_err(|error| match error {
                ToolError::Recoverable { name, kind, .. } if pii.is_some() => {
                    ToolError::Recoverable {
                        name,
                        kind,
                        message: "Grep could not resolve the primary search root".into(),
                    }
                },
                other => safe_error(other),
            })?;
        let Some(middleware) = pii else {
            debug!(search.root = %search_root.display(), search.limit = limit, "grep started");
            return run_blocking("Grep", move || {
                let mut out = String::new();
                let truncated = search(&plan, [&search_root, &primary_root], |record| {
                    match record {
                        Record::Line {
                            kind,
                            path,
                            line,
                            text,
                        } => {
                            let text = clip_line(String::from_utf8_lossy(text));
                            write_line(&mut out, kind, &path.display().to_string(), line, &text);
                        },
                        Record::Separator => out.push_str("--\n"),
                        Record::File { path, count } => {
                            write_file(&mut out, &path.display().to_string(), count);
                        },
                    }
                    true
                });
                Ok(finish_search(out, truncated, mode, limit))
            })
            .await;
        };

        debug!(search.limit = limit, "grep started");
        // Keep complete matches bounded in flight while the caller borrows the redactor.
        let (matches, mut received) = mpsc::channel(1);
        let scan = run_blocking("Grep", move || {
            // The shared walker and no-follow opener can log unchecked paths.
            let truncated = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
                search(&plan, [&search_root, &primary_root], |record| {
                    matches
                        .blocking_send(SearchHit::from_record(&record))
                        .is_ok()
                })
            });
            Ok(truncated)
        });
        let render = async {
            let mut out = String::new();
            while let Some(hit) = received.recv().await {
                match hit {
                    SearchHit::Line {
                        kind,
                        mut path,
                        line,
                        mut text,
                    } => {
                        protect_match(&mut path, middleware, inv.redactor)?;
                        protect_match(&mut text, middleware, inv.redactor)?;
                        write_line(&mut out, kind, &path, line, &clip_line(Cow::Owned(text)));
                    },
                    SearchHit::Separator => out.push_str("--\n"),
                    SearchHit::File { mut path, count } => {
                        protect_match(&mut path, middleware, inv.redactor)?;
                        write_file(&mut out, &path, count);
                    },
                    SearchHit::UnsupportedEncoding => {
                        out.push_str("[Grep match omitted: unsupported text encoding]\n");
                    },
                }
            }
            Ok(out)
        };
        let (truncated, out) = tokio::try_join!(scan, render)?;
        Ok(finish_search(out, truncated, mode, limit))
    }
}

fn invalid_args(message: String) -> ToolError {
    ToolError::InvalidArgs {
        name: "Grep".to_string(),
        message,
    }
}

fn invalid_input(message: String) -> ToolError {
    ToolError::invalid_input("Grep", message)
}

fn compile_regex(
    pattern: &str,
    case_insensitive: bool,
    multiline: bool,
) -> Result<Regex, ToolError> {
    if pattern.is_empty() {
        return Err(invalid_input("`pattern` must not be empty".to_string()));
    }
    RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .multi_line(multiline)
        .dot_matches_new_line(multiline)
        .build()
        .map_err(|e| invalid_input(format!("invalid regex `{pattern}`: {e}")))
}

fn effective_limit(requested: Option<u32>) -> Result<usize, ToolError> {
    match requested {
        Some(0) => Err(invalid_input(
            "`max_results` must be at least 1".to_string(),
        )),
        Some(n) => Ok(n.min(HARD_MAX_RESULTS) as usize),
        None => Ok(DEFAULT_MAX_RESULTS as usize),
    }
}

fn context_lines(name: &str, requested: Option<u32>) -> Result<Option<usize>, ToolError> {
    match requested {
        Some(n) if n > MAX_CONTEXT_LINES => Err(invalid_input(format!(
            "`{name}` must be at most {MAX_CONTEXT_LINES}, got {n}"
        ))),
        other => Ok(other.map(|n| n as usize)),
    }
}

/// Everything a search needs besides the roots, resolved from the raw args.
struct SearchPlan {
    regex: Regex,
    matcher: Option<PathMatcher>,
    mode: OutputMode,
    before: usize,
    after: usize,
    multiline: bool,
    limit: usize,
    walk: WalkOptions,
}

impl SearchPlan {
    fn from_args(args: &GrepArgs) -> Result<Self, ToolError> {
        let multiline = args.multiline.unwrap_or(false);
        let regex = compile_regex(
            &args.pattern,
            args.case_insensitive.unwrap_or(false),
            multiline,
        )?;
        let matcher = args
            .glob
            .as_deref()
            .map(|g| PathMatcher::new("Grep", g, true))
            .transpose()?;
        let limit = effective_limit(args.max_results)?;

        let mode = args.output_mode.unwrap_or_default();
        let asked_for_context =
            args.before.is_some() || args.after.is_some() || args.context.is_some();
        if mode != OutputMode::Content && asked_for_context {
            return Err(invalid_input(
                "`before`, `after` and `context` apply only to `output_mode: \"content\"`"
                    .to_string(),
            ));
        }
        let context = context_lines("context", args.context)?;
        let before = context_lines("before", args.before)?
            .or(context)
            .unwrap_or(0);
        let after = context_lines("after", args.after)?.or(context).unwrap_or(0);

        Ok(Self {
            regex,
            matcher,
            mode,
            before,
            after,
            multiline,
            limit,
            walk: WalkOptions {
                include_hidden: args.include_hidden.unwrap_or(false),
                no_ignore: args.no_ignore.unwrap_or(false),
            },
        })
    }

    fn has_context(&self) -> bool {
        self.before > 0 || self.after > 0
    }
}

#[derive(Clone, Copy)]
enum LineKind {
    Match,
    Context,
}

/// One unit of output, borrowed from the search loop.
enum Record<'a> {
    Line {
        kind: LineKind,
        path: &'a Path,
        line: usize,
        text: &'a [u8],
    },
    Separator,
    File {
        path: &'a Path,
        count: Option<usize>,
    },
}

enum SearchHit {
    Line {
        kind: LineKind,
        path: String,
        line: usize,
        text: String,
    },
    Separator,
    File {
        path: String,
        count: Option<usize>,
    },
    UnsupportedEncoding,
}

impl SearchHit {
    fn from_record(record: &Record<'_>) -> Self {
        match *record {
            Record::Line {
                kind,
                path,
                line,
                text,
            } => match (path.to_str(), std::str::from_utf8(text)) {
                (Some(path), Ok(text)) => Self::Line {
                    kind,
                    path: path.to_owned(),
                    line,
                    text: text.to_owned(),
                },
                _ => Self::UnsupportedEncoding,
            },
            Record::Separator => Self::Separator,
            Record::File { path, count } => match path.to_str() {
                Some(path) => Self::File {
                    path: path.to_owned(),
                    count,
                },
                None => Self::UnsupportedEncoding,
            },
        }
    }
}

fn write_line(out: &mut String, kind: LineKind, path: &str, line: usize, text: &str) {
    let sep = match kind {
        LineKind::Match => ':',
        LineKind::Context => '-',
    };
    let _ = writeln!(out, "{path}{sep}{line}{sep}{text}");
}

fn write_file(out: &mut String, path: &str, count: Option<usize>) {
    match count {
        Some(n) => {
            let _ = writeln!(out, "{path}:{n}");
        },
        None => {
            let _ = writeln!(out, "{path}");
        },
    }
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

/// Why a scan stopped early.
enum Halt {
    /// This file has nothing more to contribute; go on to the next one.
    File,
    /// The whole search is over; `truncated` says whether results were cut.
    Search { truncated: bool },
}

fn search(
    plan: &SearchPlan,
    [search_root, primary_root]: [&Path; 2],
    mut emit: impl FnMut(Record<'_>) -> bool,
) -> bool {
    // Counts matching lines in content mode and files in the other modes.
    let mut found = 0;
    let mut file_index = 0usize;
    // (file index, line) of the last printed line, for `--` between groups.
    let mut last_printed: Option<(usize, usize)> = None;

    for file in walk_files(search_root, plan.walk) {
        if plan
            .matcher
            .as_ref()
            .is_some_and(|m| !m.is_match(search_root, &file))
        {
            continue;
        }
        file_index += 1;
        let path = file.strip_prefix(primary_root).unwrap_or(&file);

        if plan.mode != OutputMode::Content {
            match file_entry(plan, &file, path, found, &mut emit) {
                FileEntry::Skipped => {},
                FileEntry::Listed => found += 1,
                FileEntry::Done { truncated } => return truncated,
            }
            continue;
        }

        let outcome = scan_file(plan, &file, |kind, line, bytes| {
            if matches!(kind, LineKind::Match) && found == plan.limit {
                return ControlFlow::Break(Halt::Search { truncated: true });
            }
            let adjacent = last_printed == Some((file_index, line.wrapping_sub(1)));
            let needs_separator = plan.has_context() && last_printed.is_some() && !adjacent;
            if needs_separator && !emit(Record::Separator) {
                return ControlFlow::Break(Halt::Search { truncated: false });
            }
            if !emit(Record::Line {
                kind,
                path,
                line,
                text: bytes,
            }) {
                return ControlFlow::Break(Halt::Search { truncated: false });
            }
            last_printed = Some((file_index, line));
            if matches!(kind, LineKind::Match) {
                found += 1;
            }
            ControlFlow::Continue(())
        });
        if let ControlFlow::Break(Halt::Search { truncated }) = outcome {
            return truncated;
        }
    }
    false
}

enum FileEntry {
    Skipped,
    Listed,
    Done { truncated: bool },
}

/// Handles one file in `files_with_matches` and `count` modes.
fn file_entry(
    plan: &SearchPlan,
    file: &Path,
    path: &Path,
    listed: usize,
    emit: &mut impl FnMut(Record<'_>) -> bool,
) -> FileEntry {
    let mut count = 0usize;
    let first_only = plan.mode == OutputMode::FilesWithMatches;
    let _ = scan_file(plan, file, |_, _, _| {
        count += 1;
        if first_only {
            ControlFlow::Break(Halt::File)
        } else {
            ControlFlow::Continue(())
        }
    });
    if count == 0 {
        return FileEntry::Skipped;
    }
    // One file past the limit proves the output is truncated.
    if listed == plan.limit {
        return FileEntry::Done { truncated: true };
    }
    let count = (plan.mode == OutputMode::Count).then_some(count);
    if emit(Record::File { path, count }) {
        FileEntry::Listed
    } else {
        FileEntry::Done { truncated: false }
    }
}

fn finish_search(mut out: String, truncated: bool, mode: OutputMode, limit: usize) -> String {
    if truncated {
        let unit = if mode == OutputMode::Content {
            "matches"
        } else {
            "files"
        };
        let _ = writeln!(
            out,
            "[truncated: showing first {limit} {unit}; narrow `pattern`, `path` or `glob`]"
        );
    } else if out.is_empty() {
        out.push_str("No matches found.");
    }
    out
}

/// Lines of context around matches, fed one line at a time.
struct ContextWindow {
    before: usize,
    after: usize,
    ring: VecDeque<(usize, Vec<u8>)>,
    after_left: usize,
}

impl ContextWindow {
    fn new(before: usize, after: usize) -> Self {
        Self {
            before,
            after,
            ring: VecDeque::with_capacity(before),
            after_left: 0,
        }
    }

    fn feed(
        &mut self,
        line_no: usize,
        line: &[u8],
        is_match: bool,
        on_line: &mut impl FnMut(LineKind, usize, &[u8]) -> ControlFlow<Halt>,
    ) -> ControlFlow<Halt> {
        if is_match {
            // The ring only ever holds lines that were not printed yet, so
            // adjacent groups come out contiguous and need no `--`.
            for (n, text) in self.ring.drain(..) {
                on_line(LineKind::Context, n, &text)?;
            }
            self.after_left = self.after;
            return on_line(LineKind::Match, line_no, line);
        }
        if self.after_left > 0 {
            self.after_left -= 1;
            return on_line(LineKind::Context, line_no, line);
        }
        if self.before > 0 {
            if self.ring.len() == self.before {
                self.ring.pop_front();
            }
            self.ring.push_back((line_no, line.to_vec()));
        }
        ControlFlow::Continue(())
    }
}

/// Feeds every line of `file` (or each match start in multiline mode) to
/// `on_line`, with context lines around matches when the plan asks for them.
fn scan_file(
    plan: &SearchPlan,
    file: &Path,
    mut on_line: impl FnMut(LineKind, usize, &[u8]) -> ControlFlow<Halt>,
) -> ControlFlow<Halt> {
    let Some(mut reader) = open_text_candidate(file) else {
        return ControlFlow::Continue(());
    };
    let mut window = ContextWindow::new(plan.before, plan.after);
    let outcome = if plan.multiline {
        scan_whole_file(plan, file, &mut reader, &mut window, &mut on_line)
    } else {
        scan_lines(plan, file, &mut reader, &mut window, &mut on_line)
    };
    match outcome {
        ControlFlow::Break(Halt::File) => ControlFlow::Continue(()),
        other => other,
    }
}

fn scan_lines(
    plan: &SearchPlan,
    file: &Path,
    reader: &mut BufReader<File>,
    window: &mut ContextWindow,
    on_line: &mut impl FnMut(LineKind, usize, &[u8]) -> ControlFlow<Halt>,
) -> ControlFlow<Halt> {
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
        let line = trim_eol(&buf);
        window.feed(line_no, line, plan.regex.is_match(line), on_line)?;
    }
    ControlFlow::Continue(())
}

/// Multiline matching needs the whole file at once; the size cap in
/// `open_text_candidate` bounds the allocation.
fn scan_whole_file(
    plan: &SearchPlan,
    file: &Path,
    reader: &mut BufReader<File>,
    window: &mut ContextWindow,
    on_line: &mut impl FnMut(LineKind, usize, &[u8]) -> ControlFlow<Halt>,
) -> ControlFlow<Halt> {
    let mut content = Vec::new();
    if let Err(error) = reader.read_to_end(&mut content) {
        debug!(file.path = %file.display(), %error, "grep stopped reading file");
        return ControlFlow::Continue(());
    }
    if content.contains(&0) {
        return ControlFlow::Continue(());
    }
    let mut starts = match_start_lines(&plan.regex, &content)
        .into_iter()
        .peekable();
    let body = content.strip_suffix(b"\n").unwrap_or(&content);
    if content.is_empty() {
        return ControlFlow::Continue(());
    }
    for (index, line) in body.split(|b| *b == b'\n').enumerate() {
        let line_no = index + 1;
        let is_match = starts.next_if_eq(&line_no).is_some();
        window.feed(line_no, trim_eol(line), is_match, on_line)?;
    }
    ControlFlow::Continue(())
}

/// Distinct 1-based lines on which a match begins, ascending.
#[expect(
    clippy::naive_bytecount,
    reason = "no bytecount or memchr dependency, and the slices are small"
)]
fn match_start_lines(regex: &Regex, content: &[u8]) -> Vec<usize> {
    let mut lines = Vec::new();
    let mut line = 1usize;
    let mut scanned = 0usize;
    for found in regex.find_iter(content) {
        line += content[scanned..found.start()]
            .iter()
            .filter(|b| **b == b'\n')
            .count();
        scanned = found.start();
        if lines.last() != Some(&line) {
            lines.push(line);
        }
    }
    lines
}

fn trim_eol(line: &[u8]) -> &[u8] {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    line.strip_suffix(b"\r").unwrap_or(line)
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
    let cut = (0..=MAX_LINE_BYTES)
        .rev()
        .find(|i| text.is_char_boundary(*i))
        .unwrap_or(0);
    Cow::Owned(format!("{}... [line truncated]", &text[..cut]))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rstest::{fixture, rstest};
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::error::RecoverableKind;
    use crate::middleware::MiddlewareConfig;
    use crate::tool::search_util::fixtures::{hidden_and_ignored_tree, roots_of, sample_tree};

    #[fixture]
    fn tree() -> TempDir {
        sample_tree()
    }

    async fn grep(roots: &[PathBuf], args: Value) -> Result<String, ToolError> {
        GrepHandler
            .invoke(ToolInvocation::for_test_with_roots("call-1", roots), args)
            .await
    }

    /// Matches on lines 2, 4 and 10 of 11.
    #[fixture]
    fn spaced() -> TempDir {
        let tmp = TempDir::new().unwrap();
        let body = "a1\nhit2\na3\nhit4\na5\na6\na7\na8\na9\nhit10\na11\n";
        std::fs::write(tmp.path().join("c.txt"), body).unwrap();
        tmp
    }

    #[rstest]
    #[case::context_merges_overlapping_windows(
        json!({"context": 1}),
        "c.txt-1-a1\nc.txt:2:hit2\nc.txt-3-a3\nc.txt:4:hit4\nc.txt-5-a5\n--\nc.txt-9-a9\nc.txt:10:hit10\nc.txt-11-a11\n"
    )]
    #[case::adjacent_after_windows_need_no_separator(
        json!({"after": 1}),
        "c.txt:2:hit2\nc.txt-3-a3\nc.txt:4:hit4\nc.txt-5-a5\n--\nc.txt:10:hit10\nc.txt-11-a11\n"
    )]
    #[case::before_window_is_capped_at_the_requested_size(
        json!({"before": 2}),
        "c.txt-1-a1\nc.txt:2:hit2\nc.txt-3-a3\nc.txt:4:hit4\n--\nc.txt-8-a8\nc.txt-9-a9\nc.txt:10:hit10\n"
    )]
    #[case::before_and_after_override_context(
        json!({"context": 3, "before": 0, "after": 0}),
        "c.txt:2:hit2\nc.txt:4:hit4\nc.txt:10:hit10\n"
    )]
    #[case::zero_context_prints_no_separators(
        json!({"context": 0}),
        "c.txt:2:hit2\nc.txt:4:hit4\nc.txt:10:hit10\n"
    )]
    #[tokio::test]
    async fn context_windows(spaced: TempDir, #[case] extra: Value, #[case] expected: &str) {
        let mut args = json!({"pattern": "hit"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());

        let out = grep(&roots_of(&[&spaced]), args).await.unwrap();

        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn context_separates_groups_from_different_files() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("a.txt"), "hit\nx\n").unwrap();
        std::fs::write(tmp.path().join("b.txt"), "hit\n").unwrap();

        let out = grep(&roots_of(&[&tmp]), json!({"pattern": "hit", "after": 1}))
            .await
            .unwrap();

        assert_eq!(out, "a.txt:1:hit\na.txt-2-x\n--\nb.txt:1:hit\n");
    }

    #[tokio::test]
    async fn limit_counts_matching_lines_not_context_lines() {
        let tmp = spaced();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "hit", "context": 1, "max_results": 1}),
        )
        .await
        .unwrap();

        assert!(
            out.starts_with("c.txt-1-a1\nc.txt:2:hit2\nc.txt-3-a3\n"),
            "{out}"
        );
        assert!(!out.contains("hit4"), "{out}");
        assert!(out.contains("[truncated: showing first 1 matches"), "{out}");
    }

    #[rstest]
    #[case::files_with_matches(json!({"output_mode": "files_with_matches"}), "c.txt\n")]
    #[case::count(json!({"output_mode": "count"}), "c.txt:3\n")]
    #[case::content_is_the_default(
        json!({"output_mode": "content"}),
        "c.txt:2:hit2\nc.txt:4:hit4\nc.txt:10:hit10\n"
    )]
    #[tokio::test]
    async fn output_modes(spaced: TempDir, #[case] extra: Value, #[case] expected: &str) {
        let mut args = json!({"pattern": "hit"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());

        let out = grep(&roots_of(&[&spaced]), args).await.unwrap();

        assert_eq!(out, expected);
    }

    #[rstest]
    #[case::files_with_matches("files_with_matches", "a.txt\nb.txt\n")]
    #[case::count("count", "a.txt:1\nb.txt:1\n")]
    #[tokio::test]
    async fn file_modes_limit_counts_files(#[case] mode: &str, #[case] shown: &str) {
        let tmp = TempDir::new().unwrap();
        for name in ["a.txt", "b.txt", "c.txt"] {
            std::fs::write(tmp.path().join(name), "hit\n").unwrap();
        }

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "hit", "output_mode": mode, "max_results": 2}),
        )
        .await
        .unwrap();

        assert_eq!(
            out,
            format!(
                "{shown}[truncated: showing first 2 files; narrow `pattern`, `path` or `glob`]\n"
            )
        );
    }

    #[tokio::test]
    async fn file_modes_without_a_match_report_none() {
        let tmp = spaced();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "absent", "output_mode": "count"}),
        )
        .await
        .unwrap();

        assert_eq!(out, "No matches found.");
    }

    #[rstest]
    #[case::spans_two_lines(json!({"pattern": "start.middle", "multiline": true}), "m.txt:1:start\n")]
    #[case::reports_the_start_line(json!({"pattern": "middle\nend", "multiline": true}), "m.txt:2:middle\n")]
    #[case::line_anchors_still_work(json!({"pattern": "^end$", "multiline": true}), "m.txt:3:end\n")]
    #[case::single_line_mode_cannot_span(json!({"pattern": "start.middle"}), "No matches found.")]
    #[case::count_mode(
        json!({"pattern": "(?s)s.*?e", "multiline": true, "output_mode": "count"}),
        "m.txt:1\n"
    )]
    #[tokio::test]
    async fn multiline_matches(#[case] args: Value, #[case] expected: &str) {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("m.txt"), "start\nmiddle\nend\n").unwrap();

        let out = grep(&roots_of(&[&tmp]), args).await.unwrap();

        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn multiline_reports_each_start_line_once_and_supports_context() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("m.txt"), "x\nab ab\ncd\nz\n").unwrap();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "ab", "multiline": true, "context": 1}),
        )
        .await
        .unwrap();

        assert_eq!(out, "m.txt-1-x\nm.txt:2:ab ab\nm.txt-3-cd\n");
    }

    #[tokio::test]
    async fn multiline_skips_files_with_a_late_nul() {
        let tmp = TempDir::new().unwrap();
        let mut body = "needle\n".repeat(2000).into_bytes();
        body.extend_from_slice(b"\0tail\n");
        std::fs::write(tmp.path().join("late.bin"), body).unwrap();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "needle", "multiline": true}),
        )
        .await
        .unwrap();

        assert_eq!(out, "No matches found.");
    }

    #[rstest]
    #[case::default_skips_both(json!({}), "src/main.rs:1:name: build\n")]
    #[case::include_hidden_finds_the_workflow(
        json!({"include_hidden": true}),
        ".github/workflows/ci.yml:1:name: build\nsrc/main.rs:1:name: build\n"
    )]
    #[case::no_ignore_finds_target(
        json!({"no_ignore": true}),
        "src/main.rs:1:name: build\ntarget/debug/out.txt:1:name: build\n"
    )]
    #[case::both_find_everything(
        json!({"include_hidden": true, "no_ignore": true}),
        ".github/workflows/ci.yml:1:name: build\nsrc/main.rs:1:name: build\ntarget/debug/out.txt:1:name: build\n"
    )]
    #[tokio::test]
    async fn hidden_and_ignored_files_are_opt_in(#[case] extra: Value, #[case] expected: &str) {
        let tree = hidden_and_ignored_tree();
        let mut args = json!({"pattern": "name: build"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());

        let out = grep(&roots_of(&[&tree]), args).await.unwrap();

        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn git_directory_stays_unsearched_with_hidden_files() {
        let tree = hidden_and_ignored_tree();
        std::fs::create_dir_all(tree.path().join(".git")).unwrap();
        std::fs::write(tree.path().join(".git/config"), "name: build\n").unwrap();

        let out = grep(
            &roots_of(&[&tree]),
            json!({"pattern": "name: build", "include_hidden": true, "no_ignore": true}),
        )
        .await
        .unwrap();

        assert!(!out.contains(".git/"), "{out}");
    }

    #[rstest]
    #[case::context_over_cap(json!({"pattern": "a", "context": 11}), "`context` must be at most 10")]
    #[case::before_over_cap(json!({"pattern": "a", "before": 11}), "`before` must be at most 10")]
    #[case::after_over_cap(json!({"pattern": "a", "after": 11}), "`after` must be at most 10")]
    #[case::context_with_count(
        json!({"pattern": "a", "output_mode": "count", "context": 1}),
        "only to `output_mode"
    )]
    #[case::before_with_files(
        json!({"pattern": "a", "output_mode": "files_with_matches", "before": 1}),
        "only to `output_mode"
    )]
    #[tokio::test]
    async fn bad_context_arguments_are_invalid_input(
        tree: TempDir,
        #[case] args: Value,
        #[case] needle: &str,
    ) {
        let err = grep(&roots_of(&[&tree]), args).await.unwrap_err();
        match err {
            ToolError::Recoverable { kind, message, .. } => {
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(message.contains(needle), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn context_lines_under_privacy_are_redacted_like_matches() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("p.txt"), "before\nneedle\nafter\n").unwrap();
        let roots = [tmp.path().to_owned()];
        let policy: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
        let policy = policy.resolve(None);
        let mut inv = ToolInvocation::for_test_with_roots("ctx", &roots);
        inv.middleware = Some(&policy);

        let out = GrepHandler
            .invoke(inv, json!({"pattern": "needle", "context": 1}))
            .await
            .unwrap();

        assert_eq!(out, "p.txt-1-before\np.txt:2:needle\np.txt-3-after\n");
    }

    #[tokio::test]
    async fn private_search_omits_unrepresentable_hits() {
        let root = TempDir::new().unwrap();
        std::fs::write(root.path().join("valid.txt"), "needle safe sibling\n").unwrap();
        std::fs::write(
            root.path().join("invalid.txt"),
            b"needle half\xffidentifier\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt as _;
            let path = std::ffi::OsStr::from_bytes(b"invalid\xfffilename");
            std::fs::write(
                root.path().join(path),
                "needle content under invalid path\n",
            )
            .unwrap();
        }
        let roots = [root.path().to_owned()];
        let policy: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
        let policy = policy.resolve(None);
        let args = json!({"pattern": "needle"});

        let legacy = grep(&roots, args.clone()).await.unwrap();
        assert!(legacy.contains("half\u{fffd}identifier"));

        let mut inv = ToolInvocation::for_test_with_roots("private-match", &roots);
        inv.middleware = Some(&policy);
        let protected = GrepHandler.invoke(inv, args).await.unwrap();
        assert!(protected.contains("valid.txt:1:needle safe sibling"));
        assert!(protected.contains("[Grep match omitted: unsupported text encoding]"));
        assert!(!protected.contains("half"));
        assert!(!protected.contains("identifier"));
        assert!(!protected.contains("invalid"));
    }

    #[tokio::test]
    async fn missing_primary_root_uses_safe_metadata_under_privacy() {
        let home = TempDir::new().unwrap();
        let other = TempDir::new().unwrap();
        let private = "missing-root@example.test";
        let roots = [home.path().join(private), other.path().to_path_buf()];
        let policy: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
        let policy = policy.resolve(None);
        for middleware in [None, Some(&policy)] {
            let mut inv = ToolInvocation::for_test_with_roots("root-check", &roots);
            inv.middleware = middleware;
            let args = json!({"path": other.path(), "pattern": "needle"});
            let error = GrepHandler.invoke(inv, args).await.unwrap_err();
            let ToolError::Recoverable { kind, message, .. } = error else {
                panic!("expected recoverable error: {error:?}");
            };
            assert_eq!(kind, RecoverableKind::NotFound);
            assert_eq!(message.contains(private), middleware.is_none());
        }
    }

    #[rstest]
    #[case::case_sensitive_skips_ignored_hidden_binary(
        json!({"pattern": "needle"}),
        "a.rs:2:let needle = 1;\n"
    )]
    #[case::case_insensitive(
        json!({"pattern": "needle", "case_insensitive": true}),
        "a.rs:2:let needle = 1;\nsub/b.rs:1:Needle here\n"
    )]
    #[case::extension_glob_matches_any_depth(
        json!({"pattern": "(?i)needle|nothing", "glob": "*.txt"}),
        "sub/c.txt:1:nothing\n"
    )]
    #[case::path_glob(
        json!({"pattern": "(?i)needle", "glob": "sub/*.rs"}),
        "sub/b.rs:1:Needle here\n"
    )]
    #[case::subdirectory_paths_stay_root_relative(
        json!({"pattern": "(?i)needle", "path": "sub"}),
        "sub/b.rs:1:Needle here\n"
    )]
    #[case::single_file(
        json!({"pattern": "main", "path": "a.rs"}),
        "a.rs:1:fn main() {}\n"
    )]
    #[case::no_match(json!({"pattern": "zzz-absent"}), "No matches found.")]
    #[tokio::test]
    async fn searches_the_tree(tree: TempDir, #[case] args: Value, #[case] expected: &str) {
        let out = grep(&roots_of(&[&tree]), args).await.unwrap();
        assert_eq!(out, expected);
    }

    #[rstest]
    #[case::under_limit(10, 10, false)]
    #[case::over_limit(3, 10, true)]
    #[tokio::test]
    async fn limit_truncates_with_a_note(
        #[case] max_results: u32,
        #[case] lines_in_file: usize,
        #[case] truncated: bool,
    ) {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(lines_in_file)).unwrap();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "hit", "max_results": max_results}),
        )
        .await
        .unwrap();

        let hits = out.lines().filter(|l| l.starts_with("many.txt:")).count();
        assert_eq!(hits, (max_results as usize).min(lines_in_file));
        assert_eq!(out.contains("[truncated:"), truncated, "{out}");
    }

    #[tokio::test]
    async fn requested_limit_is_clamped_to_the_hard_cap() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(2100)).unwrap();

        let out = grep(
            &roots_of(&[&tmp]),
            json!({"pattern": "hit", "max_results": 50_000}),
        )
        .await
        .unwrap();

        assert_eq!(
            out.lines().filter(|l| l.starts_with("many.txt:")).count(),
            2000
        );
        assert!(out.contains("[truncated: showing first 2000"), "{out}");
    }

    #[tokio::test]
    async fn default_limit_is_200() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(250)).unwrap();

        let out = grep(&roots_of(&[&tmp]), json!({"pattern": "hit"}))
            .await
            .unwrap();

        assert_eq!(
            out.lines().filter(|l| l.starts_with("many.txt:")).count(),
            200
        );
        assert!(out.contains("[truncated: showing first 200"), "{out}");
    }

    #[tokio::test]
    async fn very_long_lines_are_clipped() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("min.js"), format!("{}\n", "x".repeat(5000))).unwrap();

        let out = grep(&roots_of(&[&tmp]), json!({"pattern": "x"}))
            .await
            .unwrap();

        assert!(out.len() < 700, "line not clipped: {} bytes", out.len());
        assert!(out.contains("[line truncated]"));
    }

    #[tokio::test]
    async fn crlf_is_stripped_and_invalid_utf8_decoded_lossily() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(tmp.path().join("w.txt"), b"win line\r\nok\xffend\n").unwrap();

        let out = grep(&roots_of(&[&tmp]), json!({"pattern": "win|ok"}))
            .await
            .unwrap();

        assert_eq!(out, "w.txt:1:win line\nw.txt:2:ok\u{fffd}end\n");
    }

    #[tokio::test]
    async fn binary_marker_after_the_first_buffer_stops_the_scan() {
        let tmp = TempDir::new().unwrap();
        let mut body = "needle\n".repeat(2000).into_bytes();
        body.extend_from_slice(b"\0tail\n");
        std::fs::write(tmp.path().join("late.bin"), body).unwrap();

        let out = grep(&roots_of(&[&tmp]), json!({"pattern": "tail"}))
            .await
            .unwrap();

        assert_eq!(out, "No matches found.");
    }

    #[rstest]
    #[case::bad_regex(json!({"pattern": "("}), "invalid regex")]
    #[case::empty_pattern(json!({"pattern": ""}), "must not be empty")]
    #[case::zero_limit(json!({"pattern": "a", "max_results": 0}), "at least 1")]
    #[case::bad_glob(json!({"pattern": "a", "glob": "[z-a"}), "invalid glob")]
    #[tokio::test]
    async fn unusable_values_are_recoverable_invalid_input(
        tree: TempDir,
        #[case] args: Value,
        #[case] needle: &str,
    ) {
        let err = grep(&roots_of(&[&tree]), args).await.unwrap_err();
        match err {
            ToolError::Recoverable {
                name,
                kind,
                message,
            } => {
                assert_eq!(name, "Grep");
                assert_eq!(kind, RecoverableKind::InvalidInput);
                assert!(message.contains(needle), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[rstest]
    #[case::missing_pattern(json!({}), "pattern")]
    #[case::unknown_field(json!({"pattern": "a", "nope": 1}), "nope")]
    #[case::negative_limit(json!({"pattern": "a", "max_results": -1}), "invalid value")]
    #[tokio::test]
    async fn malformed_arguments_are_invalid_args(
        tree: TempDir,
        #[case] args: Value,
        #[case] needle: &str,
    ) {
        let err = grep(&roots_of(&[&tree]), args).await.unwrap_err();
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Grep");
                assert!(message.contains(needle), "{message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[rstest]
    #[case::parent_dir("..")]
    #[case::nested_parent_dir("sub/../..")]
    #[case::absolute_outside("/etc")]
    #[tokio::test]
    async fn escaping_paths_are_denied(tree: TempDir, #[case] path: &str) {
        let err = grep(&roots_of(&[&tree]), json!({"pattern": "x", "path": path}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlinked_dir_pointing_outside_is_denied_as_a_path() {
        let tree = sample_tree();
        let outside = TempDir::new().unwrap();
        std::fs::write(outside.path().join("secret.txt"), "needle\n").unwrap();
        std::os::unix::fs::symlink(outside.path(), tree.path().join("link")).unwrap();

        let err = grep(
            &roots_of(&[&tree]),
            json!({"pattern": "needle", "path": "link"}),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn walk_does_not_follow_symlinks_out_of_the_root() {
        let tree = sample_tree();
        let outside = TempDir::new().unwrap();
        std::fs::write(outside.path().join("secret.txt"), "needle\n").unwrap();
        std::os::unix::fs::symlink(outside.path(), tree.path().join("linkdir")).unwrap();
        std::os::unix::fs::symlink(
            outside.path().join("secret.txt"),
            tree.path().join("linkfile.txt"),
        )
        .unwrap();

        let out = grep(&roots_of(&[&tree]), json!({"pattern": "needle"}))
            .await
            .unwrap();

        assert_eq!(out, "a.rs:2:let needle = 1;\n");
    }

    #[tokio::test]
    async fn empty_roots_is_denied() {
        let err = grep(&[], json!({"pattern": "x"})).await.unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn second_root_is_searchable_by_absolute_path_and_shown_absolute() {
        let first = sample_tree();
        let second = TempDir::new().unwrap();
        std::fs::write(second.path().join("extra.rs"), "needle two\n").unwrap();
        let roots = roots_of(&[&first, &second]);

        let out = grep(
            &roots,
            json!({"pattern": "needle", "path": second.path().to_str().unwrap()}),
        )
        .await
        .unwrap();

        let shown = second.path().canonicalize().unwrap().join("extra.rs");
        assert_eq!(out, format!("{}:1:needle two\n", shown.display()));
    }

    #[tokio::test]
    async fn default_search_dir_is_the_first_root_only() {
        let first = sample_tree();
        let second = TempDir::new().unwrap();
        std::fs::write(second.path().join("extra.rs"), "needle two\n").unwrap();

        let out = grep(&roots_of(&[&first, &second]), json!({"pattern": "needle"}))
            .await
            .unwrap();

        assert_eq!(out, "a.rs:2:let needle = 1;\n");
    }

    #[tokio::test]
    async fn path_outside_every_root_is_denied_naming_all_roots() {
        let first = sample_tree();
        let second = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();

        let err = grep(
            &roots_of(&[&first, &second]),
            json!({"pattern": "x", "path": outside.path().to_str().unwrap()}),
        )
        .await
        .unwrap_err();

        match err {
            ToolError::Denied { reason, .. } => {
                assert!(
                    reason.contains(&second.path().display().to_string()),
                    "{reason}"
                );
            },
            other => panic!("expected Denied, got {other:?}"),
        }
    }

    #[test]
    fn handler_metadata_matches_the_contract() {
        assert_eq!(GrepHandler.name(), "Grep");
        assert_eq!(GrepHandler.effect(), ToolEffect::ReadOnly);
        assert!(GrepHandler.requires_jail());
        let schema = GrepHandler.schema();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["required"], json!(["pattern"]));
        for field in [
            "pattern",
            "path",
            "glob",
            "case_insensitive",
            "max_results",
            "output_mode",
            "before",
            "after",
            "context",
            "multiline",
            "include_hidden",
            "no_ignore",
        ] {
            assert!(schema["properties"][field].is_object(), "missing {field}");
        }
    }
}
