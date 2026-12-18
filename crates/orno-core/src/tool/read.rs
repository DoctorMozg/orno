//! `Read` tool — read a file, or a window of its lines. Read-only effect.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::fmt::Write as _;
use std::io::{BufRead as _, BufReader, Read as _};
use std::ops::Range;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, open_nofollow, run_blocking};
use super::path_guard::{Access, denied, jail_file_with_trace};
use super::{ToolEffect, ToolHandler, ToolInvocation, protect_jail_diagnostic};
use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::events::redactor::{ReadMatcher, RedactionSnapshot};
use crate::middleware::privacy::{self, BlockReason, Decision, Disposition, ReadSpan};

/// Room kept free under the loop's output cap for the continuation marker.
const MARKER_RESERVE_BYTES: usize = 256;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadArgs {
    #[schemars(description = "File path to read.")]
    path: String,
    #[schemars(
        description = "1-based line number to start reading from. Defaults to 1.",
        range(min = 1)
    )]
    #[serde(default)]
    offset: Option<u64>,
    #[schemars(
        description = "Maximum number of lines to return. Defaults to as many as fit in the output cap.",
        range(min = 1)
    )]
    #[serde(default)]
    limit: Option<u64>,
}

/// Which lines to return and how many bytes they may take.
#[derive(Debug, Clone, Copy)]
struct Window {
    first_line: u64,
    max_lines: Option<u64>,
    max_bytes: usize,
}

#[derive(Debug, Default, Clone)]
pub struct ReadHandler;

#[async_trait]
impl ToolHandler for ReadHandler {
    fn name(&self) -> &str {
        "Read"
    }
    fn description(&self) -> &str {
        "Read a text file at the given path. Use `offset` and `limit` to read a window of lines; \
         when more of the file remains, the output ends with a marker naming the next `offset`."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(ReadArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into()]
    }

    fn skip_output_compression(&self) -> bool {
        true
    }

    #[instrument(skip(self, args), fields(tool.name = "Read", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let ReadArgs {
            path,
            offset,
            limit,
        } = serde_json::from_value(args).map_err(|e| invalid_args(e.to_string()))?;
        if offset == Some(0) {
            return Err(invalid_args(
                "`offset` is 1-based and must be at least 1".to_string(),
            ));
        }
        if limit == Some(0) {
            return Err(invalid_args("`limit` must be at least 1".to_string()));
        }
        let window = Window {
            first_line: offset.unwrap_or(1),
            max_lines: limit,
            max_bytes: byte_budget(inv.output_cap),
        };

        let protected = inv.has_identity_protection();
        let resolved = jail_file_with_trace(inv.roots, &path, Access::Read, protected)
            .await
            .map_err(|e| protect_jail_diagnostic(&inv, e))?;
        inv.check_effect_identity(&resolved.to_string_lossy())?;
        let scan = if inv.pii_policy().is_some() {
            Scan::Configured
        } else if let Some(redactor) = inv.redactor.filter(|_| protected) {
            let matcher = redactor.snapshot_for_read();
            Scan::Credentials {
                context: credential_context(matcher.snapshot().max_secret_len())?,
                matcher,
            }
        } else {
            Scan::Plain
        };
        let page = run_blocking("Read", move || read_window(&resolved, window, scan))
            .await
            .map_err(|e| protect_jail_diagnostic(&inv, e))?;
        match inv.redactor {
            Some(redactor) => {
                redactor.with_snapshot(|snapshot| render(page, window, &inv, Some(snapshot)))
            },
            None => render(page, window, &inv, None),
        }
    }
}

fn invalid_args(message: String) -> ToolError {
    ToolError::InvalidArgs {
        name: "Read".to_string(),
        message,
    }
}

/// Bytes of file content one call may return: whatever fits under the
/// loop's output cap beside the marker, and never more than `MAX_FILE_BYTES`.
fn byte_budget(output_cap: Option<usize>) -> usize {
    let file_cap = usize::try_from(MAX_FILE_BYTES).unwrap_or(usize::MAX);
    output_cap.map_or(file_cap, |cap| {
        cap.saturating_sub(MARKER_RESERVE_BYTES).clamp(1, file_cap)
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WindowEnd {
    Eof,
    More,
    LineTruncated,
}

enum ReadPage {
    PastEof(u64),
    Lines { bytes: Vec<u8>, end: WindowEnd },
    Configured(Vec<u8>),
    Credentials(CredentialPage),
}

enum Scan {
    Plain,
    Configured,
    Credentials {
        context: usize,
        matcher: ReadMatcher,
    },
}

struct CredentialPage {
    bytes: Vec<u8>,
    selected: Range<usize>,
    start_of_file: bool,
    end_of_file: bool,
    end: WindowEnd,
}

impl CredentialPage {
    fn truncate_at(mut self, end: usize) -> Self {
        self.selected.end = end;
        let mut source = 0;
        for chunk in self.bytes.utf8_chunks() {
            let valid = chunk.valid();
            let next = source + valid.len() + chunk.invalid().len();
            if end < next {
                self.selected.end =
                    source + valid.floor_char_boundary((end - source).min(valid.len()));
                break;
            }
            source = next;
        }
        self.end = WindowEnd::LineTruncated;
        self
    }

    fn settle_eof(
        &mut self,
        reader: &mut BufReader<std::fs::File>,
        scanned: usize,
        context: usize,
    ) -> std::io::Result<bool> {
        // Retain lookahead bytes for the next probe.
        let lookahead = scanned + context + 1;
        if !self.end_of_file && self.bytes.len() < lookahead {
            let room = lookahead - self.bytes.len();
            reader.take(room as u64).read_to_end(&mut self.bytes)?;
            self.end_of_file = self.bytes.len() < lookahead;
        }
        if self.end_of_file && scanned == self.bytes.len() {
            self.selected.end = scanned;
            self.end = WindowEnd::Eof;
            return Ok(true);
        }
        Ok(false)
    }
}

fn read_window(path: &Path, window: Window, scan: Scan) -> Result<ReadPage, ToolError> {
    let io_failure = |e: std::io::Error| ToolError::from_io("Read", &path.display().to_string(), e);
    let file = open_nofollow("Read", path)?;
    if !file.metadata().map_err(io_failure)?.is_file() {
        return Err(denied(
            ToolDenialCode::InvalidPath,
            "opened target is not a regular file".into(),
        ));
    }
    let mut bytes = Vec::new();
    if matches!(scan, Scan::Configured) {
        // Rules can need context on either side of the requested window.
        let limit = privacy::MAX_PAYLOAD_BYTES as u64;
        file.take(limit + 1)
            .read_to_end(&mut bytes)
            .map_err(io_failure)?;
        if bytes.len() as u64 > limit {
            return Err(protection_error(BlockReason::Limit));
        }
        let line_count = bytes.split_inclusive(|&byte| byte == b'\n').count();
        if window.first_line - 1 > line_count as u64 {
            return Ok(past_eof(None, window, line_count as u64));
        }
        return Ok(ReadPage::Configured(bytes));
    }

    let mut reader = BufReader::new(file);
    let mut skipped_bytes = 0;
    for skipped in 1..window.first_line {
        let size = reader.skip_until(b'\n').map_err(io_failure)?;
        if size == 0 {
            let trace_path = matches!(scan, Scan::Plain).then_some(path);
            return Ok(past_eof(trace_path, window, skipped - 1));
        }
        skipped_bytes += size as u64;
    }

    if let Scan::Credentials { context, matcher } = scan {
        return read_credentials(
            &mut reader,
            window,
            skipped_bytes,
            context,
            &matcher.snapshot(),
        )
        .map_err(io_failure)?
        .map(ReadPage::Credentials)
        .ok_or_else(|| protection_error(BlockReason::Limit));
    }

    let end = collect_lines(&mut reader, window, &mut bytes).map_err(io_failure)?;
    Ok(ReadPage::Lines { bytes, end })
}

fn credential_context(longest_pattern: usize) -> Result<usize, ToolError> {
    let overlap = longest_pattern.saturating_sub(1);
    if overlap > byte_budget(None) {
        return Err(protection_error(BlockReason::Limit));
    }
    Ok(overlap + 3)
}

fn read_credentials(
    reader: &mut BufReader<std::fs::File>,
    window: Window,
    skipped_bytes: u64,
    context: usize,
    secrets: &RedactionSnapshot<'_>,
) -> std::io::Result<Option<CredentialPage>> {
    let left = context.min(usize::try_from(skipped_bytes).unwrap_or(usize::MAX));
    reader.seek_relative(-i64::try_from(left).expect("bounded credential context"))?;
    let mut page = CredentialPage {
        bytes: vec![0; left],
        selected: left..left,
        start_of_file: skipped_bytes == left as u64,
        end_of_file: false,
        end: WindowEnd::More,
    };
    reader.read_exact(&mut page.bytes)?;

    let cap = byte_budget(None);
    let mut probe = (window.max_bytes + context + 1).min(cap);
    let mut scanned = left;
    let mut lines = 0;
    loop {
        let target = left + probe;
        while scanned < target && window.max_lines != Some(lines) {
            if !page.end_of_file && scanned == page.bytes.len() {
                let room = target - scanned;
                let read = reader
                    .take(room as u64)
                    .read_until(b'\n', &mut page.bytes)?;
                page.end_of_file = read < room && (read == 0 || page.bytes.last() != Some(&b'\n'));
            }
            let available = page.bytes.len().min(target);
            if scanned == available {
                break;
            }
            if let Some(newline) = page.bytes[scanned..available]
                .iter()
                .position(|b| *b == b'\n')
            {
                scanned += newline + 1;
                page.selected.end = scanned;
                lines += 1;
            } else {
                scanned = available;
            }
        }

        if page.settle_eof(reader, scanned, context)? || window.max_lines == Some(lines) {
            return Ok(Some(page));
        }
        if !page.selected.is_empty() {
            let Ok(rendered) = render_credential_window(&page, window, secrets) else {
                return Ok(None);
            };
            if rendered.taken < lines
                || rendered.end == WindowEnd::LineTruncated
                || rendered.output.len() == window.max_bytes
                || probe == cap
            {
                return Ok(Some(page));
            }
        }
        if probe == cap {
            return Ok(Some(page.truncate_at(scanned)));
        }
        // Scale work with the source needed to settle the rendered page.
        probe = (probe * 2).min(cap);
    }
}

fn past_eof(path: Option<&Path>, window: Window, lines: u64) -> ReadPage {
    debug!(
        file.path = path.map(|path| tracing::field::display(path.display())),
        read.offset = window.first_line,
        file.lines = lines,
        "offset past end of file"
    );
    ReadPage::PastEof(lines)
}

fn collect_lines(
    reader: &mut BufReader<std::fs::File>,
    window: Window,
    buf: &mut Vec<u8>,
) -> std::io::Result<WindowEnd> {
    let mut taken = 0u64;
    while window.max_lines.is_none_or(|max| taken < max) {
        let before = buf.len();
        let room = window.max_bytes - before;
        let read = reader.take(room as u64 + 1).read_until(b'\n', buf)?;
        if read == 0 {
            return Ok(WindowEnd::Eof);
        }
        if read <= room {
            taken += 1;
            continue;
        }
        if taken > 0 {
            buf.truncate(before);
            return Ok(WindowEnd::More);
        }

        // Finish decoding a UTF-8 character that straddles the byte cap.
        if buf.last() != Some(&b'\n') {
            let cap = window.max_bytes as u64 + 4;
            reader
                .take(cap.saturating_sub(buf.len() as u64))
                .read_until(b'\n', buf)?;
        }
        return Ok(WindowEnd::LineTruncated);
    }
    Ok(if reader.fill_buf()?.is_empty() {
        WindowEnd::Eof
    } else {
        WindowEnd::More
    })
}

fn protection_error(reason: BlockReason) -> ToolError {
    ToolError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(reason),
            rules: Vec::new(),
        },
    }
}

fn render(
    page: ReadPage,
    window: Window,
    inv: &ToolInvocation<'_>,
    secrets: Option<&RedactionSnapshot<'_>>,
) -> Result<String, ToolError> {
    let output = match page {
        ReadPage::PastEof(lines) => format!(
            "[offset {} is past the end of the file, which has {lines} lines]",
            window.first_line,
        ),
        ReadPage::Configured(bytes) => {
            let policy = inv.pii_policy().expect("configured Read scan");
            return render_configured(&String::from_utf8_lossy(&bytes), window, policy, secrets);
        },
        ReadPage::Credentials(page) => {
            render_credentials(&page, window, secrets.expect("credential Read scan"))?
        },
        // Registration can activate protection after the scan mode was selected.
        ReadPage::Lines { .. } if secrets.is_some_and(|secrets| secrets.max_secret_len() > 0) => {
            return Err(protection_error(BlockReason::Limit));
        },
        ReadPage::Lines { bytes, end } => {
            let lines = bytes
                .split_inclusive(|&byte| byte == b'\n')
                .map(String::from_utf8_lossy);
            render_lines(lines, window, end)
        },
    };
    if let Some(secrets) = secrets
        && let Cow::Owned(mut safe) = secrets.redact_read_output(&output)
    {
        // A marker or page join may itself match a newly protected value.
        safe.truncate(
            safe.floor_char_boundary((window.max_bytes + MARKER_RESERVE_BYTES).min(safe.len())),
        );
        return Ok(safe);
    }
    Ok(output)
}

fn render_configured(
    text: &str,
    window: Window,
    policy: &crate::middleware::ResolvedMiddleware,
    secrets: Option<&RedactionSnapshot<'_>>,
) -> Result<String, ToolError> {
    let (mut decision, spans) = privacy::evaluate_read_text(text, policy, secrets);
    if matches!(decision.disposition, Disposition::Blocked(_)) {
        return Err(ToolError::PrivacyBlocked { decision });
    }
    let spans = merge_read_spans(spans.unwrap_or_default());
    let lines = || protected_lines(text, 0..text.len(), &spans, secrets);
    if !spans.is_empty() {
        let mut replacement = String::new();
        for line in lines() {
            if line.len() > privacy::MAX_PAYLOAD_BYTES - replacement.len() {
                return Err(protection_error(BlockReason::Limit));
            }
            replacement.push_str(&line);
        }
        if let Err(reason) = privacy::check_read_replacement(&replacement, policy) {
            if reason == BlockReason::Limit {
                return Err(protection_error(reason));
            }
            decision.disposition = Disposition::Blocked(reason);
            return Err(ToolError::PrivacyBlocked { decision });
        }
    }
    let start = usize::try_from(window.first_line - 1).unwrap_or(usize::MAX);
    let output = render_lines(lines().skip(start), window, WindowEnd::Eof);
    if secrets.is_some_and(|secrets| secrets.has_read_match(&output)) {
        // A newly formed cross-line or pagination join affects this page alone.
        decision.disposition = Disposition::Blocked(BlockReason::Unstable);
        return Err(ToolError::PrivacyBlocked { decision });
    }
    Ok(output)
}

fn render_credentials(
    page: &CredentialPage,
    window: Window,
    secrets: &RedactionSnapshot<'_>,
) -> Result<String, ToolError> {
    Ok(render_credential_window(page, window, secrets)?.format(window))
}

fn render_credential_window(
    page: &CredentialPage,
    window: Window,
    secrets: &RedactionSnapshot<'_>,
) -> Result<RenderedWindow, ToolError> {
    let context = credential_context(secrets.max_secret_len())?;
    if page.selected.start > page.selected.end
        || page.selected.end > page.bytes.len()
        || (page.end == WindowEnd::Eof && !page.end_of_file)
        || (page.selected.is_empty()
            && (page.end != WindowEnd::Eof || page.selected.end != page.bytes.len()))
        || (!page.start_of_file && page.selected.start < context)
        || (!page.end_of_file && page.bytes.len() - page.selected.end < context)
    {
        return Err(protection_error(BlockReason::Limit));
    }
    let text = String::from_utf8_lossy(&page.bytes);
    let selected = match &text {
        Cow::Borrowed(text) => text
            .get(page.selected.clone())
            .map(|_| page.selected.clone()),
        Cow::Owned(text) => lossy_range(&page.bytes, &page.selected, text.len()),
    }
    .ok_or_else(|| protection_error(BlockReason::Limit))?;
    let matches = secrets.read_spans(&text);
    // An incomplete first line proves overflow only while its selected prefix has no matches.
    if page.end == WindowEnd::LineTruncated
        && (selected.len() <= window.max_bytes
            || matches
                .iter()
                .any(|span| span.start < selected.end && span.end > selected.start))
    {
        return Err(protection_error(BlockReason::Limit));
    }
    let spans: Vec<_> = matches.into_iter().map(ReadSpan::credential).collect();
    Ok(select_lines(
        protected_lines(&text, selected, &spans, Some(secrets)),
        window,
        page.end,
    ))
}

fn lossy_range(bytes: &[u8], selected: &Range<usize>, decoded_len: usize) -> Option<Range<usize>> {
    let raw = [selected.start, selected.end];
    let mut mapped = raw.map(|offset| (offset == bytes.len()).then_some(decoded_len));
    let mut source = 0;
    let mut decoded = 0;
    for chunk in bytes.utf8_chunks() {
        let valid = chunk.valid();
        for (offset, boundary) in raw.into_iter().zip(&mut mapped) {
            if let Some(within) = offset.checked_sub(source)
                && valid.is_char_boundary(within)
            {
                *boundary = Some(decoded + within);
            }
        }
        source += valid.len() + chunk.invalid().len();
        decoded += valid.len();
        if !chunk.invalid().is_empty() {
            decoded += char::REPLACEMENT_CHARACTER.len_utf8();
        }
        if source > selected.end {
            break;
        }
    }
    Some(mapped[0]?..mapped[1]?)
}

fn merge_read_spans(mut spans: Vec<ReadSpan>) -> Vec<ReadSpan> {
    // An exact tie keeps the configured marker, which was collected first.
    spans.sort_by_key(|span| (span.range.start, Reverse(span.range.end)));
    let mut merged: Vec<ReadSpan> = Vec::new();
    for span in spans {
        if let Some(last) = merged.last_mut()
            && span.range.start < last.range.end
        {
            last.range.end = last.range.end.max(span.range.end);
        } else {
            merged.push(span);
        }
    }
    merged
}

fn protected_lines<'a>(
    source: &'a str,
    selected: Range<usize>,
    spans: &'a [ReadSpan],
    secrets: Option<&'a RedactionSnapshot<'_>>,
) -> impl Iterator<Item = Cow<'a, str>> {
    let mut start = selected.start;
    source[selected].split_inclusive('\n').map(move |line| {
        let end = start + line.len();
        let first = spans.partition_point(|span| span.range.end <= start);
        let past_last = spans.partition_point(|span| span.range.start < end);
        let protected = protect_line(line, start, &spans[first..past_last], secrets);
        start = end;
        protected
    })
}

fn protect_line<'a>(
    line: &'a str,
    start: usize,
    spans: &[ReadSpan],
    secrets: Option<&RedactionSnapshot<'_>>,
) -> Cow<'a, str> {
    if spans.is_empty() {
        return Cow::Borrowed(line);
    }
    // Keep logical delimiters in their original positions even when a match crosses them.
    let body = line.strip_suffix('\n').unwrap_or(line);
    let body_end = start + body.len();
    let mut candidate = String::new();
    let mut copied = 0;
    for span in spans {
        if span.range.start >= start {
            candidate.push_str(&body[copied..span.range.start - start]);
            candidate.push_str(span.marker);
        }
        copied = span.range.end.min(body_end) - start;
    }
    candidate.push_str(&body[copied..]);
    if let Some(secrets) = secrets
        && let Cow::Owned(safe) = secrets.redact_read_output(&candidate)
    {
        candidate = safe;
    }
    if body.len() < line.len() {
        candidate.push('\n');
    }
    Cow::Owned(candidate)
}

fn render_lines(
    lines: impl Iterator<Item = impl AsRef<str>>,
    window: Window,
    end: WindowEnd,
) -> String {
    select_lines(lines, window, end).format(window)
}

struct RenderedWindow {
    output: String,
    taken: u64,
    end: WindowEnd,
}

fn select_lines(
    lines: impl Iterator<Item = impl AsRef<str>>,
    window: Window,
    mut end: WindowEnd,
) -> RenderedWindow {
    let mut output = String::new();
    let mut taken = 0;
    for line in lines {
        if window.max_lines == Some(taken) {
            end = WindowEnd::More;
            break;
        }
        let line = line.as_ref();
        if line.len() <= window.max_bytes - output.len() {
            output.push_str(line);
            taken += 1;
        } else if taken == 0 {
            let boundary = line.floor_char_boundary(window.max_bytes);
            output.push_str(&line[..boundary]);
            taken = 1;
            end = WindowEnd::LineTruncated;
            break;
        } else {
            end = WindowEnd::More;
            break;
        }
    }
    RenderedWindow { output, taken, end }
}

impl RenderedWindow {
    fn format(self, window: Window) -> String {
        let Self {
            mut output,
            taken,
            end,
        } = self;
        if end == WindowEnd::Eof {
            return output;
        }
        if !output.is_empty() && !output.ends_with('\n') {
            output.push('\n');
        }
        let first = window.first_line;
        let next = first + taken;
        let _ = match end {
            WindowEnd::LineTruncated => write!(
                output,
                "[line {first} truncated to its first {} bytes; read on with offset={next}]",
                window.max_bytes,
            ),
            WindowEnd::More => write!(
                output,
                "[showing lines {first}-{}; the file continues, read on with offset={next}]",
                next - 1,
            ),
            WindowEnd::Eof => unreachable!(),
        };
        output
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::RecoverableKind;
    use crate::pipeline::Root;
    use serde_json::json;

    #[tokio::test]
    async fn reads_existing_file() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("file.txt");
        let contents = "line one\nline two\n";
        std::fs::write(&path, contents).unwrap();

        let roots = vec![Root::rw(tmp.path())];
        let handler = ReadHandler;
        let args = json!({ "path": path.to_str().unwrap() });
        let out = handler
            .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
            .await
            .unwrap();
        assert_eq!(out, contents);
    }

    #[tokio::test]
    async fn missing_path_arg_returns_invalid_args() {
        let handler = ReadHandler;
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({}))
            .await
            .unwrap_err();
        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Read");
                assert!(message.contains("path"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = ReadHandler.schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["path", "offset", "limit"] {
            assert!(
                properties.contains_key(field),
                "properties missing {field}: {schema}"
            );
        }

        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("schema must expose a required array")
            .iter()
            .map(|v| v.as_str().expect("required entries are strings"))
            .collect();
        assert!(
            required.contains(&"path"),
            "`path` must be required: {required:?}"
        );
    }

    #[tokio::test]
    async fn nonexistent_file_returns_recoverable_not_found() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("does-not-exist.txt");
        let roots = vec![Root::rw(tmp.path())];
        let handler = ReadHandler;
        let args = json!({ "path": path.to_str().unwrap() });
        let err = handler
            .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
            .await
            .unwrap_err();
        match err {
            ToolError::Recoverable { name, kind, .. } => {
                assert_eq!(name, "Read");
                assert_eq!(kind, RecoverableKind::NotFound);
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn empty_roots_returns_denied() {
        let handler = ReadHandler;
        let args = json!({ "path": "/etc/passwd" });
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), args)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ToolError::Denied { .. }),
            "expected Denied when roots is empty, got {err:?}"
        );
    }

    #[tokio::test]
    async fn relative_path_reads_root_copy_not_cwd_copy() {
        // The test cwd (the crate dir) also contains a Cargo.toml.
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("Cargo.toml"), "root copy").unwrap();
        let roots = vec![Root::rw(tmp.path())];
        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "Cargo.toml" }),
            )
            .await
            .unwrap();
        assert_eq!(out, "root copy");
    }

    #[tokio::test]
    async fn invalid_utf8_is_decoded_lossily() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("bin.txt"), b"ok\xff\xfeend").unwrap();
        let roots = vec![Root::rw(tmp.path())];
        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "bin.txt" }),
            )
            .await
            .unwrap();
        assert_eq!(out, "ok\u{fffd}\u{fffd}end");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fifo_is_rejected_instead_of_hanging() {
        let tmp = tempfile::TempDir::new().unwrap();
        let fifo = tmp.path().join("pipe");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let roots = vec![Root::rw(tmp.path())];
        let call = ReadHandler.invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "pipe" }),
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), call)
            .await
            .expect("Read must not block on a FIFO")
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn reads_a_file_inside_a_later_root() {
        let first = tempfile::TempDir::new().unwrap();
        let second = tempfile::TempDir::new().unwrap();
        let path = second.path().join("doc.txt");
        std::fs::write(&path, "from second root").unwrap();
        let roots = vec![Root::rw(first.path()), Root::rw(second.path())];

        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap() }),
            )
            .await
            .unwrap();

        assert_eq!(out, "from second root");
    }

    #[tokio::test]
    async fn reads_a_file_inside_a_read_only_root() {
        let rw = tempfile::TempDir::new().unwrap();
        let ro = tempfile::TempDir::new().unwrap();
        let path = ro.path().join("doc.txt");
        std::fs::write(&path, "from ro root").unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];

        let out = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap() }),
            )
            .await
            .expect("an ro root is readable");

        assert_eq!(out, "from ro root");
    }

    mod paging {
        use super::*;

        const TEN_LINES: &str = "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n";

        fn numbered_lines(count: u32, prefix: &str) -> String {
            (1..=count).fold(String::new(), |mut out, i| {
                let _ = writeln!(out, "{prefix}{i}");
                out
            })
        }

        struct Fixture {
            _tmp: tempfile::TempDir,
            roots: Vec<Root>,
        }

        fn fixture(contents: &str) -> Fixture {
            let tmp = tempfile::TempDir::new().unwrap();
            std::fs::write(tmp.path().join("f.txt"), contents).unwrap();
            let roots = vec![Root::rw(tmp.path())];
            Fixture { _tmp: tmp, roots }
        }

        async fn read(
            fx: &Fixture,
            output_cap: Option<usize>,
            args: Value,
        ) -> Result<String, ToolError> {
            let mut args = args;
            args["path"] = json!("f.txt");
            let inv = ToolInvocation {
                output_cap,
                ..ToolInvocation::for_test_with_roots("call-1", &fx.roots)
            };
            ReadHandler.invoke(inv, args).await
        }

        /// Follow continuation markers from line 1, returning the pages.
        async fn read_all_pages(
            fx: &Fixture,
            output_cap: usize,
            limit: Option<u64>,
        ) -> Vec<String> {
            let marker = regex::Regex::new(r"\[.*read on with offset=(\d+)\]$").unwrap();
            let mut pages = Vec::new();
            let mut offset = 1;
            loop {
                let mut args = json!({ "offset": offset });
                if let Some(limit) = limit {
                    args["limit"] = json!(limit);
                }
                let out = read(fx, Some(output_cap), args).await.unwrap();
                let Some(caps) = marker.captures(&out) else {
                    pages.push(out);
                    return pages;
                };
                offset = caps[1].parse().unwrap();
                let marker_start = caps.get(0).unwrap().start();
                pages.push(out[..marker_start].to_string());
                assert!(pages.len() < 100, "paging did not terminate");
            }
        }

        #[tokio::test]
        async fn window_returns_requested_lines_and_names_next_offset() {
            let fx = fixture(TEN_LINES);
            let out = read(&fx, None, json!({ "offset": 3, "limit": 2 }))
                .await
                .unwrap();
            assert_eq!(
                out,
                "l3\nl4\n[showing lines 3-4; the file continues, read on with offset=5]"
            );
        }

        #[rstest::rstest]
        #[case::limit_ends_at_eof(json!({ "offset": 9, "limit": 2 }), "l9\nl10\n")]
        #[case::limit_past_eof(json!({ "offset": 9, "limit": 50 }), "l9\nl10\n")]
        #[case::offset_only(json!({ "offset": 10 }), "l10\n")]
        #[tokio::test]
        async fn window_reaching_eof_has_no_marker(#[case] args: Value, #[case] expected: &str) {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, args).await.unwrap(), expected);
        }

        #[tokio::test]
        async fn last_line_without_newline_is_returned() {
            let fx = fixture("a\nb");
            let out = read(&fx, None, json!({ "offset": 2 })).await.unwrap();
            assert_eq!(out, "b");
        }

        #[rstest::rstest]
        #[case::past_end(json!({ "offset": 12 }), "[offset 12 is past the end of the file, which has 10 lines]")]
        #[case::just_past_end(json!({ "offset": 11 }), "")]
        #[tokio::test]
        async fn offset_beyond_last_line(#[case] args: Value, #[case] expected: &str) {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, args).await.unwrap(), expected);
        }

        #[rstest::rstest]
        #[case::zero_offset(json!({ "offset": 0 }), "offset")]
        #[case::zero_limit(json!({ "limit": 0 }), "limit")]
        #[case::negative_offset(json!({ "offset": -1 }), "invalid value")]
        #[tokio::test]
        async fn invalid_window_is_rejected(#[case] args: Value, #[case] needle: &str) {
            let fx = fixture(TEN_LINES);
            match read(&fx, None, args).await.unwrap_err() {
                ToolError::InvalidArgs { message, .. } => {
                    assert!(message.contains(needle), "unexpected message: {message}");
                },
                other => panic!("expected InvalidArgs, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn output_cap_splits_at_line_boundaries_and_pages_rebuild_the_file() {
            let contents = numbered_lines(200, "line number ");
            let fx = fixture(&contents);
            let cap = MARKER_RESERVE_BYTES + 300;

            let pages = read_all_pages(&fx, cap, None).await;

            assert!(
                pages.len() > 5,
                "expected several pages, got {}",
                pages.len()
            );
            for page in &pages {
                assert!(page.len() <= 300, "page over budget: {} bytes", page.len());
                assert!(
                    page.ends_with('\n'),
                    "page must end on a line boundary: {page:?}"
                );
            }
            assert_eq!(pages.concat(), contents);
        }

        #[tokio::test]
        async fn limit_and_output_cap_together_rebuild_the_file() {
            let contents = numbered_lines(50, "");
            let fx = fixture(&contents);
            let pages = read_all_pages(&fx, MARKER_RESERVE_BYTES + 1000, Some(7)).await;
            assert_eq!(pages.len(), 8);
            assert_eq!(pages.concat(), contents);
        }

        #[tokio::test]
        async fn line_longer_than_budget_returns_its_head_and_skips_past_it() {
            let fx = fixture(&format!("{}\nnext\n", "x".repeat(50)));
            let cap = MARKER_RESERVE_BYTES + 10;

            let first = read(&fx, Some(cap), json!({})).await.unwrap();
            assert_eq!(
                first,
                "xxxxxxxxxx\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
            );
            let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
            assert_eq!(second, "next\n");
        }

        #[tokio::test]
        async fn line_overflowing_only_by_its_newline_does_not_skip_the_next_line() {
            let fx = fixture("0123456789\nnext\n");
            let cap = MARKER_RESERVE_BYTES + 10;

            let first = read(&fx, Some(cap), json!({})).await.unwrap();
            assert!(
                first.starts_with("0123456789\n[line 1 truncated"),
                "got {first:?}"
            );
            let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
            assert_eq!(second, "next\n");
        }

        #[tokio::test]
        async fn dropped_final_line_still_gets_a_marker() {
            let fx = fixture("short\na-much-longer-final-line\n");
            let out = read(&fx, Some(MARKER_RESERVE_BYTES + 10), json!({}))
                .await
                .unwrap();
            assert_eq!(
                out,
                "short\n[showing lines 1-1; the file continues, read on with offset=2]"
            );
        }

        #[tokio::test]
        async fn no_cap_and_no_window_returns_whole_file() {
            let fx = fixture(TEN_LINES);
            assert_eq!(read(&fx, None, json!({})).await.unwrap(), TEN_LINES);
        }
    }

    // File boundary regression tests
    #[cfg(unix)]
    #[rstest::rstest]
    #[case::dangling("missing")]
    #[case::cyclic("link")]
    #[tokio::test]
    async fn jailed_read_denies_static_symlinks(#[case] target: &str) {
        use crate::events::ToolDenialCode;
        use std::path::Path as LinkPath;

        let tmp = tempfile::TempDir::new().unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(target, &link).unwrap();
        let roots = [Root::ro(tmp.path())];

        let err = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "link" }),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::Symlink,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(std::fs::read_link(link).unwrap(), LinkPath::new(target));
    }

    #[tokio::test]
    async fn jailed_read_rejects_regular_file_as_directory() {
        use crate::events::ToolDenialCode;

        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("ordinary.txt"), "original").unwrap();
        let roots = [Root::ro(tmp.path())];

        let err = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "ordinary.txt/child.txt" }),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::InvalidPath,
                    ..
                }
            ),
            "got {err:?}"
        );
    }

    fn read_privacy_for(pattern: &str) -> crate::middleware::ResolvedMiddleware {
        let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
            "pii": {"recognizers": [{
                "id": "read_fixture",
                "kind": "regex",
                "pattern": pattern,
                "action": "redact"
            }]}
        }))
        .unwrap();
        config.resolve(None)
    }

    fn read_redactor_for(value: &str) -> crate::events::Redactor {
        crate::events::Redactor::new(&std::collections::BTreeMap::from([(
            "SYNTHETIC_VALUE".to_owned(),
            value.to_owned(),
        )]))
    }

    fn read_with_worker_trace(
        inv: ToolInvocation<'_>,
        args: Value,
    ) -> (Result<String, ToolError>, String) {
        use std::cell::RefCell;
        use std::io::{Read as _, Seek as _};
        use tracing::dispatcher::DefaultGuard;

        thread_local! {
            static WORKER_TRACE: RefCell<Option<DefaultGuard>> = const { RefCell::new(None) };
        }

        let mut trace = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(trace.try_clone().unwrap())
            .finish();
        let dispatch = tracing::Dispatch::new(subscriber);
        // Read and the jail both do filesystem work on Tokio's blocking threads.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .on_thread_start(move || {
                WORKER_TRACE.with(|guard| {
                    *guard.borrow_mut() = Some(tracing::dispatcher::set_default(&dispatch));
                });
            })
            .on_thread_stop(|| WORKER_TRACE.with(|guard| drop(guard.borrow_mut().take())))
            .build()
            .unwrap();
        let result = runtime.block_on(ReadHandler.invoke(inv, args));
        drop(runtime);

        trace.rewind().unwrap();
        let mut logs = String::new();
        trace.read_to_string(&mut logs).unwrap();
        (result, logs)
    }

    #[rstest::rstest]
    #[case::secret_only(false)]
    #[case::pii(true)]
    #[test]
    fn jailed_read_protects_directory_diagnostic_and_trace(#[case] pii: bool) {
        const PRIVATE_DIRECTORY: &str = "synthetic-private-directory";
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::create_dir(tmp.path().join(PRIVATE_DIRECTORY)).unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for("never-matches-the-fixture");
        let redactor = read_redactor_for(PRIVATE_DIRECTORY);
        let mut inv = ToolInvocation::for_test_with_roots("call-1", &roots);
        inv.middleware = pii.then_some(&middleware);
        inv.redactor = (!pii).then_some(&redactor);

        let (result, logs) = read_with_worker_trace(inv, json!({ "path": PRIVATE_DIRECTORY }));
        let err = result.unwrap_err();

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::InvalidData,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert!(logs.contains("read target is a directory"), "got {logs:?}");
        assert!(!logs.contains(PRIVATE_DIRECTORY));
        assert!(!err.to_string().contains(PRIVATE_DIRECTORY));
    }

    #[rstest::rstest]
    #[case::unprotected(None)]
    #[case::secret_only(Some(false))]
    #[case::pii(Some(true))]
    #[test]
    fn jailed_read_offset_past_eof_traces_with_path_protection(#[case] pii: Option<bool>) {
        const FILE_NAME: &str = "synthetic-private-filename";
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join(FILE_NAME), "ordinary\n").unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for("never-matches-the-fixture");
        let redactor = read_redactor_for("another-synthetic-value");
        let inv = ToolInvocation {
            middleware: (pii == Some(true)).then_some(&middleware),
            redactor: (pii == Some(false)).then_some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let (result, logs) = read_with_worker_trace(inv, json!({ "path": FILE_NAME, "offset": 3 }));

        assert_eq!(
            result.unwrap(),
            "[offset 3 is past the end of the file, which has 1 lines]"
        );
        let offset_event = logs
            .lines()
            .find(|line| line.contains("offset past end of file"))
            .expect("missing worker event for offset past EOF");
        if pii.is_none() {
            assert!(offset_event.contains(FILE_NAME), "got {offset_event:?}");
        } else {
            assert!(!logs.contains(FILE_NAME), "got {logs:?}");
        }
    }

    #[cfg(unix)]
    #[rstest::rstest]
    #[case::secret_only(false)]
    #[case::pii(true)]
    #[tokio::test]
    async fn jailed_read_checks_protected_canonical_filename(#[case] pii: bool) {
        const PRIVATE_NAME: &str = "synthetic-private-filename";
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join(PRIVATE_NAME), "ordinary text").unwrap();
        std::os::unix::fs::symlink(PRIVATE_NAME, tmp.path().join("ordinary.txt")).unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(PRIVATE_NAME);
        let redactor = read_redactor_for(PRIVATE_NAME);
        let inv = ToolInvocation {
            middleware: pii.then_some(&middleware),
            redactor: (!pii).then_some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let err = ReadHandler
            .invoke(inv, json!({ "path": "ordinary.txt" }))
            .await
            .expect_err("protected canonical identity must be refused");

        assert!(
            matches!(err, ToolError::PrivacyBlocked { .. }),
            "got {err:?}"
        );
        assert!(!err.to_string().contains(PRIVATE_NAME));
    }

    #[rstest::rstest]
    #[case::secret_only(false)]
    #[case::pii(true)]
    #[tokio::test]
    async fn jailed_read_protects_complete_line_before_truncating(#[case] pii: bool) {
        const PROTECTED: &str = "synthetic-private-content";
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            format!(
                "safe:{PROTECTED}{suffix}\nsafe:{benign}{suffix}\nnext\n",
                benign = "b".repeat(PROTECTED.len()),
                suffix = "x".repeat(30),
            ),
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(PROTECTED);
        let redactor = read_redactor_for(PROTECTED);
        let cap = MARKER_RESERVE_BYTES + 15;
        let inv = ToolInvocation {
            middleware: pii.then_some(&middleware),
            redactor: (!pii).then_some(&redactor),
            output_cap: Some(cap),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let out = ReadHandler
            .invoke(inv.clone(), json!({ "path": "ordinary.txt", "limit": 1 }))
            .await
            .unwrap();
        let expected_line = if pii {
            "safe:[REDACTED:"
        } else {
            "safe:***xxxxxxx"
        };
        assert_eq!(
            out,
            format!(
                "{expected_line}\n[line 1 truncated to its first 15 bytes; read on with offset=2]"
            )
        );
        assert!(out.len() <= cap);

        let benign = ReadHandler
            .invoke(
                inv.clone(),
                json!({ "path": "ordinary.txt", "offset": 2, "limit": 1 }),
            )
            .await
            .unwrap();
        assert_eq!(benign.lines().next(), Some("safe:bbbbbbbbbb"));
        assert!(benign.contains("offset=3"), "got {benign:?}");
        assert!(benign.len() <= cap);

        let next = ReadHandler
            .invoke(
                inv,
                json!({ "path": "ordinary.txt", "offset": 3, "limit": 1 }),
            )
            .await
            .unwrap();
        assert_eq!(next, "next\n");
    }

    // U12 contiguous protection tests begin.
    #[tokio::test]
    async fn jailed_read_does_not_return_unscanned_oversized_line_prefix() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("ordinary.txt");
        let mut file = std::fs::File::create(path).unwrap();
        std::io::Write::write_all(&mut file, b"private-start").unwrap();
        file.set_len(MAX_FILE_BYTES).unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(tmp.path().join("ordinary.txt"))
            .unwrap();
        std::io::Write::write_all(&mut file, b"private-end\nnext\n").unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for("private-start.*private-end");
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            output_cap: Some(MARKER_RESERVE_BYTES + 20),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        for offset in [1, 2] {
            let result = ReadHandler
                .invoke(
                    inv.clone(),
                    json!({ "path": "ordinary.txt", "offset": offset, "limit": 1 }),
                )
                .await;
            match result {
                Ok(page) => {
                    assert_eq!(
                        page,
                        format!(
                            "[line {offset} exceeded the protection scan limit and was omitted; read on with offset={}]",
                            offset + 1
                        )
                    );
                },
                Err(ToolError::PrivacyBlocked { .. }) => {},
                Err(other) => panic!("expected an omitted page or privacy block, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn jailed_read_truncation_preserves_utf8_boundary() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("ordinary.txt"), "abéc\nnext\n").unwrap();
        let roots = [Root::ro(tmp.path())];
        let inv = ToolInvocation {
            output_cap: Some(MARKER_RESERVE_BYTES + 3),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let out = ReadHandler
            .invoke(inv, json!({ "path": "ordinary.txt" }))
            .await
            .unwrap();

        assert_eq!(out.lines().next(), Some("ab"));
        assert!(out.contains("offset=2"));
    }

    #[tokio::test]
    async fn jailed_read_range_preserves_lossy_decoding_and_continuation() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            b"first\nvalid\xffbytes\nthird\n",
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);

        let out = ReadHandler
            .invoke(
                inv,
                json!({ "path": "ordinary.txt", "offset": 2, "limit": 1 }),
            )
            .await
            .unwrap();

        assert_eq!(
            out,
            "valid\u{fffd}bytes\n[showing lines 2-2; the file continues, read on with offset=3]"
        );
    }

    #[tokio::test]
    async fn jailed_read_directory_stays_recoverable_without_protection() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::create_dir(tmp.path().join("ordinary-directory")).unwrap();
        let roots = [Root::ro(tmp.path())];

        let err = ReadHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "ordinary-directory" }),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::InvalidData,
                    ..
                }
            ),
            "got {err:?}"
        );
    }
    // End file boundary regression tests

    #[rstest::rstest]
    #[case::line_limit(json!({ "path": "ordinary.txt", "limit": 2 }), None, false)]
    #[case::next_page(json!({ "path": "ordinary.txt", "offset": 3, "limit": 1 }), None, true)]
    #[case::byte_cap(json!({ "path": "ordinary.txt" }), Some(MARKER_RESERVE_BYTES + 37), false)]
    #[tokio::test]
    async fn protected_read_scans_across_page_boundaries(
        #[case] args: Value,
        #[case] output_cap: Option<usize>,
        #[case] continued: bool,
        #[values(false, true)] pii: bool,
    ) {
        const FIRST: &str = "badge";
        const SECOND: &str = "label";
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("ordinary.txt");
        let pattern = format!("{FIRST}\n{SECOND}");
        std::fs::write(
            &path,
            format!("before\npublic:{pattern} with ordinary text\nnext\n"),
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(&pattern);
        // Short fragments are matched together by the registered credential.
        let redactor = read_redactor_for(&pattern);
        assert_eq!(redactor.redact(FIRST), FIRST);
        assert_eq!(redactor.redact(SECOND), SECOND);
        assert_eq!(redactor.redact(&pattern), "***");
        let inv = ToolInvocation {
            middleware: pii.then_some(&middleware),
            redactor: (!pii).then_some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let page = ReadHandler
            .invoke(
                ToolInvocation {
                    output_cap,
                    ..inv.clone()
                },
                args,
            )
            .await
            .expect("the complete fixture can be protected before paging");
        let replacement = if pii { "[REDACTED:REGEX]" } else { "***" };
        let (sanitized, omitted, continuation) = if continued {
            (
                " with ordinary text".to_owned(),
                "[protected line omitted]",
                "[showing lines 3-3; the file continues, read on with offset=4]",
            )
        } else {
            (
                format!("before\npublic:{replacement}"),
                "before\n[protected line omitted]",
                "[showing lines 1-2; the file continues, read on with offset=3]",
            )
        };
        let (body, marker) = page
            .rsplit_once('\n')
            .expect("a page and a continuation marker");
        assert_eq!(marker, continuation);
        assert!(body == sanitized || body == omitted, "got {page:?}");
        if let Some(cap) = output_cap {
            assert!(page.len() <= cap, "got {page:?}");
        }

        let control = ReadHandler
            .invoke(inv, json!({ "path": "ordinary.txt", "offset": 4 }))
            .await
            .unwrap();
        assert_eq!(control, "next\n");
    }

    #[tokio::test]
    async fn protected_read_omits_text_when_continuation_exceeds_scan_bound() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("ordinary.txt");
        let mut file = std::fs::File::create(&path).unwrap();
        std::io::Write::write_all(&mut file, b"badge\n").unwrap();
        file.set_len(MAX_FILE_BYTES + 1).unwrap();
        drop(file);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        std::io::Write::write_all(&mut file, b"label\n").unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(r"(?s)badge\n.*label");
        let output_cap = MARKER_RESERVE_BYTES + 24;
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            output_cap: Some(output_cap),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        match ReadHandler
            .invoke(inv, json!({ "path": "ordinary.txt", "limit": 1 }))
            .await
        {
            Ok(page) => {
                assert_eq!(
                    page,
                    "[line 1 exceeded the protection scan limit and was omitted; read on with offset=2]"
                );
                assert!(page.len() <= output_cap);
            },
            Err(ToolError::PrivacyBlocked { .. }) => {},
            Err(other) => panic!("expected a protected page or privacy block, got {other:?}"),
        }
    }
    // U12 contiguous protection tests end.
    // U12 protected Read repair tests begin.

    async fn u12_protected_read_page(
        invocation: ToolInvocation<'_>,
        offset: u64,
        limit: u64,
    ) -> Result<String, ToolError> {
        ReadHandler
            .invoke(
                invocation,
                json!({ "path": "ordinary.txt", "offset": offset, "limit": limit }),
            )
            .await
    }

    // U12 protected Read repair candidate-only tests begin.
    #[tokio::test]
    async fn u12_protected_read_combines_line_and_contiguous_recognizers() {
        let contents = concat!(
            "preface\nactivity-label\n",
            "sample entry for the fixture inventory\nrecord-label\n",
            "reference-card\nafterword\nreference-card\nappendix\n",
        );
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("ordinary.txt"), contents).unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(
            r"^activity-label|sample entry for the fixture inventory\nrecord-label|reference-card",
        );
        let (decision, _) = privacy::evaluate_read_text(contents, &middleware, None);
        assert_eq!(decision.disposition, Disposition::Redacted);
        assert_eq!(
            decision.rules,
            [privacy::RuleCount {
                rule_id: "read_fixture".to_owned(),
                entity: privacy::EntityType::Regex,
                count: 4,
            }]
        );

        let inv = ToolInvocation {
            middleware: Some(&middleware),
            output_cap: Some(MARKER_RESERVE_BYTES + "[protected line omitted]\n".len()),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };
        let line_page = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
        assert_eq!(
            line_page,
            "[REDACTED:REGEX]\n[showing lines 2-2; the file continues, read on with offset=3]"
        );
        let contiguous_page = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
        let (body, marker) = contiguous_page.rsplit_once('\n').unwrap();
        assert!(matches!(
            body,
            "[REDACTED:REGEX]" | "[protected line omitted]"
        ));
        assert_eq!(
            marker,
            "[showing lines 3-3; the file continues, read on with offset=4]"
        );
        let shared_page = u12_protected_read_page(inv.clone(), 5, 1).await.unwrap();
        assert_eq!(
            shared_page,
            "[REDACTED:REGEX]\n[showing lines 5-5; the file continues, read on with offset=6]"
        );
        let repeated_page = u12_protected_read_page(inv, 7, 1).await.unwrap();
        assert_eq!(
            repeated_page,
            "[REDACTED:REGEX]\n[showing lines 7-7; the file continues, read on with offset=8]"
        );
    }

    #[test]
    fn u12_protected_read_rejects_unsupported_credential_context() {
        let unsupported = usize::try_from(MAX_FILE_BYTES).unwrap() * 2 + 1;
        let err = credential_context(unsupported).unwrap_err();
        let ToolError::PrivacyBlocked { decision } = err else {
            panic!("expected a typed protection limit, got {err:?}");
        };
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Limit)
        );
        assert!(credential_context("synthetic-label".len()).is_ok());
    }
    // U12 protected Read repair candidate-only tests end.

    #[tokio::test]
    async fn u12_protected_read_preserves_configured_block_rule() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            "preface\ncatalog-label\nafterword\n",
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
            "pii": {"recognizers": [{
                "id": "catalog_rule",
                "kind": "regex",
                "pattern": "catalog-label",
                "action": "block"
            }]}
        }))
        .unwrap();
        let middleware = config.resolve(None);
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let err = u12_protected_read_page(inv, 2, 1).await.unwrap_err();
        let ToolError::PrivacyBlocked { decision } = err else {
            panic!("expected configured rule to block Read, got {err:?}");
        };
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Rule)
        );
        assert_eq!(
            decision.rules,
            [privacy::RuleCount {
                rule_id: "catalog_rule".to_owned(),
                entity: privacy::EntityType::Regex,
                count: 1,
            }]
        );
    }

    #[tokio::test]
    async fn u12_protected_read_keeps_separately_paged_and_joined_source_lines() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            concat!(
                "first\nstamp-top\nstamp-bottom\nlabel index\n",
                "étiquette catalogue\nbadge-top\nbadge-bottom\nlast\n",
            ),
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(r"stamp-top\nstamp-bottom|badge-top\nbadge-bottom");
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let first = u12_protected_read_page(inv.clone(), 4, 1).await.unwrap();
        assert_eq!(
            first,
            "label index\n[showing lines 4-4; the file continues, read on with offset=5]"
        );
        let second = u12_protected_read_page(inv.clone(), 5, 1).await.unwrap();
        assert_eq!(
            second,
            "étiquette catalogue\n[showing lines 5-5; the file continues, read on with offset=6]"
        );
        let joined = u12_protected_read_page(inv.clone(), 4, 2).await.unwrap();
        assert_eq!(
            joined,
            "label index\nétiquette catalogue\n[showing lines 4-5; the file continues, read on with offset=6]"
        );
        for offset in [2, 6] {
            let affected = u12_protected_read_page(inv.clone(), offset, 1)
                .await
                .unwrap();
            let (body, _) = affected.rsplit_once('\n').unwrap();
            assert!(matches!(
                body,
                "[REDACTED:REGEX]" | "[protected line omitted]"
            ));
        }
    }

    #[tokio::test]
    async fn u12_protected_read_composes_disjoint_policies_and_retains_safe_pages() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            "north gate\ntag:ticket-label\nmiddle note\nlabel:token-sample\nsouth gate\n",
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for("ticket-label");
        let redactor = read_redactor_for("token-sample");
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            redactor: Some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let middle = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
        assert_eq!(
            middle,
            "middle note\n[showing lines 3-3; the file continues, read on with offset=4]"
        );
        let joined = u12_protected_read_page(inv, 1, 5).await.unwrap();
        assert_eq!(
            joined,
            "north gate\ntag:[REDACTED:REGEX]\nmiddle note\nlabel:***\nsouth gate\n"
        );
    }

    #[tokio::test]
    async fn u12_protected_read_retains_controls_around_overlapping_policies() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            "west gate\nleft-section shared-section right-section\neast gate\n",
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for("left-section shared-section");
        let redactor = read_redactor_for("shared-section right-section");
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            redactor: Some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let before = u12_protected_read_page(inv.clone(), 1, 1).await.unwrap();
        assert_eq!(
            before,
            "west gate\n[showing lines 1-1; the file continues, read on with offset=2]"
        );
        let after = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
        assert_eq!(after, "east gate\n");
        let overlap = u12_protected_read_page(inv, 2, 1).await.unwrap();
        let (body, marker) = overlap.rsplit_once('\n').unwrap();
        assert!(matches!(
            body,
            "[REDACTED:REGEX]" | "***" | "[protected line omitted]"
        ));
        assert_eq!(
            marker,
            "[showing lines 2-2; the file continues, read on with offset=3]"
        );
    }

    #[rstest::rstest]
    #[case::short(false)]
    #[case::large(true)]
    #[tokio::test]
    async fn u12_protected_read_pages_ordinary_credential_only_files(#[case] large: bool) {
        use std::io::Write as _;

        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("ordinary.txt");
        let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
        file.write_all("abcdefghijklmnXé\ndéjà\n".as_bytes())
            .unwrap();
        let filler_lines = if large {
            let filler = format!("{}\n", "a".repeat(8191));
            let lines = MAX_FILE_BYTES / u64::try_from(filler.len()).unwrap() + 1;
            for _ in 0..lines {
                file.write_all(filler.as_bytes()).unwrap();
            }
            lines
        } else {
            0
        };
        file.write_all("最後\n".as_bytes()).unwrap();
        drop(file.into_inner().unwrap());
        if large {
            assert!(std::fs::metadata(&path).unwrap().len() > MAX_FILE_BYTES);
        }

        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for("sample-label-unused");
        let cap = MARKER_RESERVE_BYTES + 16;
        let inv = ToolInvocation {
            output_cap: Some(cap),
            redactor: Some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let first = u12_protected_read_page(inv.clone(), 1, 1).await.unwrap();
        assert_eq!(
            first,
            "abcdefghijklmnX\n[line 1 truncated to its first 16 bytes; read on with offset=2]"
        );
        assert!(first.len() <= cap);
        let second = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
        assert_eq!(
            second,
            "déjà\n[showing lines 2-2; the file continues, read on with offset=3]"
        );
        let last = u12_protected_read_page(inv, filler_lines + 3, 1)
            .await
            .unwrap();
        assert_eq!(last, "最後\n");
    }

    #[tokio::test]
    async fn u12_protected_read_refuses_unavailable_configured_context() {
        let tmp = tempfile::TempDir::new().unwrap();
        let line = "sample heading\n";
        let contents = line.repeat(privacy::MAX_PAYLOAD_BYTES / line.len() + 1);
        std::fs::write(tmp.path().join("ordinary.txt"), contents).unwrap();
        let roots = [Root::ro(tmp.path())];
        let middleware = read_privacy_for(r"sample heading(?s:.*)end-of-handbook");
        let inv = ToolInvocation {
            middleware: Some(&middleware),
            output_cap: Some(MARKER_RESERVE_BYTES + 24),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let err = u12_protected_read_page(inv, 1, 1).await.unwrap_err();
        let ToolError::PrivacyBlocked { decision } = err else {
            panic!("expected a typed protection limit, got {err:?}");
        };
        assert_eq!(
            decision.disposition,
            Disposition::Blocked(BlockReason::Limit)
        );
        assert!(decision.rules.is_empty());
    }
    // U12 protected Read repair tests end.

    // U12 review-0079 credential paging tests begin.
    #[rstest::rstest]
    #[case::eof("")]
    #[case::continuation("\nnext\n")]
    #[tokio::test]
    async fn review_0079_credential_page_keeps_the_safe_suffix(#[case] following: &str) {
        let tmp = tempfile::TempDir::new().unwrap();
        let label = "fixture-registration-label";
        let source = format!("before\n{} inventory café{following}", [label; 5].join(" "));
        std::fs::write(tmp.path().join("ordinary.txt"), source).unwrap();
        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for(label);
        let inv = ToolInvocation {
            redactor: Some(&redactor),
            output_cap: Some(MARKER_RESERVE_BYTES + "*** *** *** *** *** inventory café\n".len()),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let out = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
        if following.is_empty() {
            assert_eq!(out, "*** *** *** *** *** inventory café");
        } else {
            assert_eq!(
                out,
                "*** *** *** *** *** inventory café\n[showing lines 2-2; the file continues, read on with offset=3]"
            );
            assert_eq!(u12_protected_read_page(inv, 3, 1).await.unwrap(), "next\n");
        }
    }

    #[tokio::test]
    async fn review_0079_credential_page_only_truncates_rendered_overflow() {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join("ordinary.txt"),
            "tag fixture-registration-label catalog\nnext\n",
        )
        .unwrap();
        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for("fixture-registration-label");
        let inv = ToolInvocation {
            redactor: Some(&redactor),
            output_cap: Some(MARKER_RESERVE_BYTES + 10),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        assert_eq!(
            u12_protected_read_page(inv.clone(), 1, 1).await.unwrap(),
            "tag *** ca\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
        );
        let plain = ToolInvocation {
            redactor: None,
            ..inv
        };
        assert_eq!(
            u12_protected_read_page(plain.clone(), 1, 1).await.unwrap(),
            "tag fixtur\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
        );
        assert_eq!(
            u12_protected_read_page(plain, 2, 1).await.unwrap(),
            "next\n"
        );
    }

    #[tokio::test]
    async fn review_0079_credential_page_blocks_an_unsettled_line_at_the_scan_limit() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("ordinary.txt");
        std::fs::write(&path, vec![b'a'; byte_budget(None) + 1]).unwrap();
        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for("aaaa");
        let inv = ToolInvocation {
            redactor: Some(&redactor),
            output_cap: Some(MARKER_RESERVE_BYTES + 8),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let result = u12_protected_read_page(inv, 1, 1).await;
        assert_review_0079_protection_limit(&result);
    }

    #[rstest::rstest]
    #[case::settled_prefix(
        "ready\n",
        "[showing lines 1-1; the file continues, read on with offset=2]"
    )]
    #[case::truncated_first("", "[line 1 truncated to its first 8 bytes; read on with offset=2]")]
    #[tokio::test]
    async fn credential_page_returns_settled_text_at_scan_limit(
        #[case] header: &str,
        #[case] marker: &str,
    ) {
        let tmp = tempfile::TempDir::new().unwrap();
        let mut source = Vec::from(header);
        source.resize(byte_budget(None) + 1, b'z');
        std::fs::write(tmp.path().join("ordinary.txt"), source).unwrap();
        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for("fixture-label");
        let inv = ToolInvocation {
            redactor: Some(&redactor),
            output_cap: Some(MARKER_RESERVE_BYTES + 8),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let result = ReadHandler
            .invoke(inv, json!({ "path": "ordinary.txt" }))
            .await
            .unwrap();
        let body = if header.is_empty() {
            "zzzzzzzz\n"
        } else {
            header
        };
        assert_eq!(result, format!("{body}{marker}"));
    }

    #[tokio::test]
    async fn credential_page_continues_at_default_scan_limit() {
        let tmp = tempfile::TempDir::new().unwrap();
        let line = "ordinary\n";
        let lines = byte_budget(None) / line.len();
        std::fs::write(tmp.path().join("ordinary.txt"), line.repeat(lines + 1)).unwrap();
        let roots = [Root::ro(tmp.path())];
        let redactor = read_redactor_for("fixture-label");
        let inv = ToolInvocation {
            redactor: Some(&redactor),
            ..ToolInvocation::for_test_with_roots("call-1", &roots)
        };

        let result = ReadHandler
            .invoke(inv.clone(), json!({ "path": "ordinary.txt" }))
            .await
            .unwrap();
        let next = u64::try_from(lines + 1).unwrap();
        let marker =
            format!("[showing lines 1-{lines}; the file continues, read on with offset={next}]");
        assert!(result.ends_with(&marker));
        assert_eq!(result.lines().count(), lines + 1);
        assert_eq!(u12_protected_read_page(inv, next, 1).await.unwrap(), line);
    }

    fn assert_review_0079_protection_limit(result: &Result<String, ToolError>) {
        assert!(
            matches!(
                result,
                Err(ToolError::PrivacyBlocked {
                    decision: Decision {
                        disposition: Disposition::Blocked(BlockReason::Limit),
                        ..
                    }
                })
            ),
            "expected a typed protection limit, got {result:?}"
        );
    }

    fn render_review_0079_credential_page(page: &CredentialPage) -> Result<String, ToolError> {
        let window = Window {
            first_line: 3,
            max_lines: Some(1),
            max_bytes: 80,
        };
        crate::events::Redactor::default()
            .with_snapshot(|secrets| render_credentials(page, window, secrets))
    }

    #[rstest::rstest]
    #[case::valid("aé界z".as_bytes(), 1..6, "é界")]
    #[case::lossy(b"a\xff\xc3\xa9\xf0\x9f!", 1..6, "\u{fffd}é\u{fffd}")]
    fn review_0079_credential_page_decodes_complete_units(
        #[case] bytes: &[u8],
        #[case] selected: Range<usize>,
        #[case] expected: &str,
    ) {
        let page = CredentialPage {
            bytes: bytes.to_vec(),
            selected,
            start_of_file: true,
            end_of_file: true,
            end: WindowEnd::Eof,
        };
        assert_eq!(render_review_0079_credential_page(&page).unwrap(), expected);
    }

    #[rstest::rstest]
    #[case::split_scalar_at_start("aéwxyz".as_bytes(), 2..3)]
    #[case::split_scalar_at_end("abcézwx".as_bytes(), 0..4)]
    #[case::split_malformed_unit(b"a\xf0\x9fxyz", 2..3)]
    fn review_0079_credential_page_rejects_split_decoded_units(
        #[case] bytes: &[u8],
        #[case] selected: Range<usize>,
    ) {
        let page = CredentialPage {
            bytes: bytes.to_vec(),
            selected,
            start_of_file: true,
            end_of_file: true,
            end: WindowEnd::Eof,
        };
        assert_review_0079_protection_limit(&render_review_0079_credential_page(&page));
    }

    #[test]
    fn review_0079_credential_page_handles_empty_eof() {
        let page = CredentialPage {
            bytes: b"before\n".to_vec(),
            selected: 7..7,
            start_of_file: true,
            end_of_file: true,
            end: WindowEnd::Eof,
        };
        assert_eq!(render_review_0079_credential_page(&page).unwrap(), "");
    }

    #[test]
    fn review_0079_credential_page_rejects_empty_continuation() {
        let page = CredentialPage {
            bytes: b"next\n".to_vec(),
            selected: 0..0,
            start_of_file: true,
            end_of_file: false,
            end: WindowEnd::More,
        };
        assert_review_0079_protection_limit(&render_review_0079_credential_page(&page));
    }

    #[test]
    fn review_0079_credential_page_keeps_a_progressing_continuation() {
        let page = CredentialPage {
            bytes: "café\nnext\n".as_bytes().to_vec(),
            selected: 0..6,
            start_of_file: true,
            end_of_file: false,
            end: WindowEnd::More,
        };
        assert_eq!(
            render_review_0079_credential_page(&page).unwrap(),
            "café\n[showing lines 3-3; the file continues, read on with offset=4]"
        );
    }
    // U12 review-0079 credential paging tests end.
}
