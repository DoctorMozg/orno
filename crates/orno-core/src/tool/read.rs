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
mod tests;
