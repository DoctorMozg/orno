//! Privacy-aware line redaction, window selection, and continuation formatting for `Read`.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::fmt::Write as _;
use std::ops::Range;

use crate::error::ToolError;
use crate::events::redactor::RedactionSnapshot;
use crate::middleware::privacy::{self, BlockReason, Disposition, ReadSpan};

use super::super::ToolInvocation;
use super::{
    CredentialPage, MARKER_RESERVE_BYTES, ReadPage, Window, WindowEnd, credential_context,
    protection_error,
};

pub(super) fn render(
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

pub(super) fn render_credentials(
    page: &CredentialPage,
    window: Window,
    secrets: &RedactionSnapshot<'_>,
) -> Result<String, ToolError> {
    Ok(render_credential_window(page, window, secrets)?.format(window))
}

pub(super) fn render_credential_window(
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

pub(super) struct RenderedWindow {
    pub(super) output: String,
    pub(super) taken: u64,
    pub(super) end: WindowEnd,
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
