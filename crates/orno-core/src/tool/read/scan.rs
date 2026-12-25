//! Blocking file reading, window scanning, and credential-context probing for `Read`.

use std::io::{BufRead as _, BufReader, Read as _};
use std::path::Path;

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::events::redactor::RedactionSnapshot;
use crate::middleware::privacy::{self, BlockReason};

use super::super::fs_util::open_nofollow;
use super::super::path_guard::denied;
use super::render::render_credential_window;
use super::{CredentialPage, ReadPage, Scan, Window, WindowEnd, byte_budget, protection_error};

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

pub(super) fn read_window(path: &Path, window: Window, scan: Scan) -> Result<ReadPage, ToolError> {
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
    tracing::event!(
        target: "orno_core::tool::read",
        tracing::Level::DEBUG,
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
