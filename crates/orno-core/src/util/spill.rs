//! Pieces shared by the agent loop's tool-output spill and the `Bash` stream
//! files: private file creation, filesystem-safe names, a redacting tee for
//! a child's pipe, and head-plus-tail excerpts.

use std::borrow::Cow;
use std::path::{Path, PathBuf};

use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tracing::{debug, warn};

use super::child_guard::utf8_safe_len;
use crate::events::{Redactor, truncate_excerpt};

/// Longest path component taken from a model- or script-supplied id.
const MAX_COMPONENT_BYTES: usize = 96;

/// Attempts at a free name before giving up on a file.
const MAX_NAME_ATTEMPTS: u32 = 1000;

/// Marker for a cut whose size is not worth spelling out.
const ELLIPSIS: &str = "…";

/// A name safe to use as one path component: no separators, no leading dot,
/// bounded length. Call ids and node ids come from outside the process.
pub(crate) fn safe_component(raw: &str) -> String {
    let mut out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '#' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    out.truncate(out.floor_char_boundary(MAX_COMPONENT_BYTES));
    let dots = out.chars().take_while(|c| *c == '.').count();
    out.replace_range(..dots, &"_".repeat(dots));
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// Create `<dir>/<name>` as a new file readable by the owner only. `create_new`
/// refuses an existing path, a planted symlink included.
pub(crate) async fn create_private(dir: &Path, name: &str) -> std::io::Result<(File, PathBuf)> {
    let path = dir.join(name);
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let file = options.open(&path).await?;
    Ok((file, path))
}

/// Like [`create_private`] for `<stem>.<ext>`, trying `<stem>-2.<ext>` and so
/// on when the name is taken (a provider may reuse a call id across turns).
/// Returns the stem that was free.
pub(crate) async fn create_unique(
    dir: &Path,
    stem: &str,
    ext: &str,
) -> std::io::Result<(File, PathBuf, String)> {
    for attempt in 1..=MAX_NAME_ATTEMPTS {
        let candidate = if attempt == 1 {
            stem.to_owned()
        } else {
            format!("{stem}-{attempt}")
        };
        match create_private(dir, &format!("{candidate}.{ext}")).await {
            Ok((file, path)) => return Ok((file, path, candidate)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {},
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        format!("no free name for `{stem}.{ext}` in {}", dir.display()),
    ))
}

/// A string held as a prefix and a suffix, with `hidden` source bytes
/// known to sit between them.
#[derive(Clone, Copy)]
pub(crate) struct Parts<'a> {
    pub head: &'a str,
    pub tail: &'a str,
    pub hidden: usize,
}

/// How [`head_tail`] cuts: to `budget` bytes, the head getting `head_pct`
/// percent of the room first (what the tail leaves unused goes back to the
/// head). With `counted` the marker names the bytes dropped when it fits,
/// otherwise it is a bare `…`.
#[derive(Clone, Copy)]
pub(crate) struct Fit {
    pub budget: usize,
    pub head_pct: usize,
    pub counted: bool,
}

/// Fit the parts, an elision marker between them, into `fit.budget` bytes.
pub(crate) fn head_tail(parts: Parts<'_>, fit: Fit) -> String {
    let Parts { head, tail, hidden } = parts;
    let Fit {
        budget,
        head_pct,
        counted,
    } = fit;
    let total = head.len() + hidden + tail.len();
    if hidden == 0 && head.len() + tail.len() <= budget {
        return format!("{head}{tail}");
    }
    let counted_marker = |omitted: usize| format!("\n[… {omitted} bytes omitted …]\n");
    let marker_len = if counted {
        counted_marker(total).len()
    } else {
        ELLIPSIS.len()
    };
    let use_counted = counted && budget >= marker_len + 2 * ELLIPSIS.len();
    let marker_len = if use_counted {
        marker_len
    } else {
        ELLIPSIS.len()
    };
    let Some(room) = budget.checked_sub(marker_len) else {
        return truncate_excerpt(head, budget);
    };

    let mut head_take = head.len().min(room * head_pct / 100);
    let tail_take = tail.len().min(room - head_take);
    head_take = head.len().min(room - tail_take);
    let head_end = head.floor_char_boundary(head_take);
    let mut tail_start = tail.len() - tail_take;
    while !tail.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    let omitted = total - head_end - (tail.len() - tail_start);
    let marker = if use_counted {
        counted_marker(omitted)
    } else {
        ELLIPSIS.to_owned()
    };
    format!("{}{marker}{}", &head[..head_end], &tail[tail_start..])
}

/// [`head_tail`] over one string held whole.
pub(crate) fn head_tail_of(text: &str, fit: Fit) -> String {
    let budget = fit.budget;
    if text.len() <= budget {
        return text.to_owned();
    }
    if text.len() >= budget.saturating_mul(2) {
        let head = &text[..text.floor_char_boundary(budget)];
        let mut start = text.len() - budget;
        while !text.is_char_boundary(start) {
            start += 1;
        }
        let tail = &text[start..];
        let hidden = text.len() - head.len() - tail.len();
        return head_tail(Parts { head, tail, hidden }, fit);
    }
    let mid = text.floor_char_boundary(text.len() / 2);
    let parts = Parts {
        head: &text[..mid],
        tail: &text[mid..],
        hidden: 0,
    };
    head_tail(parts, fit)
}

/// What a finished [`StreamTee`] left on disk.
#[derive(Debug, Clone)]
pub(crate) struct SpilledStream {
    pub path: PathBuf,
    /// Bytes of the stream the file holds, before redaction.
    pub saved: u64,
    /// Bytes past the file cap, not saved.
    pub dropped: u64,
}

/// Copies one pipe into a private file while the reader captures it in
/// memory. Secrets are redacted on the way, so the file holds what the model
/// may see. A write failure ends the copy and the file is removed, as the
/// command must not fail over a missing excerpt aid.
pub(crate) struct StreamTee {
    writer: BufWriter<File>,
    path: PathBuf,
    cap: u64,
    saved: u64,
    dropped: u64,
    redactor: Option<Redactor>,
    /// Unredacted tail held back so a secret split across chunks is matched whole.
    carry: Vec<u8>,
    failed: bool,
}

impl StreamTee {
    pub(crate) fn new(file: File, path: PathBuf, cap: u64, redactor: Option<&Redactor>) -> Self {
        Self {
            writer: BufWriter::new(file),
            path,
            cap,
            saved: 0,
            dropped: 0,
            redactor: redactor.filter(|r| !r.is_noop()).map(Redactor::snapshot),
            carry: Vec::new(),
            failed: false,
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) async fn write(&mut self, chunk: &[u8]) {
        if self.failed {
            return;
        }
        let room = usize::try_from(self.cap - self.saved).unwrap_or(usize::MAX);
        let take = room.min(chunk.len());
        self.dropped += (chunk.len() - take) as u64;
        if take == 0 {
            return;
        }
        self.saved += take as u64;
        let result = self.emit(&chunk[..take], false).await;
        self.settle(result);
    }

    /// Flush what is held back and close the file; `None` when the copy failed.
    pub(crate) async fn finish(mut self) -> Option<SpilledStream> {
        if !self.failed {
            let result = self.finish_file().await;
            self.settle(result);
        }
        if self.failed {
            if let Err(e) = tokio::fs::remove_file(&self.path).await {
                debug!(file.path = %self.path.display(), error = %e, "could not remove a failed stream file");
            }
            return None;
        }
        Some(SpilledStream {
            path: self.path,
            saved: self.saved,
            dropped: self.dropped,
        })
    }

    async fn finish_file(&mut self) -> std::io::Result<()> {
        self.emit(&[], true).await?;
        if self.dropped > 0 {
            let line = format!(
                "\n[orno: output truncated at {} bytes; {} more bytes were not saved]\n",
                self.cap, self.dropped,
            );
            self.writer.write_all(line.as_bytes()).await?;
        }
        self.writer.flush().await
    }

    async fn emit(&mut self, chunk: &[u8], last: bool) -> std::io::Result<()> {
        let Some(redactor) = &self.redactor else {
            return self.writer.write_all(chunk).await;
        };
        let out = redact_step(redactor, &mut self.carry, chunk, last);
        self.writer.write_all(&out).await
    }

    fn settle(&mut self, result: std::io::Result<()>) {
        if let Err(e) = result {
            warn!(file.path = %self.path.display(), error = %e, "stream file write failed; the output is kept in memory only");
            self.failed = true;
        }
    }
}

/// Redact the bytes of `carry` plus `chunk` that cannot be part of a secret
/// still arriving, and keep the rest in `carry`. A secret is at most
/// `max_secret_len` bytes, so one that is incomplete at the end of the buffer
/// starts within its last `max_secret_len - 1` bytes. Invalid UTF-8 is
/// replaced, as in the text the model sees.
fn redact_step(redactor: &Redactor, carry: &mut Vec<u8>, chunk: &[u8], last: bool) -> Vec<u8> {
    carry.extend_from_slice(chunk);
    let complete = if last {
        carry.len()
    } else {
        utf8_safe_len(carry)
    };
    let text = String::from_utf8_lossy(&carry[..complete]).into_owned();
    let pending = carry[complete..].to_vec();

    let mut emit_to = if last {
        text.len()
    } else {
        text.floor_char_boundary(
            text.len()
                .saturating_sub(redactor.max_secret_len().saturating_sub(1)),
        )
    };
    if !last {
        for (start, end) in redactor.secret_spans(&text) {
            if start < emit_to && end > emit_to {
                emit_to = end;
            }
        }
    }
    let out = match redactor.redact(&text[..emit_to]) {
        Cow::Borrowed(s) => s.as_bytes().to_vec(),
        Cow::Owned(s) => s.into_bytes(),
    };
    *carry = [&text.as_bytes()[emit_to..], &pending].concat();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use std::collections::BTreeMap;

    #[rstest]
    #[case::plain("call_1", "call_1")]
    #[case::separators("../etc/passwd", "___etc_passwd")]
    #[case::leading_dots("..hidden", "__hidden")]
    #[case::empty("", "_")]
    #[case::unicode("é/ü", "___")]
    fn component_is_one_safe_path_segment(#[case] raw: &str, #[case] expected: &str) {
        let safe = safe_component(raw);
        assert_eq!(safe, expected);
        assert!(!safe.contains('/') && !safe.starts_with('.'));
    }

    fn fit(budget: usize, head_pct: usize, counted: bool) -> Fit {
        Fit {
            budget,
            head_pct,
            counted,
        }
    }

    #[test]
    fn component_is_length_bounded() {
        assert_eq!(safe_component(&"x".repeat(500)).len(), MAX_COMPONENT_BYTES);
    }

    #[test]
    fn head_tail_keeps_both_ends_within_the_budget() {
        let text = format!("{}{}", "a".repeat(500), "z".repeat(500));
        for counted in [false, true] {
            let out = head_tail_of(&text, fit(100, 50, counted));
            assert!(out.len() <= 100, "{} bytes", out.len());
            assert!(out.starts_with("aaaa") && out.ends_with("zzzz"), "{out}");
        }
    }

    #[test]
    fn counted_marker_names_the_dropped_bytes() {
        let out = head_tail_of(&"x".repeat(1000), fit(200, 50, true));
        let omitted: usize = out
            .split("[… ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .and_then(|n| n.parse().ok())
            .expect("a counted marker");
        assert_eq!(out.matches('x').count() + omitted, 1000);
    }

    #[test]
    fn head_tail_cuts_on_char_boundaries() {
        let text = "é".repeat(100);
        let out = head_tail_of(&text, fit(31, 50, false));
        assert!(out.len() <= 31);
        assert!(out.contains('…'));
    }

    #[test]
    fn short_text_is_returned_whole() {
        assert_eq!(head_tail_of("short", fit(10, 50, true)), "short");
    }

    #[test]
    fn head_gets_the_room_the_tail_cannot_use() {
        let out = head_tail(
            Parts {
                head: "h".repeat(100).as_str(),
                tail: "t",
                hidden: 500,
            },
            fit(50, 10, false),
        );
        assert!(out.len() <= 50);
        assert!(out.ends_with('t'));
        assert!(out.matches('h').count() > 5, "{out}");
    }

    fn secret_redactor(secret: &str) -> Redactor {
        Redactor::new(&BTreeMap::from([("K".to_string(), secret.to_string())]))
    }

    #[rstest]
    #[case::chunk_1(1)]
    #[case::chunk_7(7)]
    #[case::chunk_whole(10_000)]
    fn redaction_matches_a_secret_split_across_chunks(#[case] chunk_len: usize) {
        let redactor = secret_redactor("hunter2-hunter2");
        let input = format!(
            "before {} after {} end",
            "hunter2-hunter2", "hunter2-hunter2"
        );
        let mut carry = Vec::new();
        let mut out = Vec::new();
        for chunk in input.as_bytes().chunks(chunk_len) {
            out.extend(redact_step(&redactor, &mut carry, chunk, false));
        }
        out.extend(redact_step(&redactor, &mut carry, &[], true));
        assert_eq!(String::from_utf8(out).unwrap(), redactor.redact(&input));
    }

    #[test]
    fn redaction_keeps_a_multibyte_char_split_across_chunks() {
        let redactor = secret_redactor("sekrit-value");
        let input = "naïve €uro 😀 sekrit-value done";
        let mut carry = Vec::new();
        let mut out = Vec::new();
        for chunk in input.as_bytes().chunks(3) {
            out.extend(redact_step(&redactor, &mut carry, chunk, false));
        }
        out.extend(redact_step(&redactor, &mut carry, &[], true));
        assert_eq!(String::from_utf8(out).unwrap(), "naïve €uro 😀 *** done");
    }

    #[tokio::test]
    async fn tee_writes_a_private_redacted_file_and_notes_truncation() {
        let dir = tempfile::TempDir::new().unwrap();
        let (file, path) = create_private(dir.path(), "s.stdout").await.unwrap();
        let redactor = secret_redactor("topsecret-token");
        let mut tee = StreamTee::new(file, path.clone(), 40, Some(&redactor));
        tee.write(b"key=topsecret-token;").await;
        tee.write(b"0123456789012345678901234567890").await;
        let spilled = tee.finish().await.expect("file kept");

        assert_eq!(spilled.saved, 40);
        assert_eq!(spilled.dropped, 11);
        let body = std::fs::read_to_string(&path).unwrap();
        assert!(body.starts_with("key=***;0123"), "{body}");
        assert!(
            body.contains("truncated at 40 bytes; 11 more bytes"),
            "{body}"
        );
        assert!(!body.contains("topsecret"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[tokio::test]
    async fn create_unique_never_reuses_a_name() {
        let dir = tempfile::TempDir::new().unwrap();
        let (_, first, stem1) = create_unique(dir.path(), "c1", "txt").await.unwrap();
        let (_, second, stem2) = create_unique(dir.path(), "c1", "txt").await.unwrap();
        assert_ne!(first, second);
        assert_eq!((stem1.as_str(), stem2.as_str()), ("c1", "c1-2"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn create_private_refuses_a_planted_symlink() {
        let dir = tempfile::TempDir::new().unwrap();
        let target = dir.path().join("target");
        std::fs::write(&target, "keep").unwrap();
        std::os::unix::fs::symlink(&target, dir.path().join("link.txt")).unwrap();

        let err = create_private(dir.path(), "link.txt").await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");
    }
}
