//! Streaming delta redactor that holds enough trailing bytes to match across chunks.

use std::sync::Arc;

use super::history::StreamHistory;
use super::patterns::Patterns;
use super::render::RenderedText;
use super::snapshot::RedactionSnapshot;
use super::{MIN_STREAM_HISTORY_BYTES, REDACTION_MARKER, Redactor};

/// Redacts one stream of text, holding enough original bytes to match secrets across chunks.
pub struct DeltaRedactor {
    redactor: Arc<Redactor>,
    pub(super) stream: DeltaStream,
    #[cfg(feature = "mcp-auth")]
    oauth_history: Option<Arc<()>>,
}

#[derive(Default)]
pub(super) struct DeltaStream {
    generation: usize,
    pub(super) held: String,
    /// Bytes at the start of `held` already covered by a replacement or omission.
    open_end: usize,
    pending: Option<PendingMarker>,
    pub(super) original: StreamHistory,
    emitted: StreamHistory,
    blocked: bool,
}

struct PendingMarker {
    /// Last uncommitted marker and the clean output after it.
    text: String,
    /// Consumed source from the start of this marker's original span onward.
    original_bytes: usize,
}

struct RenderedInput {
    consumed: usize,
    open_end: usize,
    new_marker_start: Option<usize>,
}

impl DeltaRedactor {
    /// Start a stream that uses the run's current patterns on every chunk.
    #[must_use]
    pub fn new(redactor: Arc<Redactor>) -> Self {
        Self {
            redactor,
            stream: DeltaStream::default(),
            #[cfg(feature = "mcp-auth")]
            oauth_history: None,
        }
    }

    /// Return the redacted prefix that future chunks can no longer change.
    #[must_use]
    pub fn push(&mut self, chunk: &str) -> String {
        self.push_with(chunk, std::convert::identity)
    }

    /// Release the redacted tail and reset for a new stream.
    #[must_use]
    pub fn finish(&mut self) -> String {
        self.finish_with(std::convert::identity)
    }

    /// Admit a prefix while holding the snapshot. The callback must not reenter the redactor.
    pub fn push_with<T>(&mut self, chunk: &str, admit: impl FnOnce(String) -> T) -> T {
        self.push_with_snapshot(chunk, |text, _| admit(text))
    }

    /// Admit the final tail under the snapshot and reset. The callback must not reenter the redactor.
    pub fn finish_with<T>(&mut self, admit: impl FnOnce(String) -> T) -> T {
        self.finish_with_snapshot(|text, _| admit(text))
    }

    /// Admit a prefix and check its serialized bytes under the same snapshot.
    /// The callback must not reenter the redactor.
    pub fn push_with_snapshot<T>(
        &mut self,
        chunk: &str,
        admit: impl FnOnce(String, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        self.redactor.with_snapshot(|snapshot| {
            #[cfg(feature = "mcp-auth")]
            self.oauth_history
                .get_or_insert_with(|| self.redactor.protect_oauth_history());
            let patterns = snapshot.0;
            let text =
                self.stream
                    .advance(patterns, chunk, patterns.max_secret_len.saturating_sub(1));
            admit(text, snapshot)
        })
    }

    /// Admit the final tail with the snapshot and reset the stream.
    /// The callback must not reenter the redactor.
    pub fn finish_with_snapshot<T>(
        &mut self,
        admit: impl FnOnce(String, &RedactionSnapshot<'_>) -> T,
    ) -> T {
        self.redactor.with_snapshot(|snapshot| {
            let mut stream = std::mem::take(&mut self.stream);
            #[cfg(feature = "mcp-auth")]
            let _history = self.oauth_history.take();
            admit(stream.advance(snapshot.0, "", 0), snapshot)
        })
    }

    #[cfg(test)]
    pub(crate) fn held_len(&self) -> usize {
        self.stream.held.len()
    }
}

impl DeltaStream {
    fn advance(&mut self, patterns: &Patterns, chunk: &str, lookbehind: usize) -> String {
        if self.blocked {
            return String::new();
        }
        if !self.update_patterns(patterns) {
            return self.fail_closed();
        }
        if patterns.ac.is_none() {
            self.original
                .record(chunk, MIN_STREAM_HISTORY_BYTES, self.generation);
            self.emitted
                .record(chunk, MIN_STREAM_HISTORY_BYTES, self.generation);
            return chunk.to_owned();
        }
        self.held.push_str(chunk);
        if self
            .original
            .crosses_update(patterns, &self.held, self.open_end)
        {
            return self.fail_closed();
        }

        let mut out = RenderedText::new(patterns, Some(&self.emitted));
        let pending = self.pending.take();
        if let Some(pending) = &pending {
            out.restore_pending(&pending.text);
        }
        let RenderedInput {
            consumed,
            open_end,
            new_marker_start,
        } = self.render(patterns, &mut out, lookbehind);
        if out.blocked {
            return self.fail_closed();
        }
        if lookbehind > 0 {
            self.pending = out.take_pending().map(|text| PendingMarker {
                text,
                original_bytes: match new_marker_start {
                    Some(start) => consumed - start,
                    None => pending
                        .expect("a carried marker has original input")
                        .original_bytes
                        .saturating_add(consumed),
                },
            });
        }
        let chunk = out.text.split_off(out.committed_len);
        let limit = MIN_STREAM_HISTORY_BYTES.max(patterns.max_secret_len);
        self.emitted.record(&chunk, limit, self.generation);
        self.original
            .record(&self.held[..consumed], limit, self.generation);
        self.held.drain(..consumed);
        self.open_end = open_end;
        if self.held.capacity() > limit.saturating_mul(4) {
            self.held.shrink_to_fit();
        }
        chunk
    }

    fn update_patterns(&mut self, patterns: &Patterns) -> bool {
        if self.generation == patterns.generation {
            return true;
        }
        let limit = patterns.max_secret_len;
        if !self.rewind_pending()
            || self
                .original
                .possible_missing_crossing(patterns, self.generation)
            || self
                .emitted
                .possible_missing_match(patterns, self.generation)
            || patterns.has_match(self.emitted.suffix(limit))
        {
            return false;
        }
        self.generation = patterns.generation;
        true
    }

    fn rewind_pending(&mut self) -> bool {
        let Some(pending) = self.pending.take() else {
            return true;
        };
        let Some(mut source) = self.original.take_tail(pending.original_bytes) else {
            return false;
        };
        // The registered value may cross from pending source into the held tail.
        source.push_str(&self.held);
        self.held = source;
        self.open_end = 0;
        true
    }

    fn fail_closed(&mut self) -> String {
        *self = Self {
            blocked: true,
            ..Self::default()
        };
        String::new()
    }

    fn render(
        &self,
        patterns: &Patterns,
        out: &mut RenderedText<'_>,
        lookbehind: usize,
    ) -> RenderedInput {
        // A later match can only start within `lookbehind` bytes of the end.
        let cut = self
            .held
            .floor_char_boundary(self.held.len().saturating_sub(lookbehind));
        let mut last = 0;
        let mut new_marker_start = None;
        for (start, end) in patterns.secret_spans(&self.held, self.open_end) {
            let already_marked = start == 0 && self.open_end > 0;
            if start >= cut && !already_marked {
                break;
            }
            out.append(&self.held[last..start], false);
            if !already_marked {
                let output_start = out.text.len();
                out.append(REDACTION_MARKER, true);
                if out.pending_marker == Some(output_start) {
                    new_marker_start = Some(start);
                }
            }
            if end > cut {
                // An overlap can extend this span only through its retained tail.
                let keep = self
                    .held
                    .floor_char_boundary(end.saturating_sub(lookbehind))
                    .max(start);
                return RenderedInput {
                    consumed: keep,
                    open_end: end - keep,
                    new_marker_start,
                };
            }
            last = end;
        }
        out.append(&self.held[last..cut], false);
        RenderedInput {
            consumed: cut,
            open_end: 0,
            new_marker_start,
        }
    }
}
