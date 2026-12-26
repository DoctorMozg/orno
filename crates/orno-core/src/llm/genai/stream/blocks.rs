//! Rebuilds unmodeled Anthropic content blocks from `content_block_*` SSE frames.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// Most native blocks one streamed attempt keeps; later ones are left out.
const MAX_STREAMED_BLOCKS: usize = 64;

/// Most bytes the native blocks of one streamed attempt may hold; a block past it is left out.
pub(super) const MAX_STREAMED_BLOCK_BYTES: usize = 4 * 1024 * 1024;

/// An Anthropic content block that has started streaming but not stopped yet.
struct OpenBlock {
    block: Value,
    /// `input_json_delta` fragments, joined; parsed into `input` at the stop frame.
    input_json: String,
}

/// Rebuilds the Anthropic content blocks genai's streamer does not model, such
/// as server tool use, from `content_block_*` frames keyed by their index.
#[derive(Default)]
pub(super) struct NativeBlocks {
    open: BTreeMap<u64, OpenBlock>,
    pub(super) done: BTreeMap<u64, Value>,
    /// Indices refused this attempt; they never open again. Bounded apart from the block cap.
    closed: BTreeSet<u64>,
    bytes: usize,
    left_out: usize,
}

impl NativeBlocks {
    pub(super) fn has_open(&self) -> bool {
        !self.open.is_empty()
    }

    pub(super) fn record(&mut self, frame: &Value) {
        let Some(index) = frame.get("index").and_then(Value::as_u64) else {
            return;
        };
        match frame.get("type").and_then(Value::as_str) {
            Some("content_block_start") => self.start(index, frame.get("content_block")),
            Some("content_block_delta") => self.delta(index, frame.get("delta")),
            Some("content_block_stop") => self.stop(index),
            _ => {},
        }
    }

    /// Every refused start counts once, and so does an open block a repeated start drops.
    fn start(&mut self, index: u64, block: Option<&Value>) {
        // A repeated start makes its index ambiguous whatever its type; a done block stays as it was.
        if self.open.contains_key(&index) {
            self.drop_open(index);
            self.left_out += 1;
            return;
        }
        if self.done.contains_key(&index) || self.closed.contains(&index) {
            self.left_out += 1;
            return;
        }
        let Some(block) = block.filter(|block| is_typed_object(block)) else {
            self.refuse(index);
            return;
        };
        if is_modeled_block(block) {
            return;
        }
        let size = crate::util::json_bytes::byte_len(block);
        if self.open.len() + self.done.len() >= MAX_STREAMED_BLOCKS
            || self.closed.len() >= MAX_STREAMED_BLOCKS
            || self.bytes + size > MAX_STREAMED_BLOCK_BYTES
        {
            self.refuse(index);
            return;
        }
        self.bytes += size;
        self.open.insert(
            index,
            OpenBlock {
                block: block.clone(),
                input_json: String::new(),
            },
        );
    }

    fn delta(&mut self, index: u64, delta: Option<&Value>) {
        let Some(open) = self.open.get_mut(&index) else {
            return;
        };
        let partial = delta
            .filter(|delta| delta.get("type").and_then(Value::as_str) == Some("input_json_delta"))
            .and_then(|delta| delta.get("partial_json"))
            .and_then(Value::as_str);
        // Any other delta kind would change the block in a way this cannot rebuild.
        match partial {
            Some(partial) if self.bytes + partial.len() <= MAX_STREAMED_BLOCK_BYTES => {
                self.bytes += partial.len();
                open.input_json.push_str(partial);
            },
            _ => self.drop_open(index),
        }
    }

    fn stop(&mut self, index: u64) {
        let Some(OpenBlock {
            mut block,
            input_json,
        }) = self.open.remove(&index)
        else {
            return;
        };
        if !input_json.is_empty() {
            let Ok(input @ Value::Object(_)) = serde_json::from_str::<Value>(&input_json) else {
                self.refuse(index);
                return;
            };
            block["input"] = input;
        }
        self.done.insert(index, block);
    }

    fn drop_open(&mut self, index: u64) {
        self.open.remove(&index);
        self.refuse(index);
    }

    /// Leaves `index` out and closes it. Once `closed` is full a refusal goes unrecorded,
    /// but `start` then admits nothing, so that index cannot open again either.
    fn refuse(&mut self, index: u64) {
        self.left_out += 1;
        if self.closed.len() < MAX_STREAMED_BLOCKS {
            self.closed.insert(index);
        }
    }

    /// Blocks left out by the end of the attempt, the ones still open included.
    pub(super) fn left_out_at_end(&self) -> usize {
        self.left_out + self.open.len()
    }
}

/// A content block shape the stop frame can fill in: an object with a string `type`.
fn is_typed_object(block: &Value) -> bool {
    block.is_object() && block.get("type").is_some_and(Value::is_string)
}

/// Blocks genai's Anthropic streamer turns into text, reasoning or tool calls itself.
fn is_modeled_block(block: &Value) -> bool {
    matches!(
        block.get("type").and_then(Value::as_str),
        Some("text" | "thinking" | "redacted_thinking" | "tool_use")
    )
}
