//! Conversation history with a running byte total and unit-wise eviction.

use std::sync::Arc;

use crate::llm::{ImagePart, OrnoChatMessage, RawBlock, ReasoningPart};
use crate::middleware::budget::evictable_history_units;
use crate::util::json_bytes::byte_len;

/// Approximate byte cost of one message. Content strings dominate; the
/// fixed per-variant overhead is ignored to keep the estimate cheap.
fn estimated_message_bytes(msg: &OrnoChatMessage) -> usize {
    match msg {
        OrnoChatMessage::User { content, images } => content.len() + images_bytes(images),
        OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        } => {
            content.len()
                + reasoning.iter().map(ReasoningPart::byte_len).sum::<usize>()
                + raw.iter().map(RawBlock::byte_len).sum::<usize>()
        },
        OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        } => {
            content.len()
                + calls
                    .iter()
                    .map(|c| c.fn_name.len() + byte_len(&c.fn_arguments))
                    .sum::<usize>()
                + reasoning.iter().map(ReasoningPart::byte_len).sum::<usize>()
                + raw.iter().map(RawBlock::byte_len).sum::<usize>()
        },
        OrnoChatMessage::ToolResult {
            call_id,
            content,
            images,
        } => call_id.len() + content.len() + images_bytes(images),
    }
}

fn images_bytes(images: &[ImagePart]) -> usize {
    images.iter().map(ImagePart::byte_len).sum()
}

/// Messages sent with each LLM request. Behind an `Arc` so a request
/// clones a pointer, not the history.
pub(super) struct History {
    messages: Arc<Vec<OrnoChatMessage>>,
    bytes: usize,
    /// Index of the message eviction never removes, such as a seeded run's task.
    pinned: Option<usize>,
}

impl History {
    pub(super) fn new() -> Self {
        Self {
            messages: Arc::new(Vec::new()),
            bytes: 0,
            pinned: None,
        }
    }

    pub(super) fn snapshot(&self) -> Arc<Vec<OrnoChatMessage>> {
        Arc::clone(&self.messages)
    }

    pub(super) fn push(&mut self, msg: OrnoChatMessage) {
        self.bytes = self.bytes.saturating_add(estimated_message_bytes(&msg));
        // INVARIANT: no transport retains an Arc clone across an await, so
        // the refcount is 1 here; otherwise make_mut deep-clones the whole
        // history every iteration (O(n^2)). See the LlmTransport contract.
        Arc::make_mut(&mut self.messages).push(msg);
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Remove and return the oldest units until the estimate fits
    /// `target`. A unit is a `ToolCalls` message with all of its
    /// `ToolResult`s, or any other message alone, because providers reject
    /// a result whose call is gone. The newest unit always stays so the
    /// model sees the latest turn, and the pinned message stays first.
    pub(super) fn evict_to(&mut self, target: usize) -> Vec<OrnoChatMessage> {
        let mut end = 0usize;
        let mut remaining = self.bytes;
        let mut units = evictable_history_units(&self.messages, self.pinned);
        while remaining > target
            && let Some((start, unit)) = units.next()
        {
            let unit_bytes: usize = unit.iter().map(estimated_message_bytes).sum();
            end = start + unit.len();
            remaining = remaining.saturating_sub(unit_bytes);
        }
        drop(units);
        if end == 0 {
            return Vec::new();
        }
        self.bytes = remaining;
        let messages = Arc::make_mut(&mut self.messages);
        let mut evicted: Vec<_> = messages.drain(..end).collect();
        match self.pinned {
            Some(pin) if pin < end => {
                messages.insert(0, evicted.remove(pin));
                self.pinned = Some(0);
            },
            Some(pin) => self.pinned = Some(pin - end),
            None => {},
        }
        evicted
    }

    /// Protects the newest message from eviction; it must be a `User` message.
    pub(super) fn pin_newest(&mut self) {
        debug_assert!(
            matches!(self.messages.last(), Some(OrnoChatMessage::User { .. })),
            "only a user message can be pinned"
        );
        self.pinned = self.messages.len().checked_sub(1);
    }

    /// Index of the pinned message in the snapshot, if any.
    pub(super) fn pinned(&self) -> Option<usize> {
        self.pinned
    }

    /// Put `msg` before every other message.
    pub(super) fn push_front(&mut self, msg: OrnoChatMessage) {
        self.bytes = self.bytes.saturating_add(estimated_message_bytes(&msg));
        Arc::make_mut(&mut self.messages).insert(0, msg);
        self.pinned = self.pinned.map(|pin| pin + 1);
    }
}

#[cfg(test)]
mod tests;
