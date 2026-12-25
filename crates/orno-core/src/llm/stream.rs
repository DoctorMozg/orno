//! Live output of a streamed LLM call.
//!
//! [`StreamObserver`] receives each [`StreamDelta`] while the reply is still
//! arriving; the complete reply still comes back from
//! [`LlmTransport::stream`](super::LlmTransport::stream).

use super::Usage;

/// One piece of a reply that is still arriving.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamDelta {
    /// Visible reply text, in the order the provider sent it.
    Text {
        /// The new text; from a transport that streams, the deltas joined give
        /// the reply's content.
        text: String,
    },
    /// Reasoning text, kept apart from [`Text`](Self::Text) so it never joins
    /// the reply's content.
    Reasoning {
        /// The new reasoning text, in the order the provider sent it.
        text: String,
    },
}

/// Receives the deltas of a streamed call, and the usage each attempt reports.
///
/// Called synchronously from the transport's polling task, so an
/// implementation must not block: forward to a channel and return.
pub trait StreamObserver: Send + Sync {
    /// Handle one delta. Deltas arrive in order, before the call returns.
    fn on_delta(&self, delta: &StreamDelta);

    /// A new attempt of the call starts; usage reported for the previous
    /// attempt is final. Called before anything the attempt reports.
    fn on_attempt(&self) {}

    /// Cumulative usage the current attempt has reported so far; a later call
    /// replaces the earlier snapshot. The returned reply's usage stays authoritative.
    fn on_usage(&self, _usage: &Usage) {}
}

#[cfg(test)]
pub(crate) mod tests;
