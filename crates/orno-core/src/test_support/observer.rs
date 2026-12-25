//! Observer that keeps what a streamed reply delivers.

use std::sync::Mutex;

use crate::llm::{StreamDelta, StreamObserver};

/// Keeps the text of every delta it sees, in arrival order, reasoning apart from reply text.
#[derive(Default)]
pub(crate) struct RecordingObserver {
    texts: Mutex<Vec<String>>,
    reasoning: Mutex<Vec<String>>,
}

impl RecordingObserver {
    pub(crate) fn texts(&self) -> Vec<String> {
        self.texts.lock().unwrap().clone()
    }

    /// Reasoning deltas, in arrival order.
    pub(crate) fn reasoning(&self) -> Vec<String> {
        self.reasoning.lock().unwrap().clone()
    }
}

impl StreamObserver for RecordingObserver {
    fn on_delta(&self, delta: &StreamDelta) {
        match delta {
            StreamDelta::Text { text } => self.texts.lock().unwrap().push(text.clone()),
            StreamDelta::Reasoning { text } => {
                self.reasoning.lock().unwrap().push(text.clone());
            },
        }
    }
}
