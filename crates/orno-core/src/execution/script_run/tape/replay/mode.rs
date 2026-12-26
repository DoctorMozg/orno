//! Intent-level playback mode governing miss behavior and strict queue checks.

use super::OnMiss;

/// How queued post-script calls are verified in strict replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AfterScriptQueueMode {
    None,
    Ordered,
    LegacySingleReply,
    InsufficientTimeline,
}

/// Playback mode distinguishing live resume from strict offline replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplayMode {
    Resume,
    Strict {
        after_script_queue: AfterScriptQueueMode,
    },
}

impl ReplayMode {
    pub(super) fn from_loaded(on_miss: OnMiss, after_script_queue: AfterScriptQueueMode) -> Self {
        match on_miss {
            OnMiss::GoLive => Self::Resume,
            OnMiss::Fail => Self::Strict { after_script_queue },
        }
    }

    pub(super) fn is_offline(self) -> bool {
        matches!(self, Self::Strict { .. })
    }

    pub(super) fn after_script_queue(self) -> AfterScriptQueueMode {
        match self {
            Self::Resume => AfterScriptQueueMode::None,
            Self::Strict { after_script_queue } => after_script_queue,
        }
    }

    pub(super) fn has_after_script_queue(self) -> bool {
        self.after_script_queue() != AfterScriptQueueMode::None
    }

    pub(super) fn has_insufficient_after_script_timeline(self) -> bool {
        self.after_script_queue() == AfterScriptQueueMode::InsufficientTimeline
    }

    pub(super) fn is_legacy_single_reply_queue(self) -> bool {
        self.after_script_queue() == AfterScriptQueueMode::LegacySingleReply
    }
}
