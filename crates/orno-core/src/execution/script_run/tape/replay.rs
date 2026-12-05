//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

use std::collections::HashMap;
use std::path::Path;

use crate::error::TapeError;
use crate::events::Event;
use crate::util::read_tape;

use super::{CallEntry, TAPE_FORMAT_VERSION, TapeHeader, TapeLine, TapePhase};

/// What to do with a call the recording cannot answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnMiss {
    /// End the run: a replay must not touch the outside world.
    Fail,
    /// Run it live, and every call that starts after it (`--resume`).
    GoLive,
}

/// The verdict on one call.
#[derive(Debug)]
pub(crate) enum Decision {
    /// Answer from this entry.
    Replay(Box<CallEntry>),
    /// Run for real.
    Live,
    /// Refuse; the run ends. Carries why.
    Miss(String),
}

/// A loaded recording that answers calls by node id and request hash.
///
/// A call takes the entry with its node id when the request hash agrees,
/// and otherwise the earliest unused entry with the same hash. Ids count
/// calls in start order, and a call started after an `await` inside
/// `Promise.all` gets its id from which sibling finished first, which a
/// replay does not reproduce. Equal hashes mean equal requests, so either
/// recorded answer is valid. The driver asks in start order, which is JS
/// call order. The first call no entry answers is the miss. With `OnMiss::GoLive` the tape is
/// then closed: that call and every call started after it run live, even
/// one whose key would still match. A later call may read what the live
/// one changed, such as a test command run after a rewritten fix, so its
/// recorded answer cannot be trusted. Calls already replayed stay replayed.
/// Under `Promise.all` the order is the order the calls were made in, so a
/// killed run's finished siblings that follow an unfinished call re-run.
#[derive(Debug, Clone)]
pub struct ReplayTape {
    header: TapeHeader,
    /// Keyed by node id, with each entry's line order for tie-breaking.
    calls: HashMap<String, (usize, CallEntry)>,
    run_events: Vec<(TapePhase, Event)>,
    on_miss: OnMiss,
    closed: bool,
}

impl ReplayTape {
    /// Load a recording. A torn last line, left by a killed run, is dropped.
    ///
    /// Errors: `TapeError::Io` for an unreadable or malformed file,
    /// `Header` when the first line is not a current header,
    /// `DuplicateCall` when two entries share a node id.
    pub fn load(path: &Path, on_miss: OnMiss) -> Result<Self, TapeError> {
        let shown = path.display().to_string();
        let lines: Vec<TapeLine> = read_tape(path).map_err(|source| TapeError::Io {
            path: shown.clone(),
            source,
        })?;
        let header_error = |reason: &str| TapeError::Header {
            path: shown.clone(),
            expected: TAPE_FORMAT_VERSION,
            reason: reason.to_string(),
        };
        let mut lines = lines.into_iter();
        let Some(TapeLine::Header(header)) = lines.next() else {
            return Err(header_error("the first line is not a header"));
        };
        if header.format_version != TAPE_FORMAT_VERSION {
            return Err(header_error(&format!(
                "it is version {}",
                header.format_version
            )));
        }
        let mut calls = HashMap::new();
        let mut run_events = Vec::new();
        for (order, line) in lines.enumerate() {
            match line {
                TapeLine::Call(entry) => {
                    let node_id = entry.node_id.clone();
                    if calls.insert(node_id.clone(), (order, entry)).is_some() {
                        return Err(TapeError::DuplicateCall {
                            path: shown,
                            node_id,
                        });
                    }
                },
                TapeLine::RunEvent(line) => run_events.push((line.phase, line.event)),
                TapeLine::Header(_) => return Err(header_error("a second header follows")),
            }
        }
        tracing::debug!(file.path = %shown, calls = calls.len(), "recording loaded");
        Ok(Self {
            header,
            calls,
            run_events,
            on_miss,
            closed: false,
        })
    }

    #[must_use]
    pub fn header(&self) -> &TapeHeader {
        &self.header
    }

    /// The recorded run-level events of `phase`, in order.
    pub fn run_events(&self, phase: TapePhase) -> impl Iterator<Item = &Event> {
        self.run_events
            .iter()
            .filter(move |(p, _)| *p == phase)
            .map(|(_, event)| event)
    }

    /// Entries no call has used yet.
    #[must_use]
    pub fn unused(&self) -> usize {
        self.calls.len()
    }

    pub(crate) fn is_offline(&self) -> bool {
        matches!(self.on_miss, OnMiss::Fail)
    }

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(&mut self, node_id: &str, hash: &str) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let own_matches = self.calls.get(node_id).map(|(_, e)| e.request_hash == hash);
        let key = if own_matches == Some(true) {
            Some(node_id.to_string())
        } else {
            self.calls
                .iter()
                .filter(|(_, (_, e))| e.request_hash == hash)
                .min_by_key(|(_, (order, _))| *order)
                .map(|(id, _)| id.clone())
        };
        if let Some((_, mut entry)) = key.and_then(|k| self.calls.remove(&k)) {
            if entry.node_id != node_id {
                tracing::debug!(
                    node.id = %node_id,
                    recorded.id = %entry.node_id,
                    "replaying a call recorded under another id"
                );
                entry.renumber(node_id);
            }
            return Decision::Replay(Box::new(entry));
        }
        let reason = match own_matches {
            Some(_) => "its request differs from the recorded one".to_string(),
            None => "the recording has no such call".to_string(),
        };
        self.calls.remove(node_id);
        match self.on_miss {
            OnMiss::Fail => Decision::Miss(reason),
            OnMiss::GoLive => {
                tracing::info!(node.id = %node_id, %reason, "recording ends here; running live");
                self.closed = true;
                Decision::Live
            },
        }
    }
}
