//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

use std::collections::{HashMap, VecDeque};
use std::path::Path;

use crate::error::TapeError;
use crate::events::Event;
use crate::script::HostCall;
use crate::util::read_tape;

use super::order::Publication;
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
/// calls in start order. On a tape without active publication ordering, sibling
/// completion can differ from the recording. Equal hashes mean equal requests,
/// so either recorded answer is valid. Configured strict replay with complete
/// ordering data matches requests against the recorded start positions.
/// A matching entry without a reply can only publish in ordered replay. It
/// is a miss on resume, where a hit must supply an answer.
/// The driver asks in JS call order. The first call no entry answers is the
/// miss. With `OnMiss::GoLive` the tape is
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
    /// Built on the first hash fallback from the remaining reply-bearing calls.
    fallback: Option<HashMap<String, VecDeque<String>>>,
    run_events: Vec<(TapePhase, Event)>,
    publications: VecDeque<Publication>,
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
        let mut lines = lines.into_iter();
        let header = read_header(lines.next(), &shown)?;
        let mut calls = HashMap::new();
        let mut run_events = Vec::new();
        let mut capture_order = header.policy_digest.is_some() && on_miss == OnMiss::Fail;
        let mut positions = Vec::new();
        for (order, line) in lines.enumerate() {
            match line {
                TapeLine::Call(line) => {
                    let entry = line.entry;
                    let node_id = entry.node_id.clone();
                    if capture_order
                        && !line.order.is_some_and(|call_order| {
                            Publication::collect(
                                &mut positions,
                                &node_id,
                                entry.events.len(),
                                call_order,
                            )
                        })
                    {
                        capture_order = false;
                        positions.clear();
                    }
                    if calls.insert(node_id.clone(), (order, entry)).is_some() {
                        return Err(TapeError::DuplicateCall {
                            path: shown,
                            node_id,
                        });
                    }
                },
                TapeLine::RunEvent(line) => run_events.push((line.phase, line.event)),
                TapeLine::Header(_) => return Err(header_error(&shown, "a second header follows")),
            }
        }
        let publications = Publication::schedule(positions);
        tracing::debug!(
            calls = calls.len(),
            ordered_publications = publications.len(),
            "recording loaded"
        );
        Ok(Self {
            header,
            calls,
            fallback: None,
            run_events,
            publications,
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

    /// Offline replay lacks resolved secrets. Recognize a recorded identity
    /// refusal by its reserved ID so `decide` can verify the refusal hash.
    pub(crate) fn has_identity_refusal(&self, node_id: &str) -> bool {
        self.is_offline()
            && node_id
                .strip_prefix(HostCall::IDENTITY_REFUSAL_PREFIX)
                .is_some_and(|ordinal| ordinal.parse::<u32>().is_ok())
            && self
                .calls
                .get(node_id)
                .is_some_and(|(_, entry)| entry.events.is_empty())
    }

    pub(crate) fn take_publications(&mut self) -> VecDeque<Publication> {
        std::mem::take(&mut self.publications)
    }

    fn fallback_id(&mut self, hash: &str) -> Option<String> {
        let queues = self.fallback.get_or_insert_with(|| {
            let mut replies: Vec<_> = self
                .calls
                .values()
                .filter(|(_, entry)| entry.result.has_reply())
                .collect();
            replies.sort_unstable_by_key(|(order, _)| *order);
            let mut queues = HashMap::<_, VecDeque<_>>::new();
            for (_, entry) in replies {
                queues
                    .entry(entry.request_hash.clone())
                    .or_default()
                    .push_back(entry.node_id.clone());
            }
            queues
        });
        let queue = queues.get_mut(hash)?;
        while let Some(id) = queue.pop_front() {
            if self.calls.contains_key(&id) {
                return Some(id);
            }
        }
        None
    }

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(
        &mut self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
    ) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let recorded_id = ordered_node.unwrap_or(node_id);
        let own = self.calls.get(recorded_id).map(|(_, entry)| entry);
        let own_matches = own.is_some_and(|entry| entry.request_hash == hash);
        let lacks_reply = ordered_node.is_none()
            && own_matches
            && own.is_some_and(|entry| !entry.result.has_reply());
        let reason = if lacks_reply {
            "the recorded call has no reply"
        } else if own.is_some() {
            "its request differs from the recorded one"
        } else {
            "the recording has no such call"
        };
        let key = if own_matches && !lacks_reply {
            Some(recorded_id.to_string())
        } else if ordered_node.is_some() || lacks_reply {
            None
        } else {
            self.fallback_id(hash)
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
        self.calls.remove(recorded_id);
        match self.on_miss {
            OnMiss::Fail => Decision::Miss(reason.to_string()),
            OnMiss::GoLive => {
                tracing::info!(node.id = %node_id, %reason, "recording ends here; running live");
                self.closed = true;
                Decision::Live
            },
        }
    }
}

fn read_header(line: Option<TapeLine>, path: &str) -> Result<TapeHeader, TapeError> {
    let Some(TapeLine::Header(header)) = line else {
        return Err(header_error(path, "the first line is not a header"));
    };
    if header.format_version != TAPE_FORMAT_VERSION {
        return Err(header_error(
            path,
            format!("it is version {}", header.format_version),
        ));
    }
    Ok(header)
}

fn header_error(path: &str, reason: impl Into<String>) -> TapeError {
    TapeError::Header {
        path: path.to_string(),
        expected: TAPE_FORMAT_VERSION,
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tape_tests {
    use serde_json::json;

    use super::super::{CallLine, CallResult, ScriptRef};
    use super::*;

    fn load_tape(on_miss: OnMiss, replyless_first: bool) -> ReplayTape {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run.ndjson");
        let header = TapeLine::Header(TapeHeader {
            format_version: TAPE_FORMAT_VERSION,
            script: ScriptRef {
                path: "pipeline.js".to_string(),
                blake3: "test".to_string(),
            },
            run_id: "test".to_string(),
            clock_ms: 0.0,
            env: Default::default(),
            policy_digest: Some("test".to_string()),
        });
        let mut lines = vec![header];
        for (ordinal, hash) in [(1, "H"), (2, "K"), (3, "H"), (4, "H")] {
            let start = (ordinal - 1) * 2;
            lines.push(TapeLine::Call(CallLine {
                entry: CallEntry {
                    node_id: format!("cmd#{ordinal}"),
                    metadata: Default::default(),
                    request_hash: hash.to_string(),
                    failure: None,
                    result: if ordinal == 1 && replyless_first {
                        CallResult::Unsettled
                    } else {
                        CallResult::Resolved(json!(ordinal))
                    },
                    usage: Default::default(),
                    events: Vec::new(),
                },
                order: Some(vec![start, start + 1]),
            }));
        }
        let contents = lines
            .iter()
            .map(|line| serde_json::to_string(line).unwrap())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&path, contents + "\n").unwrap();
        ReplayTape::load(&path, on_miss).unwrap()
    }

    #[test]
    fn exact_match_takes_priority_then_fallback_uses_remaining_tape_order() {
        let mut tape = load_tape(OnMiss::GoLive, false);
        for (id, expected) in [("cmd#3", 3), ("cmd#5", 1), ("cmd#6", 4)] {
            let Decision::Replay(entry) = tape.decide(id, "H", None) else {
                panic!("expected a recorded reply for {id}");
            };
            assert_eq!(entry.node_id, id);
            assert!(
                matches!(entry.result, CallResult::Resolved(value) if value == json!(expected))
            );
        }
        assert_eq!(tape.unused(), 1);
    }

    #[test]
    fn exact_replyless_match_closes_resume_even_when_fallback_has_a_reply() {
        let mut tape = load_tape(OnMiss::GoLive, true);
        assert!(matches!(tape.decide("cmd#1", "H", None), Decision::Live));
        assert!(matches!(tape.decide("cmd#3", "H", None), Decision::Live));
    }

    #[test]
    fn ordered_match_does_not_fall_back_across_positions() {
        let mut tape = load_tape(OnMiss::Fail, true);
        assert_eq!(tape.take_publications().len(), 8);
        let Decision::Replay(entry) = tape.decide("cmd#1", "H", Some("cmd#1")) else {
            panic!("expected the ordered reply-less entry");
        };
        assert!(matches!(entry.result, CallResult::Unsettled));
        assert!(matches!(
            tape.decide("cmd#2", "H", Some("cmd#2")),
            Decision::Miss(_)
        ));
    }
}
