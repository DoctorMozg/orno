//! Places recorded shutdown-phase run events among the call publications of a
//! strict replay, or refuses a recording whose positions are not one order.
//!
//! Calls and shutdown events share one position counter. Strict replay
//! requires every position from 0 up to the highest recorded one, so a lost
//! call or event is refused instead of replayed around. An event recorded
//! before a call publication joins that publication; the rest trail the
//! calls. Faults carry fixed text and integers only, never node ids.

use std::collections::{BTreeSet, VecDeque};

use crate::error::{TapeError, TimelineFault};
use crate::events::Event;

use super::order::Publication;
use super::{RunEventLine, TapePhase};

/// The ordered schedule and the shutdown events that follow every call.
#[derive(Default)]
pub(super) struct Split {
    pub publications: VecDeque<Publication>,
    pub trailing: Vec<Event>,
    /// Positioned events dropped because replay cannot place them.
    pub withheld: usize,
}

/// Raw call `order` data seen at load, valid or not.
#[derive(Default)]
pub(super) struct OrderScan {
    pub ordered_lines: usize,
    pub recorded: BTreeSet<u64>,
    /// Positions held by more than one call line.
    pub shared: BTreeSet<u64>,
}

impl OrderScan {
    pub(super) fn observe(&mut self, order: Option<&[u64]>) {
        if let Some(order) = order {
            self.ordered_lines += 1;
            let own: BTreeSet<u64> = order.iter().copied().collect();
            for position in own {
                if !self.recorded.insert(position) {
                    self.shared.insert(position);
                }
            }
        }
    }
}

type PhasedEvents = Vec<(TapePhase, Event)>;

/// Check a strict recording's positions and build its publication schedule.
///
/// `calls` is `None` when some call has no valid `order`; the second value
/// holds the unpositioned `before` and `after` events in file order.
///
/// Errors: `TapeError::Timeline` with the first fault in check order.
pub(super) fn split(
    calls: Option<Vec<(u64, Publication)>>,
    scan: &OrderScan,
    events: Vec<RunEventLine>,
    torn_tail: bool,
    path: &str,
) -> Result<(Split, PhasedEvents), TapeError> {
    let refuse = |fault| {
        Err(TapeError::Timeline {
            path: path.to_owned(),
            fault,
        })
    };
    if events
        .iter()
        .any(|line| line.phase != TapePhase::Drain && line.position.is_some())
    {
        return refuse(TimelineFault::OutsideDrain);
    }
    let mut phased = Vec::new();
    let mut drain = Vec::new();
    for line in events {
        match (line.phase, line.position) {
            (TapePhase::Drain, Some(position)) => drain.push((position, line.event)),
            (TapePhase::Drain, None) => return refuse(TimelineFault::Unpositioned),
            (phase, _) => phased.push((phase, line.event)),
        }
    }
    if let Some(position) = first_gap(&scan.recorded, &drain) {
        return refuse(TimelineFault::Gap { position });
    }

    let mut split = Split::default();
    if drain.is_empty() {
        // Two calls at one position leave the order unknown without a gap, so
        // such a recording keeps call blocks and gets no schedule.
        if scan.shared.is_empty() {
            split.publications = Publication::schedule(calls.unwrap_or_default());
        }
        return Ok((split, phased));
    }
    if let Some(position) = first_duplicate(scan, &drain) {
        return refuse(TimelineFault::Duplicate { position });
    }
    drain.sort_unstable_by_key(|(position, _)| *position);

    // `None` with ordered lines present means partial or malformed orders.
    let calls = if scan.ordered_lines == 0 {
        Some(Vec::new())
    } else {
        calls
    };
    let Some(mut calls) = calls else {
        split.withheld = drain.len();
        return Ok((split, phased));
    };
    calls.sort_unstable_by_key(|(position, _)| *position);
    let mut drain = drain.into_iter().peekable();
    let mut publications = VecDeque::with_capacity(calls.len());
    for (position, mut publication) in calls {
        while let Some((_, event)) = drain.next_if(|(event_at, _)| *event_at < position) {
            publication.precede(event);
        }
        publications.push_back(publication);
    }
    split.publications = Publication::scheduled(publications);
    split.trailing = drain.map(|(_, event)| event).collect();
    // A torn final line may have been a call recorded before these events.
    if torn_tail {
        split.withheld = std::mem::take(&mut split.trailing).len();
    }
    Ok((split, phased))
}

/// The smallest position below the highest one that no call or event holds.
fn first_gap(recorded: &BTreeSet<u64>, drain: &[(u64, Event)]) -> Option<u64> {
    let mut positions = recorded.clone();
    positions.extend(drain.iter().map(|(position, _)| *position));
    positions
        .iter()
        .zip(0_u64..)
        .find(|(position, expected)| **position != *expected)
        .map(|(_, expected)| expected)
}

/// The smallest position held twice by calls or events.
fn first_duplicate(scan: &OrderScan, drain: &[(u64, Event)]) -> Option<u64> {
    let mut seen = BTreeSet::new();
    drain
        .iter()
        .map(|(position, _)| *position)
        .filter(|position| scan.recorded.contains(position) || !seen.insert(*position))
        .chain(scan.shared.first().copied())
        .min()
}
