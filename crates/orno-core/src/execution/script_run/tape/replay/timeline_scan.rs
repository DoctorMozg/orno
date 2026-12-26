//! After-script queue timeline classification for strict replay.

use std::collections::{HashMap, VecDeque};

use super::super::order::Publication;
use super::super::timeline::Split;
use super::super::{CallLine, CallResult};
use super::AfterScriptQueueMode;

#[derive(Default)]
pub(super) struct TimelineScan {
    pub(super) saw_interrupted: bool,
    call_after_interrupted: bool,
    saw_any_order: bool,
    saw_missing_order: bool,
    order_malformed: bool,
    finish_order_conflict: bool,
    last_finish_pos: Option<u64>,
    reply_calls: usize,
    unsettled_calls: usize,
    other_no_reply_calls: usize,
    reply_after_unsettled: bool,
}

impl TimelineScan {
    pub(super) fn observe_call(&mut self, line: &CallLine) {
        if self.saw_interrupted {
            self.call_after_interrupted = true;
        }
        match &line.entry.result {
            result if result.has_reply() => {
                if self.unsettled_calls > 0 {
                    self.reply_after_unsettled = true;
                }
                self.reply_calls += 1;
            },
            CallResult::Unsettled => {
                self.unsettled_calls += 1;
            },
            _ => {
                self.other_no_reply_calls += 1;
            },
        }
        match line.order.as_deref() {
            Some(order) => {
                self.saw_any_order = true;
                let valid = order.len() == line.entry.events.len() + 2
                    && order.windows(2).all(|pair| pair[0] < pair[1]);
                if valid {
                    let finish = *order.last().expect("length >= 2");
                    if self.last_finish_pos.is_some_and(|prev| finish <= prev) {
                        self.finish_order_conflict = true;
                    }
                    self.last_finish_pos = Some(finish);
                } else {
                    self.order_malformed = true;
                }
            },
            None => {
                self.saw_missing_order = true;
            },
        }
    }

    pub(super) fn classify_schedule(
        &self,
        queued_run_started: Option<bool>,
        calls: &HashMap<String, (usize, CallLine)>,
        split: &mut Split,
    ) -> AfterScriptQueueMode {
        let held: usize = split
            .publications
            .iter()
            .map(Publication::run_event_count)
            .sum();
        let mode = self.classify(queued_run_started, calls, &mut split.publications);
        if mode == AfterScriptQueueMode::InsufficientTimeline {
            split.withheld += held + std::mem::take(&mut split.trailing).len();
        }
        if split.withheld > 0 {
            tracing::event!(
                target: "orno_core::execution::script_run::tape::replay",
                tracing::Level::WARN,
                withheld = split.withheld,
                "recording cannot place its shutdown events; withholding them"
            );
        }
        mode
    }

    fn classify(
        &self,
        queued_run_started: Option<bool>,
        calls: &HashMap<String, (usize, CallLine)>,
        publications: &mut VecDeque<Publication>,
    ) -> AfterScriptQueueMode {
        let Some(run_started) = queued_run_started else {
            return AfterScriptQueueMode::None;
        };
        if !run_started
            || self.call_after_interrupted
            || self.unsettled_calls == 0
            || self.other_no_reply_calls > 0
            || self.reply_after_unsettled
        {
            publications.clear();
            return AfterScriptQueueMode::InsufficientTimeline;
        }
        if self.saw_any_order {
            let mut saw_unsettled_finish = false;
            let start_after_unsettled_finish = publications.iter().any(|publication| {
                if let Some(id) = publication.finish_node_id()
                    && calls
                        .get(id)
                        .is_some_and(|(_, line)| matches!(line.entry.result, CallResult::Unsettled))
                {
                    saw_unsettled_finish = true;
                    false
                } else {
                    saw_unsettled_finish && publication.is_start()
                }
            });
            if !self.saw_missing_order
                && !self.order_malformed
                && !self.finish_order_conflict
                && !start_after_unsettled_finish
                && !publications.is_empty()
            {
                return AfterScriptQueueMode::Ordered;
            }
            publications.clear();
            return AfterScriptQueueMode::InsufficientTimeline;
        }
        if self.reply_calls <= 1 {
            AfterScriptQueueMode::LegacySingleReply
        } else {
            AfterScriptQueueMode::InsufficientTimeline
        }
    }
}
