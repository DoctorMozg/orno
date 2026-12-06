//! Optional terminal output alongside the machine-readable event stream.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use orno_core::events::{Event, EventSink};

pub(super) fn with_progress(inner: Arc<dyn EventSink>, enabled: bool) -> Arc<dyn EventSink> {
    if enabled {
        Arc::new(ProgressSink {
            phases: Mutex::new(BTreeMap::new()),
            inner,
        })
    } else {
        inner
    }
}

struct ProgressSink {
    phases: Mutex<BTreeMap<Option<String>, PhaseCounts>>,
    inner: Arc<dyn EventSink>,
}

#[derive(Default)]
struct PhaseCounts {
    started: usize,
    succeeded: usize,
    failed: usize,
}

impl ProgressSink {
    fn render(&self, event: &Event) -> io::Result<()> {
        let (node_id, metadata, outcome) = match event {
            Event::NodeStarted {
                node_id, metadata, ..
            } => (node_id, metadata, None),
            Event::NodeFinished {
                node_id,
                metadata,
                ok,
                ..
            } => (node_id, metadata, Some(*ok)),
            Event::RunFinished { ok, .. } => return self.render_summary(*ok),
            _ => return Ok(()),
        };
        let mut phases = self
            .phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let counts = phases.entry(metadata.phase.clone()).or_default();
        let status = match outcome {
            None => {
                counts.started += 1;
                "started"
            },
            Some(true) => {
                counts.succeeded += 1;
                "finished"
            },
            Some(false) => {
                counts.failed += 1;
                "failed"
            },
        };
        let phase = phase_text(metadata.phase.as_deref());
        let label = terminal_text(metadata.label.as_deref().unwrap_or(node_id));
        writeln!(io::stderr().lock(), "progress {phase} {status} {label}")
    }

    fn render_summary(&self, ok: bool) -> io::Result<()> {
        let phases = self
            .phases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut stderr = io::stderr().lock();
        let status = if ok { "finished" } else { "failed" };
        writeln!(stderr, "progress run {status}")?;
        for (phase, counts) in phases.iter() {
            let phase = phase_text(phase.as_deref());
            let unfinished = counts
                .started
                .saturating_sub(counts.succeeded + counts.failed);
            writeln!(
                stderr,
                "progress {phase} {} started, {} succeeded, {} failed, {unfinished} unfinished",
                counts.started, counts.succeeded, counts.failed
            )?;
        }
        Ok(())
    }
}

#[async_trait]
impl EventSink for ProgressSink {
    async fn record(&self, event: Event) {
        // Progress is optional and must not interrupt an otherwise healthy run.
        drop(self.render(&event));
        self.inner.record(event).await;
    }
}

fn phase_text(phase: Option<&str>) -> String {
    phase.map_or_else(
        || "unphased".to_string(),
        |name| format!("[{}]", terminal_text(name)),
    )
}

fn terminal_text(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    for character in text.chars() {
        // Labels can be filenames and can also come from a recording on disk.
        if character.is_control()
            || matches!(character, '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        {
            result.extend(character.escape_default());
        } else {
            result.push(character);
        }
    }
    result
}
