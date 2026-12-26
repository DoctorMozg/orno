//! A worker with one call that stays open until the test lets it go.

use super::*;

/// A worker whose agent call 1, `helper#1`, is held inside a pending `callback.lookup`.
pub(super) struct HeldCall {
    pub(super) child: Child,
    pub(super) stdin: ChildStdin,
    pub(super) frames: Frames,
    pub(super) tool_call: Value,
    /// Events seen so far, unwrapped from their frames.
    pub(super) events: Vec<Value>,
}

/// What the worker wrote after the host's last write, and how it exited.
pub(super) struct Ended {
    /// Events from before the last write, then every frame after it, events unwrapped.
    pub(super) timeline: Vec<Value>,
    pub(super) status: std::process::ExitStatus,
    /// From the last write until the worker closed stdout.
    pub(super) elapsed: Duration,
}

impl HeldCall {
    pub(super) fn new(dir: &std::path::Path) -> Self {
        Self::with_plan(dir, &callback_plan(None))
    }

    pub(super) fn with_plan(dir: &std::path::Path, plan: &Value) -> Self {
        Self::from_worker(callback_worker(dir), plan, &json!({}))
    }

    /// Holds call 1 on `child`, a worker launched from [`callback_command`], started with `secrets`.
    pub(super) fn from_worker(mut child: Child, plan: &Value, secrets: &Value) -> Self {
        let mut stdin = child.stdin.take().expect("SDK stdin");
        let frames = Frames::read(BufReader::new(child.stdout.take().expect("SDK stdout")));
        let deadline = Instant::now() + FRAME_WAIT;
        let (tool_call, events) = start_pending_callback(&mut stdin, plan, secrets, |events| {
            frames
                .next_past_events_until(events, deadline)
                .unwrap_or_else(|err| {
                    stop_worker(&mut child, format_args!("callback handshake failed: {err}"))
                })
        });
        Self {
            child,
            stdin,
            frames,
            tool_call,
            events,
        }
    }

    pub(super) fn next_reply(&mut self) -> Value {
        self.frames
            .next_past_events_until(&mut self.events, Instant::now() + FRAME_WAIT)
            .unwrap_or_else(|err| {
                stop_worker(&mut self.child, format_args!("waiting for a reply: {err}"))
            })
    }

    /// Writes `lines` in one write and reads the worker to its exit.
    pub(super) fn end_with(self, lines: &[Value]) -> Ended {
        let Self {
            mut child,
            mut stdin,
            frames,
            events,
            ..
        } = self;
        let mut bytes = String::new();
        for line in lines {
            bytes.push_str(&line.to_string());
            bytes.push('\n');
        }
        let started = Instant::now();
        let deadline = started + FRAME_WAIT;
        let rest = std::thread::scope(|scope| {
            let (written, written_result) = std::sync::mpsc::sync_channel(1);
            let input = &mut stdin;
            scope.spawn(move || {
                let result = input
                    .write_all(bytes.as_bytes())
                    .and_then(|()| input.flush());
                drop(written.send(result));
            });
            let rest = frames
                .rest(deadline)
                .unwrap_or_else(|err| stop_worker(&mut child, err));
            match written_result.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(Ok(())) => {},
                Ok(Err(err)) => stop_worker(&mut child, format_args!("write to SDK stdin: {err}")),
                Err(err) => {
                    stop_worker(&mut child, format_args!("SDK writer did not finish: {err}"))
                },
            }
            rest
        });
        let elapsed = started.elapsed();
        drop(stdin);
        let status = wait_for_worker(&mut child, deadline);
        let timeline = events
            .into_iter()
            .chain(rest.into_iter().map(|frame| {
                if frame["type"] == "event" {
                    frame["event"]["event"].clone()
                } else {
                    frame
                }
            }))
            .collect();
        Ended {
            timeline,
            status,
            elapsed,
        }
    }
}

impl Ended {
    pub(super) fn position(&self, what: &str, matches: impl Fn(&Value) -> bool) -> usize {
        self.timeline
            .iter()
            .position(matches)
            .unwrap_or_else(|| panic!("no {what} in {:?}", self.timeline))
    }

    pub(super) fn helper_finished(&self) -> (usize, &Value) {
        let at = self.position("node_finished for helper#1", |event| {
            event["type"] == "node_finished" && event["node_id"] == "helper#1"
        });
        (at, &self.timeline[at])
    }

    pub(super) fn run_finished_at(&self) -> usize {
        self.position("run_finished", |event| event["type"] == "run_finished")
    }

    pub(super) fn finished(&self) -> &Value {
        let at = self.position("finished frame", |frame| frame["type"] == "finished");
        &self.timeline[at]
    }
}
