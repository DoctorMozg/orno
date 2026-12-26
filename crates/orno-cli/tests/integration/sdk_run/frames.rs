//! Frames read from the worker, checked against the protocol.

use super::*;

/// A worker's stdout frames, read on a thread so a hung worker fails the test instead of blocking it.
pub(super) struct Frames(pub(super) std::sync::mpsc::Receiver<Result<Option<Value>, String>>);

pub(super) struct ReplyPause {
    pub(super) started: std::sync::mpsc::Sender<()>,
    pub(super) resume: std::sync::mpsc::Receiver<()>,
}

impl Frames {
    pub(super) fn read(stdout: BufReader<ChildStdout>) -> Self {
        Self::read_frames(stdout, None, |_| {})
    }

    pub(super) fn next_until(
        &self,
        deadline: Instant,
    ) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::sync::mpsc::RecvTimeoutError::Timeout);
        }
        match self.0.recv_timeout(left)? {
            Ok(Some(frame)) => Ok(frame),
            Ok(None) => Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            Err(error) => panic!("SDK stdout reader failed: {error}"),
        }
    }

    pub(super) fn read_with(
        stdout: BufReader<ChildStdout>,
        inspect: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        Self::read_frames(stdout, None, inspect)
    }

    pub(super) fn read_with_pause(
        stdout: impl BufRead + Send + 'static,
        pause: Option<ReplyPause>,
    ) -> Self {
        Self::read_frames(stdout, pause, |_| {})
    }

    fn read_frames(
        mut stdout: impl BufRead + Send + 'static,
        mut pause: Option<ReplyPause>,
        mut inspect: impl FnMut(&str) + Send + 'static,
    ) -> Self {
        let (frames, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut read_frames = || {
                loop {
                    let mut line = Vec::new();
                    if pause.is_some() {
                        (&mut stdout)
                            .take(32)
                            .read_until(b'\n', &mut line)
                            .map_err(|error| format!("reading SDK frame header: {error}"))?;
                        let payload_header = line.windows(7).any(|part| part == b"\"id\":3,");
                        if let Some(pause) = pause.take_if(|_| payload_header) {
                            pause.started.send(()).map_err(|error| error.to_string())?;
                            pause.resume.recv_timeout(FRAME_WAIT).map_err(|error| {
                                format!("waiting for the host to resume reading: {error}")
                            })?;
                        }
                    }
                    if !line.ends_with(b"\n") {
                        stdout
                            .read_until(b'\n', &mut line)
                            .map_err(|error| format!("reading SDK stdout: {error}"))?;
                    }
                    if line.is_empty() {
                        return Ok(None);
                    }
                    if !line.ends_with(b"\n") {
                        return Err("unterminated SDK frame".to_owned());
                    }
                    let frame: Value = serde_json::from_slice(&line)
                        .map_err(|error| format!("invalid SDK frame: {error}"))?;
                    if !valid_native_frame(&frame) {
                        return Err(format!("invalid SDK frame fields: {frame}"));
                    }
                    inspect(
                        std::str::from_utf8(&line)
                            .map_err(|error| format!("SDK frame is not UTF-8: {error}"))?
                            .trim_end_matches('\n'),
                    );
                    if frames.send(Ok(Some(frame))).is_err() {
                        return Ok(None);
                    }
                }
            };
            drop(frames.send(read_frames()));
        });
        Self(receiver)
    }

    /// The next frame that is not an event; the events before it go to `events`.
    pub(super) fn next_past_events_until(
        &self,
        events: &mut Vec<Value>,
        deadline: Instant,
    ) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        loop {
            let frame = self.next_until(deadline)?;
            if frame["type"] != "event" {
                return Ok(frame);
            }
            events.push(frame["event"]["event"].clone());
        }
    }

    /// Every frame until the worker closes stdout or reaches the deadline.
    pub(super) fn rest(&self, deadline: Instant) -> Result<Vec<Value>, String> {
        let mut frames = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match self.0.recv_timeout(left) {
                Ok(Ok(Some(frame))) => frames.push(frame),
                Ok(Ok(None)) => return Ok(frames),
                Ok(Err(error)) => return Err(error),
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err("SDK stdout reader exited before reporting EOF".into());
                },
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break,
            }
        }
        Err(format!(
            "the worker did not finish after {} frames",
            frames.len()
        ))
    }
}

fn valid_native_frame(frame: &Value) -> bool {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    let valid_id = || {
        frame["id"]
            .as_u64()
            .is_some_and(|id| (1..=MAX_SAFE_INTEGER).contains(&id))
    };
    match frame["type"].as_str() {
        Some("ready") => {
            frame["run_id"].is_string()
                && frame["version"].is_string()
                && frame.get("capabilities").is_none_or(|value| {
                    value
                        .as_array()
                        .is_some_and(|items| items.iter().all(Value::is_string))
                })
        },
        Some("refused") => frame["kind"].is_string() && frame["message"].is_string(),
        Some("started") => true,
        Some("event") => {
            let event = &frame["event"];
            event["schema_version"]
                .as_u64()
                .is_some_and(|v| v <= MAX_SAFE_INTEGER)
                && event["seq"].as_u64().is_some_and(|v| v <= MAX_SAFE_INTEGER)
                && event["timestamp"].is_string()
                && event["event"]["type"].is_string()
        },
        Some("reply") => valid_id() && frame["ok"].is_boolean() && frame.get("value").is_some(),
        Some("tool_call") => {
            valid_id()
                && frame["tool"].is_string()
                && frame["args"].is_object()
                && frame["agent_node_id"].is_string()
        },
        Some("delta") => {
            valid_id()
                && frame["node_id"].is_string()
                && frame["kind"] == "text"
                && frame["text"].is_string()
        },
        Some("hook") => {
            frame["id"].is_u64()
                && frame["hook"].is_string()
                && frame["node_id"].is_string()
                && frame["agent_name"].is_string()
                && frame["depth"].is_u64()
                && frame["iteration"].is_u64()
        },
        Some("finished") => match frame["ok"].as_bool() {
            Some(true) => true,
            Some(false) => frame["error"].is_string(),
            None => false,
        },
        _ => false,
    }
}
