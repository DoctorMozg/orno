//! Serialized SDK stdout frame and deadline-aware non-blocking write loop.

use std::io::{self, Write};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use orno_core::tool::CallbackHub;
use serde::Serialize;
use tokio::time::Instant;

use super::sdk_stdout;
use super::shared::STDOUT_RETRY_INTERVAL;

pub(super) fn open_stdout() -> io::Result<impl Write> {
    sdk_stdout::open()
}

pub(in crate::commands::run) struct StdoutFrame {
    pub(super) line: Vec<u8>,
    gate: FrameGate,
}

pub(in crate::commands::run) enum FrameGate {
    None,
    Callback { id: u64, hub: Arc<CallbackHub> },
}

pub(in crate::commands::run) fn stdout_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "SDK stdout remained backpressured at the run's wall_clock deadline",
    )
}

impl StdoutFrame {
    pub(in crate::commands::run) fn new(line: Vec<u8>, gate: FrameGate) -> Self {
        Self { line, gate }
    }

    pub(in crate::commands::run) fn json(
        message: &impl Serialize,
        gate: FrameGate,
    ) -> serde_json::Result<Self> {
        let mut line = serde_json::to_vec(message)?;
        line.push(b'\n');
        Ok(Self::new(line, gate))
    }

    pub(in crate::commands::run) fn len(&self) -> usize {
        self.line.len()
    }

    pub(super) fn write_step(
        &self,
        offset: usize,
        write: impl FnOnce() -> io::Result<usize>,
    ) -> io::Result<Option<usize>> {
        let result = if offset > 0 {
            write().map(Some)
        } else {
            match &self.gate {
                FrameGate::Callback { id, hub } => hub.try_start_frame(*id, write),
                FrameGate::None => write().map(Some),
            }
        };
        match result {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(Some(0))
            },
            other => other,
        }
    }

    pub(in crate::commands::run) fn write_to(
        &self,
        stdout: &mut impl Write,
        run_deadline: &OnceLock<Instant>,
        wait: impl FnMut(Duration),
    ) -> io::Result<bool> {
        self.write_with_clock(stdout, run_deadline, wait, Instant::now)
    }

    pub(super) fn write_with_clock(
        &self,
        stdout: &mut impl Write,
        run_deadline: &OnceLock<Instant>,
        mut wait: impl FnMut(Duration),
        now: impl Fn() -> Instant,
    ) -> io::Result<bool> {
        let bytes = &self.line;
        let mut offset = 0;
        let mut waited = false;
        let expired = || {
            run_deadline
                .get()
                .is_some_and(|deadline| now() >= *deadline)
        };
        while offset < bytes.len() {
            let starting_callback = offset == 0 && matches!(self.gate, FrameGate::Callback { .. });
            let write = || {
                // This check runs under the hub lock for a callback's first byte.
                if expired() {
                    if starting_callback {
                        return Ok(0);
                    }
                    if waited || offset > 0 {
                        return Err(stdout_timeout());
                    }
                }
                stdout.write(&bytes[offset..])
            };
            match self.write_step(offset, write)? {
                None => return Ok(false),
                Some(0) if starting_callback && expired() => return Ok(false),
                // A Windows byte pipe can report a successful write of zero bytes when full.
                Some(0) => {
                    let now = now();
                    let mut retry_at = now + STDOUT_RETRY_INTERVAL;
                    if let Some(deadline) = run_deadline.get() {
                        retry_at = retry_at.min(*deadline);
                    }
                    waited = true;
                    if retry_at > now {
                        wait(retry_at - now);
                    }
                },
                Some(written) => offset += written,
            }
        }
        Ok(true)
    }
}
