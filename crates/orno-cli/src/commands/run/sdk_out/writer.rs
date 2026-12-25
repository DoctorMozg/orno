//! Background `orno-sdk-stdout` writer thread loop and exit guard.

use std::io::{self, Write};
use std::sync::{Condvar, Mutex, PoisonError};
use std::thread;

use super::{OutQueue, QueuedFrame, QueuedFrames, WriterState, mark_broken_locked};

pub(super) struct WriterExitGuard<'a> {
    pub(super) lines: Option<&'a Mutex<OutQueue>>,
    pub(super) condvar: &'a Condvar,
    pub(super) state: &'a WriterState,
}

impl Drop for WriterExitGuard<'_> {
    fn drop(&mut self) {
        if let Some(lines) = self.lines.take() {
            let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
            queue.writer_alive = false;
            mark_broken_locked(&mut queue, self.state, self.condvar);
        }
    }
}

pub(super) fn write_lines<W: Write>(
    mut writer: W,
    lines: &Mutex<OutQueue>,
    condvar: &Condvar,
    state: &WriterState,
) {
    loop {
        let batch = {
            let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
            while queue.buf.is_empty() && !queue.closed_clean && !queue.broken {
                queue = condvar.wait(queue).unwrap_or_else(PoisonError::into_inner);
            }
            if queue.broken || (queue.closed_clean && queue.buf.is_empty()) {
                queue.writer_alive = false;
                condvar.notify_all();
                return;
            }
            queue.buf.pop_front()
        };
        let Some(batch) = batch else {
            continue;
        };
        write_batch(&mut writer, batch, lines, condvar, state);
    }
}

fn write_batch<W: Write>(
    writer: &mut W,
    batch: QueuedFrames,
    lines: &Mutex<OutQueue>,
    condvar: &Condvar,
    state: &WriterState,
) {
    for QueuedFrame {
        frame,
        _event,
        written,
    } in batch.into_frames().into_iter().flatten()
    {
        let result = if state.is_broken() {
            Err(io::ErrorKind::BrokenPipe.into())
        } else {
            frame
                .write_to(writer, &state.deadline, thread::sleep)
                .and_then(|wrote| {
                    if wrote {
                        // The platform stdout handles are unbuffered.
                        writer.flush()?;
                    }
                    Ok(wrote)
                })
        };
        if let Err(error) = &result {
            let first = {
                let mut queue = lines.lock().unwrap_or_else(PoisonError::into_inner);
                mark_broken_locked(&mut queue, state, condvar)
            };
            if first {
                let diagnostic = if error.kind() == io::ErrorKind::TimedOut {
                    "SDK stdout drain timed out"
                } else {
                    "writing SDK stdout failed; dropping the rest of the stream"
                };
                tracing::warn!(target: "orno::commands::run::sdk_out", %error, message = diagnostic);
            }
        }
        state.release(frame.len());
        if let Some(receipt) = written {
            drop(receipt.send(result));
        }
    }
}
