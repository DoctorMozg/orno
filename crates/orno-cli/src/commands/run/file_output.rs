//! Isolated file-mode stdout sink with bounded terminal flush grace.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use orno_core::agent::CancelSignal;
use orno_core::events::{Event, EventSink, StreamingSink};
use tokio::runtime::{Builder, Runtime};

const FILE_TERMINAL_GRACE: Duration = Duration::from_secs(2);

pub(super) struct FileOutput {
    sink: StreamingSink,
    runtime: Option<Runtime>,
    terminal_timed_out: AtomicBool,
    shutdown: CancelSignal,
}

impl FileOutput {
    pub(super) fn stdout(shutdown: CancelSignal) -> std::io::Result<Self> {
        Ok(Self {
            sink: StreamingSink::stdout(),
            runtime: Some(Builder::new_current_thread().build()?),
            terminal_timed_out: AtomicBool::new(false),
            shutdown,
        })
    }

    pub(super) fn streaming_sink(&self) -> &StreamingSink {
        &self.sink
    }

    pub(super) fn terminal_timed_out(&self) -> bool {
        self.terminal_timed_out.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl EventSink for FileOutput {
    async fn record(&self, event: Event) {
        let terminal = matches!(event, Event::RunFinished { .. });
        let mut record = pin!(self.sink.record(event));
        let write = poll_fn(|cx| {
            // StreamingSink starts its blocking writer on the runtime that polls it.
            let _entered = self.runtime.as_ref().expect("stdout runtime").enter();
            record.as_mut().poll(cx)
        });
        if terminal {
            let shutdown_grace = async {
                self.shutdown.cancelled().await;
                tokio::time::sleep(FILE_TERMINAL_GRACE).await;
            };
            tokio::select! {
                biased;
                () = write => {},
                () = shutdown_grace => {
                    self.terminal_timed_out.store(true, Ordering::Relaxed);
                    tracing::warn!(
                        target: "orno::commands::run::mcp",
                        "timed out publishing the file run terminal event"
                    );
                }
            }
        } else {
            write.await;
        }
    }
}

impl Drop for FileOutput {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // An open stdout pipe may still have a writer blocked in the OS.
            runtime.shutdown_background();
        }
    }
}
