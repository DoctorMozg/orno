//! Isolate file-mode stdout and translate MCP startup failures into lifecycle events.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use orno_core::agent::CancelSignal;
use orno_core::events::{Event, EventSink, ORNO_VERSION, RunFailure, RunUsage, StreamingSink};
use orno_core::execution::{PreparedRun, RunPreparationError};
#[cfg(all(test, unix))]
use orno_core::mcp::{McpSessionPool, McpSessionStartError};
use tokio::runtime::{Builder, Runtime};

use super::sdk_out::STDOUT_DRAIN_GRACE;
use crate::commands::{Interrupted, emit_interrupted};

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
                    tracing::warn!("timed out publishing the file run terminal event");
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

pub(super) async fn check_startup_output(
    run: PreparedRun,
    streaming_sink: Option<&StreamingSink>,
) -> anyhow::Result<PreparedRun> {
    if streaming_sink.is_some_and(StreamingSink::is_broken) {
        if let Err(error) = run.shutdown().await {
            tracing::error!(%error, "recording finalization failed");
        }
        anyhow::bail!(super::js::STREAM_WRITE_FAILED);
    }
    Ok(run)
}

pub(super) async fn report_startup_interrupt(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    signal: Interrupted,
) -> Interrupted {
    publish_startup_events(emit_interrupted(sink, run_id, false, Vec::new())).await;
    signal
}

async fn publish_startup_events(events: impl Future<Output = ()>) {
    if tokio::time::timeout(STDOUT_DRAIN_GRACE, events)
        .await
        .is_err()
    {
        tracing::warn!("timed out publishing terminal MCP startup events");
    }
}

pub(super) async fn report_startup_failure(
    sink: &Arc<dyn EventSink>,
    run_id: &str,
    error: RunPreparationError,
) -> anyhow::Error {
    if let RunPreparationError::Mcp { server, reason, .. } = &error {
        publish_startup_events(async {
            sink.record(Event::RunStarted {
                run_id: run_id.to_owned(),
                orno_version: ORNO_VERSION.to_owned(),
            })
            .await;
            sink.record(Event::RunFinished {
                run_id: run_id.to_owned(),
                ok: false,
                failed_nodes: Vec::new(),
                output: None,
                error: Some(RunFailure::McpServerFailed {
                    server: server.clone(),
                    reason: reason.clone(),
                }),
                kept_worktrees: Vec::new(),
                usage: RunUsage::default(),
            })
            .await;
        })
        .await;
    }
    error.into()
}

#[cfg(all(test, unix))]
mod tests {
    use std::net::Shutdown;
    use std::os::unix::net::UnixStream;
    use std::path::Path;
    use std::time::Duration;

    use orno_core::events::{InMemorySink, Redactor};
    use orno_core::mcp::McpSessionConfig;
    use orno_core::pipeline::PipelineSpec;
    use serde_json::json;
    use tokio::time::Instant;

    use super::*;
    use crate::commands::run::sdk_out::SdkOut;

    const DISCOVERY_SERVER: &str = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"first","version":"1"}}
    elif request["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":request["id"],"result":result}), flush=True)
"#;

    fn startup_plan(entered: &Path) -> PipelineSpec {
        PipelineSpec::from_plan_value(
            json!({
                "budget":{"max_agent_calls":1,"timeout_secs":60},
                "agents":{"a":{
                    "provider":"openai","model":"fixture",
                    "allowed_tools":["mcp.first.*","mcp.pending.*"],
                    "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                              "max_subagent_depth":0,"allow_mutations":true,"allow_network":true}
                }},
                "mcp_servers":{
                    "first":{"transport":"stdio","command":["python3","-c",DISCOVERY_SERVER]},
                    "pending":{"transport":"stdio","command":["sh","-c",
                        "read -r line && touch \"$1\" && exec sleep 60", "mcp", entered]}
                }
            }),
            &[],
        )
        .expect("valid MCP fixture plan")
    }

    #[tokio::test]
    async fn file_mode_broken_stdout_at_pool_handoff_refuses_script_and_drains() {
        let dir = tempfile::tempdir().unwrap();
        let mut spec = startup_plan(&dir.path().join("initializing"));
        spec.mcp_servers.remove("pending");
        spec.agents
            .get_mut("a")
            .unwrap()
            .allowed_tools
            .retain(|tool| tool != "mcp.pending.*");
        let events = Arc::new(InMemorySink::new());
        let (host, writer) = UnixStream::pair().unwrap();
        let stream = StreamingSink::new(Box::new(writer));
        let run = orno_core::execution::RunBuilder::new(
            spec,
            events.clone(),
            Arc::new(Redactor::default()),
        )
        .preflight(&Default::default())
        .unwrap()
        .start(
            orno_core::execution::RunBindings {
                run_id: "run_fixture".into(),
                env: Default::default(),
                clock_ms: 0.0,
                started_at: Instant::now(),
                tape: Default::default(),
            },
            std::future::pending(),
        )
        .await
        .unwrap();

        // Model the writer acknowledgement arriving before the next cancellation poll.
        host.shutdown(Shutdown::Read).unwrap();
        stream.record(events.snapshot().pop().unwrap().event).await;
        assert!(stream.is_broken());
        let result = check_startup_output(run, Some(&stream)).await;
        assert_eq!(
            result
                .err()
                .expect("file script must be refused")
                .to_string(),
            crate::commands::run::js::STREAM_WRITE_FAILED
        );
        assert!(matches!(
            events.snapshot().last().unwrap().event,
            Event::McpServerExited { .. }
        ));
    }

    #[tokio::test]
    async fn broken_sdk_stdout_cancels_pending_handshake_and_drains_started_sessions() {
        if !std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            assert!(
                std::env::var_os("CI").is_none(),
                "python3 is required in CI"
            );
            return;
        }
        let directory = tempfile::tempdir().expect("fixture directory");
        let entered = directory.path().join("initializing");
        let mut spec = startup_plan(&entered);
        let events = Arc::new(InMemorySink::new());
        let (host, writer) = UnixStream::pair().expect("stdout socket pair");
        let out = SdkOut::new(writer, 1024).expect("start writer");
        let mut launch = pin!(McpSessionPool::start(
            &mut spec,
            McpSessionConfig {
                run_id: "run_fixture".into(),
                started_at: Instant::now(),
                sink: events.clone(),
                redactor: Arc::new(Redactor::default()),
                body_excerpt_max_bytes: 1024,
                metadata_only: false,
            },
            out.broken()
        ));
        let pending = async {
            while !entered.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = &mut launch => panic!("startup returned early: {:?}", result.err()),
            result = tokio::time::timeout(Duration::from_secs(5), pending) => {
                result.expect("second server receives initialize");
            }
        }

        host.shutdown(Shutdown::Read).expect("close SDK stdout");
        out.enqueue(br#"{"type":"event"}"#.to_vec());
        let result = tokio::time::timeout(Duration::from_secs(7), &mut launch)
            .await
            .expect("broken stdout cancels the pending handshake");
        assert!(matches!(result, Err(McpSessionStartError::Cancelled)));

        let shutdowns: Vec<_> = events
            .snapshot()
            .into_iter()
            .filter_map(|entry| match entry.event {
                Event::McpServerShuttingDown { server, .. } => Some(("shutdown", server)),
                Event::McpServerExited { server, .. } => Some(("exit", server)),
                _ => None,
            })
            .collect();
        assert_eq!(
            shutdowns,
            [("shutdown", "first".into()), ("exit", "first".into())]
        );
    }
}
