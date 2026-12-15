//! Shell node executor. Spawns a child via `tokio::process::Command`
//! and captures `stdout`, `stderr`, and `exit_code` into the node
//! response payload. No shell is interposed; `command` is the
//! program name, `args` are argv entries.
//!
//! Output capture is **bounded**: each of `stdout` and `stderr` is
//! streamed into an in-memory buffer capped at
//! `RunnerConfig.max_node_output_bytes` (default 8 MiB). A child that
//! produces more than the cap on either stream has the captured prefix
//! retained and an [`Event::NodeOutputTruncated`] envelope emitted; the
//! child is allowed to keep running so it does not block on a full PIPE
//! buffer (the overflow is drained to `/dev/null`). This is the only
//! built-in defense against a node that prints unbounded output.

#[cfg(all(test, unix, not(feature = "sandbox")))]
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tokio::process::Command;
use tracing::{instrument, warn};

use crate::error::{NodeError, SandboxError};
use crate::events::{Event, EventSink, Redactor};
#[cfg(all(test, unix, not(feature = "sandbox")))]
use crate::sandbox::Bwrap;
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxBackend, SandboxSpec, probe_fs, require_prepared};
use crate::util::child_env;
use crate::util::child_guard::{
    CaptureOptions, ChildGuard, Collected, Finished, StreamCapture, signal_from_status,
};

use super::{NodeExecutor, NodeRequest, NodeResponse, ShellNodeRequest};

/// Default per-stream capture cap; `RunnerConfig::default()` reuses it so a
/// `ShellExecutor` built without a config matches a configured run.
pub const DEFAULT_MAX_NODE_OUTPUT_BYTES: usize = 8 * 1024 * 1024;

/// Captured streams and termination status of a shell request.
#[derive(Debug)]
pub struct ShellOutput {
    /// Captured standard output.
    pub stdout: String,
    /// Captured standard error.
    pub stderr: String,
    /// Exit code when the command exited normally.
    pub exit_code: Option<i64>,
    /// The signal that ended the command, when reported by the platform.
    pub signal: Option<i32>,
    /// Whether the shell request reached its timeout.
    pub timed_out: bool,
}

/// [`NodeExecutor`] for shell calls: runs the command with a
/// scrubbed environment and captures each output stream up to a cap.
#[derive(Clone)]
pub struct ShellExecutor {
    /// Per-stream capture cap. Shared with the runner's
    /// `max_node_output_bytes` so the wire envelope's `cap_bytes` and
    /// the executor's actual cap agree.
    cap: usize,
    /// Where [`Event::NodeOutputTruncated`] envelopes go. The
    /// `Default` impl uses an `InMemorySink` so unit tests that do not
    /// care about events still construct a `ShellExecutor` cheaply;
    /// the production wiring in the `orno` binary passes the run's shared
    /// sink so truncation envelopes interleave with the rest of the
    /// run's stream.
    sink: Arc<dyn EventSink>,
    /// The run's secret redactor; captured output is redacted before it
    /// is bounded so a secret straddling the cap cannot leak a prefix.
    redactor: Arc<Redactor>,
    private_capture: bool,
    /// Wraps requests that carry a `sandbox`. `None`, or a build without the
    /// `sandbox` feature, makes such a request fail instead of running unconfined.
    backend: Option<Arc<dyn SandboxBackend>>,
}

impl std::fmt::Debug for ShellExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Sink is a trait object with no useful Debug — name the field
        // and skip the value so the formatter does not panic and logs
        // stay readable.
        f.debug_struct("ShellExecutor")
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

impl Default for ShellExecutor {
    fn default() -> Self {
        Self {
            cap: DEFAULT_MAX_NODE_OUTPUT_BYTES,
            sink: Arc::new(crate::events::InMemorySink::new()),
            redactor: Arc::new(Redactor::default()),
            private_capture: false,
            backend: None,
        }
    }
}

impl ShellExecutor {
    /// Construct an executor wired to a real sink, cap and redactor. The
    /// CLI uses this so the run-wide sink receives `NodeOutputTruncated`
    /// envelopes alongside the rest of the lifecycle stream.
    #[must_use]
    pub fn with_config(sink: Arc<dyn EventSink>, cap: usize, redactor: Arc<Redactor>) -> Self {
        Self {
            cap,
            sink,
            redactor,
            private_capture: false,
            backend: None,
        }
    }

    /// Let requests that carry a `sandbox` run through this backend.
    #[must_use]
    pub fn with_sandbox(mut self, backend: Option<Arc<dyn SandboxBackend>>) -> Self {
        self.backend = backend;
        self
    }

    /// Keep the complete original streams for the host boundary and omit
    /// incomplete or undecodable content as soon as capture ends.
    #[must_use]
    pub fn with_private_capture(mut self, enabled: bool) -> Self {
        self.private_capture = enabled;
        self
    }

    /// Redact one captured stream. Only output that overflowed the cap is
    /// bounded, so a lossy-decoded but complete capture is never cut
    /// without a matching `NodeOutputTruncated`.
    fn finish_stream(&self, stream: &StreamCapture) -> String {
        let buf = &stream.prefix.bytes;
        let total = stream.prefix.total;
        if self.private_capture {
            if total > self.cap || !stream.is_complete() {
                return "[output omitted: incomplete capture]".to_string();
            }
            return std::str::from_utf8(buf)
                .unwrap_or("[output omitted: invalid UTF-8]")
                .to_string();
        }
        let text = String::from_utf8_lossy(buf);
        if total > self.cap {
            self.redactor.redact_capped(&text, self.cap)
        } else {
            self.redactor.redact(&text).into_owned()
        }
    }

    /// A sandboxed child starts in its declared cwd or the process's cwd.
    async fn sandboxed_command(
        &self,
        id: &str,
        spec: SandboxSpec,
        launch: Launch,
    ) -> Result<Command, NodeError> {
        let fail = |source: SandboxError| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(source),
        };
        let backend = require_prepared(self.backend.as_ref()).map_err(fail)?;
        tokio::task::spawn_blocking(move || {
            let cwd = match launch.cwd {
                Some(dir) => dir,
                None => {
                    probe_fs!(Probe::ShellCwdFallback, in Some(&spec), std::env::current_dir())?
                },
            };
            backend
                .wrap(&spec, &cwd, &launch.command, &launch.args)
                .map_err(|error| Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
        })
        .await
        .map_err(|source| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(source),
        })?
        .map_err(|source| NodeError::Execution {
            id: id.to_string(),
            source,
        })
    }

    /// Warn and emit one `NodeOutputTruncated` for an overflowed pipe.
    async fn emit_truncation(&self, run_id: &str, id: &str, stream: &str, total: usize) {
        let cap = self.cap;
        warn!(
            node.id = %id,
            stream = stream,
            total_bytes = total,
            cap_bytes = cap,
            "shell node output truncated to cap",
        );
        self.sink
            .record(Event::NodeOutputTruncated {
                run_id: run_id.to_string(),
                node_id: id.to_string(),
                node_kind: "cmd".to_string(),
                stream: stream.to_string(),
                total_bytes: total as u64,
                cap_bytes: cap as u64,
            })
            .await;
    }
}

/// What a sandboxed child runs, and where it starts.
struct Launch {
    command: String,
    args: Vec<String>,
    cwd: Option<std::path::PathBuf>,
}

pub(crate) struct PreparedShell {
    cmd: Command,
    stdin: Option<String>,
    pub(crate) timeout: Option<std::time::Duration>,
}

#[async_trait]
impl NodeExecutor for ShellExecutor {
    async fn execute(
        &self,
        run_id: &str,
        id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Shell(req) = req else {
            return Err(NodeError::Execution {
                id: id.to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "ShellExecutor received non-shell NodeRequest",
                )
                .into(),
            });
        };

        let result = self.run_shell(run_id, id, req).await?;
        let mut output = json!({
            "stdout": result.stdout,
            "stderr": result.stderr,
            "exit_code": result.exit_code,
            "signal": result.signal,
        });
        if result.timed_out {
            output["timed_out"] = json!(true);
        }
        Ok(NodeResponse {
            node_id: id.to_string(),
            output,
        })
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        Self::run_shell(self, run_id, id, req).await
    }
}

impl ShellExecutor {
    /// Run a shell request, keeping captured output on exit, signal or timeout.
    ///
    /// Errors: [`NodeError::Execution`] when the command cannot be launched or captured.
    #[instrument(
        name = "execute",
        skip(self, req),
        fields(node.id = %id, node.kind = "shell", pipeline.run_id = %run_id),
    )]
    pub async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        let prepared = self.prepare(id, req).await?;
        self.run_prepared(run_id, id, prepared).await
    }

    pub(crate) async fn prepare(
        &self,
        id: &str,
        req: ShellNodeRequest,
    ) -> Result<PreparedShell, NodeError> {
        let ShellNodeRequest {
            command,
            args,
            stdin,
            env,
            timeout,
            sandbox,
            cwd,
        } = req;
        let sandboxed = sandbox.is_some();
        let mut cmd = if let Some(spec) = sandbox {
            self.sandboxed_command(id, spec, Launch { command, args, cwd })
                .await?
        } else {
            let mut plain = Command::new(&command);
            plain.args(&args);
            if let Some(dir) = &cwd {
                plain.current_dir(dir);
            }
            plain
        };

        child_env::scrub(&mut cmd, sandboxed);
        for (k, v) in &env {
            cmd.env(k, v);
        }

        Ok(PreparedShell {
            cmd,
            stdin,
            timeout,
        })
    }

    pub(crate) async fn run_prepared(
        &self,
        run_id: &str,
        id: &str,
        PreparedShell {
            mut cmd,
            stdin,
            timeout,
        }: PreparedShell,
    ) -> Result<ShellOutput, NodeError> {
        // stdin is null unless the node declares a payload, so a child
        // reading stdin cannot hang the pipeline in CI. `ChildGuard` owns
        // process-group cleanup and the output readers.
        let to_node_err = |e: std::io::Error| NodeError::Execution {
            id: id.to_string(),
            source: Box::new(e),
        };
        let cap = self.cap;
        // Capture past the cap by the longest secret pattern so a secret
        // starting before the cap is seen whole when the stream is redacted.
        let window = cap.saturating_add(self.redactor.max_secret_len());
        let finished = ChildGuard::spawn(&mut cmd, stdin)
            .map_err(to_node_err)?
            .run_with_capture(
                window,
                timeout,
                CaptureOptions {
                    require_natural_eof: self.private_capture,
                    ..CaptureOptions::default()
                },
            )
            .await
            .map_err(to_node_err)?;
        let (status, stdout, stderr) = match finished {
            Finished::Exited(Collected {
                status,
                stdout,
                stderr,
                stdin_error,
            }) => {
                // A broken pipe is expected whenever the child exits before
                // consuming everything (e.g. `head`); the exit code tells the
                // real story.
                match stdin_error {
                    Some(err) if err.kind() == std::io::ErrorKind::BrokenPipe => {
                        warn!(node.id = %id, "child closed stdin before full payload written");
                    },
                    Some(err) => warn!(node.id = %id, error = %err, "stdin writer failed"),
                    None => {},
                }
                (Some(status), stdout, stderr)
            },
            Finished::TimedOut { stdout, stderr } => (None, stdout, stderr),
        };
        for (stream, captured) in [("stdout", &stdout), ("stderr", &stderr)] {
            let total = captured.prefix.total;
            if total > cap {
                self.emit_truncation(run_id, id, stream, total).await;
            }
        }

        let timed_out = status.is_none();
        if timed_out {
            // The runner reports the timeout while keeping the captured output.
            warn!(node.id = %id, "shell node timed out; returning captured output");
        }
        Ok(ShellOutput {
            stdout: self.finish_stream(&stdout),
            stderr: self.finish_stream(&stderr),
            exit_code: status.and_then(|status| status.code()).map(i64::from),
            signal: status.and_then(signal_from_status),
            timed_out,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    use std::collections::BTreeMap;

    use crate::events::{InMemorySink, Redactor};
    use crate::pipeline::{AgentPolicy, OnHistoryOverflow};

    fn test_policy() -> AgentPolicy {
        AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 0,
            max_output_tokens: None,
            max_cost_usd: None,
            max_tool_calls: 0,
            max_subagent_depth: 0,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            max_parse_retries: 0,
            on_tool_denied: Default::default(),
            on_unknown_tool: Default::default(),
            max_output_corrections: None,
            on_iteration_limit: Default::default(),
            roots: Vec::new(),
            search: Default::default(),
            bash_env: Default::default(),
            max_message_history_bytes: None,
            on_history_overflow: OnHistoryOverflow::Truncate,
            unconfined_shell: false,
            sandbox: None,
        }
    }

    #[tokio::test]
    async fn echoes_stdout() {
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "echo".to_string(),
            args: vec!["hi".to_string()],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "test_node", req).await.unwrap();

        assert_eq!(resp.node_id, "test_node");
        let stdout = resp.output["stdout"].as_str().unwrap();
        assert!(
            stdout.contains("hi"),
            "stdout should contain 'hi': {stdout:?}"
        );
        assert_eq!(resp.output["exit_code"], json!(0));
    }

    // `false` is a POSIX utility; Windows has no equivalent builtin that
    // is guaranteed on PATH, so we gate this to unix.
    #[cfg(unix)]
    #[tokio::test]
    async fn captures_non_zero_exit() {
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "false".to_string(),
            args: Vec::new(),
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec
            .execute("run_test", "fail_node", req)
            .await
            .expect("execute should return Ok on non-zero exit");

        let code = resp.output["exit_code"].as_i64().expect("exit_code is i64");
        assert_ne!(
            code, 0,
            "exit_code for `false` should be non-zero: got {code}"
        );
    }

    #[tokio::test]
    async fn agent_request_rejected_as_execution_error() {
        // Defensive regression guard: if a runner bug ever routes an
        // agent payload into the shell executor, `execute` must return
        // NodeError::Execution (carrying the node id) rather than panic
        // or silently spawn something.
        use super::super::AgentNodeRequest;
        let exec = ShellExecutor::default();
        let req = NodeRequest::Agent(Box::new(AgentNodeRequest {
            agent: "x".to_string(),
            initial_prompt: String::new(),
            history: Vec::new(),
            system: None,
            provider: "openai".into(),
            model: "gpt-5".into(),
            effort: None,
            policy: test_policy(),
            allowed_tools: Vec::new(),
            output_schema: None,
            endpoint: None,
            price: None,
            parent_budget: None,
            deadline: None,
            workspace: None,
            controls: crate::node::CallControls::default(),
        }));

        let err = exec
            .execute("run_test", "wrong_kind", req)
            .await
            .expect_err("agent request must be rejected");

        match err {
            NodeError::Execution { id, source: _ } => {
                assert_eq!(id, "wrong_kind");
            },
            other => panic!("expected NodeError::Execution, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unknown_program_is_execution_error() {
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "definitely-not-a-real-program-xyz-12345".to_string(),
            args: Vec::new(),
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let err = exec
            .execute("run_test", "unknown", req)
            .await
            .expect_err("spawn failure should return Err");

        match err {
            NodeError::Execution { id, source: _ } => {
                assert_eq!(id, "unknown");
            },
            other => panic!("expected NodeError::Execution, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_content_is_piped_to_child() {
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "cat".to_string(),
            args: Vec::new(),
            stdin: Some("hello over stdin\n".to_string()),
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "cat_node", req).await.unwrap();

        assert_eq!(resp.output["stdout"], json!("hello over stdin\n"));
        assert_eq!(resp.output["exit_code"], json!(0));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_none_matches_prior_null_behavior() {
        // Regression guard for the pre-stdin contract: `None` must keep
        // stdin closed. Reading stdin of a null pipe returns EOF
        // immediately, so cat exits cleanly with empty stdout.
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "cat".to_string(),
            args: Vec::new(),
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "cat_node", req).await.unwrap();

        assert_eq!(resp.output["stdout"], json!(""));
        assert_eq!(resp.output["exit_code"], json!(0));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_large_payload_does_not_deadlock() {
        // A payload larger than a typical pipe buffer (64 KiB on Linux,
        // 16 KiB on macOS) would deadlock if we wrote stdin inline and
        // the child produced stdout faster than we consumed it. The
        // concurrent writer task exists to prevent exactly this.
        let payload = "A".repeat(256 * 1024);
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "cat".to_string(),
            args: Vec::new(),
            stdin: Some(payload.clone()),
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "big", req).await.unwrap();

        assert_eq!(resp.output["exit_code"], json!(0));
        assert_eq!(
            resp.output["stdout"].as_str().unwrap().len(),
            payload.len(),
            "round-trip size must match"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_broken_pipe_is_tolerated() {
        // `head -c 4` consumes four bytes and exits; the rest of our
        // stdin write fails with EPIPE. That failure must not bubble
        // up as a NodeError — the child's own exit status is the
        // source of truth.
        let exec = ShellExecutor::default();
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "head".to_string(),
            args: vec!["-c".to_string(), "4".to_string()],
            stdin: Some("A".repeat(256 * 1024)),
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "head_node", req).await.unwrap();

        assert_eq!(resp.output["exit_code"], json!(0));
        assert_eq!(resp.output["stdout"], json!("AAAA"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdout_capped_at_max_node_output_bytes_emits_truncation_event() {
        // Pinned cap (16 KiB) chosen to keep the test fast — the child
        // produces ~64 KiB of stdout, comfortably above the cap and
        // well above the read-chunk size so the truncation branch
        // executes inside the loop, not at EOF.
        let cap = 16 * 1024;
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

        // `yes A | head -c 65536` produces deterministic, easily
        // verifiable bytes without depending on /dev/urandom or shell
        // tricks. Wrapped in `sh -c` so the pipeline runs in a single
        // child process tree.
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "sh".to_string(),
            args: vec!["-c".to_string(), "yes A | head -c 65536".to_string()],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "noisy", req).await.unwrap();

        // Captured stdout is exactly the cap (UTF-8 boundary check is
        // a no-op since 'A' is single-byte). The exit code is 0
        // because `head` ends the pipeline cleanly.
        assert_eq!(
            resp.output["stdout"].as_str().unwrap().len(),
            cap,
            "captured stdout must be truncated to cap",
        );
        assert_eq!(resp.output["exit_code"], json!(0));

        // One NodeOutputTruncated envelope, stream=stdout,
        // total_bytes=64 KiB, cap=16 KiB.
        let envs = sink.snapshot();
        let trunc = envs
            .iter()
            .filter_map(|e| match &e.event {
                Event::NodeOutputTruncated {
                    node_id,
                    node_kind,
                    stream,
                    total_bytes,
                    cap_bytes,
                    ..
                } => Some((
                    node_id.clone(),
                    node_kind.clone(),
                    stream.clone(),
                    *total_bytes,
                    *cap_bytes,
                )),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(trunc.len(), 1, "exactly one truncation event: {envs:?}");
        let (node_id, node_kind, stream, captured, cap_reported) = &trunc[0];
        assert_eq!(node_id, "noisy");
        assert_eq!(node_kind, "cmd", "same kind as node_started for a command");
        assert_eq!(stream, "stdout");
        assert_eq!(*captured, 65536, "total_bytes must echo total");
        assert_eq!(*cap_reported, cap as u64);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stderr_capped_independently_from_stdout() {
        // Each stream has its own cap budget — a noisy stderr must not
        // prevent stdout from being captured up to the same cap.
        let cap = 8 * 1024;
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

        // 32 KiB of stdout + 32 KiB of stderr, both above the 8 KiB cap.
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "sh".to_string(),
            args: vec![
                "-c".to_string(),
                "yes O | head -c 32768; yes E | head -c 32768 1>&2".to_string(),
            ],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "both", req).await.unwrap();

        assert_eq!(resp.output["stdout"].as_str().unwrap().len(), cap);
        assert_eq!(resp.output["stderr"].as_str().unwrap().len(), cap);

        let envs = sink.snapshot();
        let streams: Vec<String> = envs
            .iter()
            .filter_map(|e| match &e.event {
                Event::NodeOutputTruncated { stream, .. } => Some(stream.clone()),
                _ => None,
            })
            .collect();
        assert!(streams.contains(&"stdout".to_string()));
        assert!(streams.contains(&"stderr".to_string()));
        assert_eq!(streams.len(), 2, "one envelope per truncated stream");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn under_cap_output_is_not_truncated_no_event_emitted() {
        // Negative regression: a child whose total output stays under
        // the cap must not produce a NodeOutputTruncated envelope.
        let cap = 1024;
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), cap, Arc::new(Redactor::default()));

        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "echo".to_string(),
            args: vec!["small payload".to_string()],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });

        let resp = exec.execute("run_test", "small", req).await.unwrap();

        assert!(resp.output["stdout"].as_str().unwrap().contains("small"));
        let envs = sink.snapshot();
        let any_trunc = envs
            .iter()
            .any(|e| matches!(e.event, Event::NodeOutputTruncated { .. }));
        assert!(!any_trunc, "no truncation event for under-cap output");
    }

    #[cfg(unix)]
    fn secret_redactor(secret: &str) -> Arc<Redactor> {
        let secrets = BTreeMap::from([("k".to_string(), secret.to_string())]);
        Arc::new(Redactor::new(&secrets))
    }

    #[cfg(unix)]
    fn truncations(sink: &InMemorySink) -> Vec<(String, u64, u64)> {
        sink.snapshot()
            .iter()
            .filter_map(|e| match &e.event {
                Event::NodeOutputTruncated {
                    stream,
                    total_bytes,
                    cap_bytes,
                    ..
                } => Some((stream.clone(), *total_bytes, *cap_bytes)),
                _ => None,
            })
            .collect()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn secret_split_at_capture_cap_is_redacted() {
        // Capturing exactly `cap` bytes would keep "SECRE", which no pattern matches.
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), 10, secret_redactor("SECRETVALUE"));

        let resp = exec
            .execute(
                "run_test",
                "split",
                sh_node("printf 'abcdeSECRETVALUEtail'".into()),
            )
            .await
            .unwrap();

        let stdout = resp.output["stdout"].as_str().unwrap();
        assert_eq!(stdout, "abcde***");
        assert!(stdout.len() <= 10, "{stdout}");
        assert!(!stdout.contains("SECRE"), "{stdout}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn redaction_shrinkage_does_not_pull_later_secret_bytes_in() {
        // Redacting the whole window and then bounding would yield "******SECRETVAL".
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), 20, secret_redactor("SECRETVALUE"));

        let resp = exec
            .execute(
                "run_test",
                "shrink",
                sh_node("printf 'SECRETVALUESECRETVALUESECRETVALUE'".into()),
            )
            .await
            .unwrap();

        let stdout = resp.output["stdout"].as_str().unwrap();
        assert!(stdout.len() <= 20, "{stdout}");
        for fragment in ["SECRET", "SECR", "VALUE"] {
            assert!(!stdout.contains(fragment), "{fragment} leaked: {stdout}");
        }
        assert_eq!(stdout, "******");
        assert_eq!(
            truncations(&sink),
            vec![("stdout".to_string(), 33, 20)],
            "truncation is keyed on the raw total even though the redacted text fits",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn empty_redactor_keeps_capture_identical() {
        // Guard: with no secrets the window adds nothing and the UTF-8 walk-back still applies.
        let sink = Arc::new(InMemorySink::new());
        let exec = ShellExecutor::with_config(sink.clone(), 5, Arc::new(Redactor::default()));

        let resp = exec
            .execute("run_test", "plain", sh_node("printf 'éééééééé'".into()))
            .await
            .unwrap();

        assert_eq!(resp.output["stdout"], json!("éé"));
        assert_eq!(truncations(&sink), vec![("stdout".to_string(), 16, 5)]);
    }

    #[cfg(unix)]
    fn sh_node(script: String) -> NodeRequest {
        NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "sh".to_string(),
            args: vec!["-c".to_string(), script],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        })
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_grandchild_does_not_hang_the_node() {
        let exec = ShellExecutor::default();
        let run = exec.execute("run_test", "bg", sh_node("sleep 100 & echo hi".into()));
        let resp = tokio::time::timeout(std::time::Duration::from_secs(10), run)
            .await
            .expect("node must not wait for the grandchild")
            .unwrap();

        assert_eq!(resp.output["stdout"], json!("hi\n"));
        assert_eq!(resp.output["exit_code"], json!(0));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_node_leaves_no_grandchild() {
        use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
        let tmp = tempfile::TempDir::new().unwrap();
        let pid_file = tmp.path().join("pid");
        let script = format!("sleep 100 & echo $! > {}; wait", pid_file.display());

        let exec = ShellExecutor::default();
        let run = exec.execute("run_test", "slow", sh_node(script));
        // Mirrors the script runner's backstop, which drops the future.
        let timed_out = tokio::time::timeout(std::time::Duration::from_secs(1), run).await;
        assert!(timed_out.is_err(), "node should still be running");

        let pid = read_pid_file(&pid_file).await;
        assert!(
            wait_until_gone(pid).await,
            "grandchild {pid} survived the timeout"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn request_timeout_returns_captured_output_and_kills_the_group() {
        use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
        let tmp = tempfile::TempDir::new().unwrap();
        let pid_file = tmp.path().join("pid");
        let script = format!(
            "echo partial-out; echo partial-err 1>&2; sleep 100 & echo $! > {}; wait",
            pid_file.display()
        );
        let NodeRequest::Shell(mut req) = sh_node(script) else {
            unreachable!()
        };
        req.timeout = Some(std::time::Duration::from_secs(1));

        let exec = ShellExecutor::default();
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            exec.execute("run_test", "slow", NodeRequest::Shell(req)),
        )
        .await
        .expect("executor must enforce its own deadline")
        .unwrap();

        assert_eq!(resp.output["timed_out"], json!(true));
        assert_eq!(resp.output["stdout"], json!("partial-out\n"));
        assert_eq!(resp.output["stderr"], json!("partial-err\n"));
        assert_eq!(resp.output["exit_code"], json!(null));
        let pid = read_pid_file(&pid_file).await;
        assert!(
            wait_until_gone(pid).await,
            "grandchild {pid} survived the timeout"
        );
    }

    #[cfg(unix)]
    pub(crate) const SHELL_DEADLINE_FIXTURE: &str = r#"
echo partial-out
echo partial-err >&2
: > "$1/ready" || exit 1
remaining=1000
while [ ! -f "$1/probe" ] && [ "$remaining" -gt 0 ]; do
    sleep 0.1 || exit 1
    remaining=$((remaining - 1))
done
[ -f "$1/probe" ] && : > "$1/alive" && exec sleep 100
"#;

    #[cfg(unix)]
    fn watch_shell_deadline_markers(
        markers: [(std::path::PathBuf, tokio::sync::oneshot::Sender<()>); 2],
        wait_for_finish: &std::sync::mpsc::Receiver<()>,
    ) {
        use std::sync::mpsc::RecvTimeoutError;
        use std::time::{Duration, Instant};

        let deadline = Instant::now() + Duration::from_secs(10);
        for (marker, notify) in markers {
            while !marker.is_file() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "shell never wrote {marker:?}");
                if wait_for_finish.recv_timeout(remaining.min(Duration::from_millis(10)))
                    != Err(RecvTimeoutError::Timeout)
                {
                    return;
                }
            }
            if notify.send(()).is_err() {
                return;
            }
        }
        assert_ne!(
            wait_for_finish.recv_timeout(deadline.saturating_duration_since(Instant::now())),
            Err(RecvTimeoutError::Timeout),
            "shell timeout did not settle"
        );
    }

    #[cfg(unix)]
    pub(crate) async fn run_past_shell_deadline<T>(
        fixture: &std::path::Path,
        limit: std::time::Duration,
        run: impl Future<Output = T>,
    ) -> T {
        use std::sync::mpsc;
        use std::time::Duration;

        const TICK: Duration = Duration::from_millis(1);

        let (ready, wait_for_ready) = tokio::sync::oneshot::channel();
        let (alive, wait_for_alive) = tokio::sync::oneshot::channel();
        let (finished, wait_for_finish) = mpsc::channel::<()>();
        let markers = [
            (fixture.join("ready"), ready),
            (fixture.join("alive"), alive),
        ];
        // Keep automatic advances disabled until the real shell and VM have settled.
        let mut watchdog = tokio::task::spawn_blocking(move || {
            watch_shell_deadline_markers(markers, &wait_for_finish);
        });

        let cutoff = tokio::time::Instant::now() + limit;
        let run_at_cutoff = async {
            tokio::pin!(run);
            let probe = async {
                wait_for_ready.await.expect("shell wrote both streams");
                let before_cutoff = cutoff - TICK;
                // The checkpoint forces the timer driver to process the advance.
                let checkpoint = tokio::time::sleep_until(before_cutoff - TICK);
                let before_limit = limit.checked_sub(TICK).expect("deadline exceeds one tick");
                tokio::join!(checkpoint, tokio::time::advance(before_limit));
                tokio::task::yield_now().await;
                std::fs::write(fixture.join("probe"), "").expect("probe the running shell");
                wait_for_alive.await.expect("shell acknowledged the probe");
                assert_eq!(tokio::time::Instant::now(), before_cutoff);
            };
            tokio::select! {
                biased;
                _ = &mut run => panic!("shell settled before its deadline"),
                () = probe => {},
            }
            tokio::time::advance(TICK * 2).await;
            let result = run.await;
            assert_eq!(tokio::time::Instant::now(), cutoff + TICK);
            result
        };
        let result = tokio::select! {
            biased;
            status = &mut watchdog => panic!("shell fixture watchdog ended early: {status:?}"),
            result = run_at_cutoff => result,
        };
        drop(finished);
        watchdog.await.expect("shell fixture watchdog stopped");
        result
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn request_timeout_serializes_both_streams_and_explicit_null_status_fields() {
        let dir = tempfile::tempdir().expect("timeout fixture");
        let limit = std::time::Duration::from_secs(1);
        let NodeRequest::Shell(mut request) = sh_node(SHELL_DEADLINE_FIXTURE.into()) else {
            unreachable!("shell fixture");
        };
        request
            .args
            .extend(["sh".into(), dir.path().display().to_string()]);
        request.timeout = Some(limit);
        let exec = ShellExecutor::default();
        let response = run_past_shell_deadline(
            dir.path(),
            limit,
            exec.execute("run_test", "wire-timeout", NodeRequest::Shell(request)),
        )
        .await
        .expect("timed-out shell returns captured output");

        assert_eq!(
            response.output,
            json!({
                "stdout": "partial-out\n",
                "stderr": "partial-err\n",
                "exit_code": null,
                "signal": null,
                "timed_out": true,
            })
        );
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn typed_shell_timeout_preserves_captured_output_and_missing_status() {
        let dir = tempfile::tempdir().expect("timeout fixture");
        let limit = std::time::Duration::from_secs(1);
        let NodeRequest::Shell(mut request) = sh_node(SHELL_DEADLINE_FIXTURE.into()) else {
            unreachable!("shell fixture");
        };
        request
            .args
            .extend(["sh".into(), dir.path().display().to_string()]);
        request.timeout = Some(limit);
        let exec = ShellExecutor::default();
        let output = run_past_shell_deadline(
            dir.path(),
            limit,
            exec.run_shell("run_test", "typed-timeout", request),
        )
        .await
        .expect("timed-out shell returns captured output");

        assert_eq!(output.stdout, "partial-out\n");
        assert_eq!(output.stderr, "partial-err\n");
        assert_eq!(output.exit_code, None);
        assert_eq!(output.signal, None);
        assert!(output.timed_out);
    }

    #[cfg(unix)]
    #[rstest::rstest]
    #[case::ordinary_exit("exit 7", Some(7), None)]
    #[case::signaled("kill -TERM $$", None, Some(15))]
    #[tokio::test]
    async fn generic_shell_completions_keep_the_exact_wire_shape(
        #[case] command: &str,
        #[case] exit_code: Option<i64>,
        #[case] signal: Option<i32>,
    ) {
        let request = sh_node(format!("printf out; printf err >&2; {command}"));
        let exec = ShellExecutor::default();
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            exec.execute("run_test", "wire-completion", request),
        )
        .await
        .expect("shell completed")
        .expect("valid command");

        assert_eq!(
            response.output,
            json!({
                "stdout": "out",
                "stderr": "err",
                "exit_code": exit_code,
                "signal": signal,
            })
        );
    }

    #[cfg(unix)]
    #[rstest::rstest]
    #[case::ordinary_exit("exit 7", Some(7), None)]
    #[case::signaled("kill -TERM $$", None, Some(15))]
    #[tokio::test]
    async fn typed_shell_results_distinguish_an_exit_from_a_signal(
        #[case] command: &str,
        #[case] exit_code: Option<i64>,
        #[case] signal: Option<i32>,
    ) {
        let NodeRequest::Shell(request) = sh_node(format!("printf out; printf err >&2; {command}"))
        else {
            unreachable!("shell fixture");
        };
        let exec = ShellExecutor::default();

        let output = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            exec.run_shell("run_test", "typed", request),
        )
        .await
        .expect("shell result")
        .expect("valid command");

        assert_eq!(output.stdout, "out");
        assert_eq!(output.stderr, "err");
        assert_eq!(output.exit_code, exit_code);
        assert_eq!(output.signal, signal);
        assert!(!output.timed_out);
    }

    // A sandbox-less build must refuse a sandboxed command, with or without a `Bwrap`, never run it open.
    #[cfg(all(unix, not(feature = "sandbox")))]
    #[rstest::rstest]
    #[case::without_bwrap(false)]
    #[case::with_bwrap(true)]
    #[tokio::test]
    async fn without_the_feature_a_sandboxed_command_is_refused(#[case] has_bwrap: bool) {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("ran");
        let bwrap: Option<Arc<dyn SandboxBackend>> = has_bwrap.then(|| {
            Arc::new(Bwrap::for_test(Path::new("/nonexistent/bwrap"))) as Arc<dyn SandboxBackend>
        });
        let exec = ShellExecutor::default().with_sandbox(bwrap);
        let req = NodeRequest::Shell(ShellNodeRequest {
            command: "touch".into(),
            args: vec![marker.display().to_string()],
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
            sandbox: Some(SandboxSpec {
                ro: vec![],
                rw: vec![std::path::PathBuf::from("/work")],
                network: false,
            }),
            cwd: None,
        });

        let err = exec
            .execute("run_test", "test_node", req)
            .await
            .expect_err("a sandboxed command must be refused");

        match err {
            NodeError::Execution { id, source } => {
                assert_eq!(id, "test_node");
                assert!(
                    matches!(
                        source.downcast_ref::<SandboxError>(),
                        Some(SandboxError::FeatureDisabled)
                    ),
                    "{source:?}"
                );
            },
            other => panic!("expected NodeError::Execution, got {other:?}"),
        }
        assert!(!marker.exists(), "the command ran unconfined");
    }
}
