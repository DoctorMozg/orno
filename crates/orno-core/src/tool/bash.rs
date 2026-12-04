//! `Bash` tool — run a shell command. Requires both
//! `allow_mutations` and `allow_network`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command;
use tracing::{debug, instrument, warn};

use super::path_guard::jail_path;
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{RecoverableKind, SandboxError, ToolError};
use crate::sandbox::Bwrap;
use crate::util::child_guard::{ChildGuard, Collected, Finished};

/// Default `timeout_secs` when the caller omits the field.
const DEFAULT_TIMEOUT_SECS: u64 = 60;

/// Lower bound on `timeout_secs`. Anything below would round to zero in
/// practice and let a runaway command never get cancelled.
const MIN_TIMEOUT_SECS: u64 = 1;

/// Upper bound on `timeout_secs`. Ten minutes is the longest the loop
/// will wait for a single shell invocation; longer running work belongs
/// in a dedicated shell calls where the universal node-level
/// `timeout:` attribute applies.
const MAX_TIMEOUT_SECS: u64 = 600;

/// Per-stream cap on captured Bash output. Mirrors the agent loop's
/// default `max_tool_output_bytes` so a runaway shell command cannot
/// drag the next LLM request past the provider's prompt-size ceiling.
/// The agent loop applies its own (potentially smaller) cap when the
/// pipeline configures `max_tool_output_bytes`; this constant only
/// bounds the bytes the handler holds in memory.
const MAX_OUTPUT_BYTES_PER_STREAM: usize = 256 * 1024;

/// Allowlist of environment variables the spawned shell inherits.
/// Everything outside this list is dropped via `Command::env_clear`
/// so the agent cannot leak provider API keys or other host secrets
/// into a child process. Each entry is a name the host process may
/// or may not have set; missing entries are silently skipped.
const SAFE_ENV_VARS: &[&str] = &["PATH", "HOME", "USER", "TMPDIR", "LANG", "LC_ALL", "TERM"];

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct BashArgs {
    #[schemars(description = "Shell command to execute.")]
    command: String,
    #[schemars(description = "Max seconds to wait. Must be between 1 and 600. Defaults to 60.")]
    #[serde(default)]
    timeout_secs: Option<u64>,
    #[schemars(description = "Working directory override.")]
    #[serde(default)]
    cwd: Option<String>,
}

/// The `Bash` builtin. Calls run in the agent's `sandbox` when its policy
/// sets one, which needs the `bwrap` this handler was built with.
#[derive(Debug, Default, Clone)]
pub struct BashHandler {
    bwrap: Option<Arc<Bwrap>>,
}

impl BashHandler {
    /// A handler whose sandboxed calls run through `bwrap`.
    #[must_use]
    pub fn with_sandbox(bwrap: Option<Arc<Bwrap>>) -> Self {
        Self { bwrap }
    }

    /// The command for one call: `/bin/sh -c`, wrapped in bubblewrap when the
    /// agent's policy sets a sandbox. A sandbox without `bwrap` is denied
    /// rather than run unconfined.
    fn command(
        &self,
        inv: &ToolInvocation<'_>,
        script: &str,
        workdir: Option<&Path>,
    ) -> Result<Command, ToolError> {
        let Some(spec) = inv.sandbox else {
            let mut cmd = Command::new("/bin/sh");
            cmd.arg("-c").arg(script);
            if let Some(dir) = workdir {
                cmd.current_dir(dir);
            }
            return Ok(cmd);
        };
        let denied = |e: SandboxError| ToolError::Denied {
            reason: format!("sandboxed Bash cannot start: {e}"),
        };
        let bwrap = self
            .bwrap
            .as_ref()
            .ok_or_else(|| denied(SandboxError::NotPrepared))?;
        // A sandbox must start somewhere it mounts: the agent's first root
        // is the one place its policy already points at.
        let start = match workdir.or_else(|| inv.roots.first().map(PathBuf::as_path)) {
            Some(dir) => dir.to_path_buf(),
            None => std::env::current_dir().map_err(|e| ToolError::from_io("Bash", "cwd", e))?,
        };
        bwrap
            .wrap(
                spec,
                &start,
                "/bin/sh",
                &["-c".to_string(), script.to_string()],
            )
            .map_err(denied)
    }
}

#[async_trait]
impl ToolHandler for BashHandler {
    fn name(&self) -> &str {
        "Bash"
    }
    fn description(&self) -> &str {
        "Run a shell command via /bin/sh -c and return stdout and stderr."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(BashArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    #[instrument(skip(self, args), fields(tool.name = "Bash", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        #[cfg(not(unix))]
        {
            let _ = (inv, args);
            return Err(ToolError::NotImplemented {
                name: "Bash".to_string(),
                feature: "requires Unix /bin/sh — not available on Windows".to_string(),
            });
        }
        let BashArgs {
            command,
            timeout_secs,
            cwd,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Bash".to_string(),
            message: e.to_string(),
        })?;

        if let Some(secs) = timeout_secs
            && !(MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&secs)
        {
            return Err(ToolError::Invocation {
                name: "Bash".to_string(),
                source: Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}",
                    ),
                )),
            });
        }
        let timeout_secs = timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS);

        // Jail the requested `cwd` against the agent's first declared
        // root so the LLM cannot `cd` outside the policy-allowed tree
        // and run commands from there. Mirrors the path-guard contract
        // used by Read / Write / Edit. When `roots` is empty there is
        // no jail boundary — accepting a raw `cwd` would let the LLM
        // chdir anywhere on the host, so the request is denied instead.
        // Without an explicit `cwd` the shell starts in the first root, so a
        // call bound to a worktree works there and not in the main checkout.
        let mut workdir: Option<PathBuf> = inv.roots.first().cloned();
        if let Some(dir) = &cwd {
            let cwd_path: PathBuf = if let Some(root) = inv.roots.first() {
                jail_path(std::slice::from_ref(root), dir).await?
            } else {
                // cwd without a jail boundary is unsafe — deny rather than allow unrestricted chdir.
                return Err(ToolError::Denied {
                    reason: "Bash `cwd` requires a non-empty `roots` list; \
                             no jail boundary is configured for this agent"
                        .to_string(),
                });
            };
            workdir = Some(cwd_path);
        }

        let mut cmd = self.command(&inv, &command, workdir.as_deref())?;
        // Drop every host environment variable, then re-export only the
        // entries on the safe allowlist. Without this the spawned shell
        // would inherit provider API keys (`OPENAI_API_KEY`, etc.) and
        // any other secrets the orno process was launched with — a
        // prompt-injected command could exfiltrate them with a single
        // `env` or `curl`.
        cmd.env_clear();
        for name in SAFE_ENV_VARS {
            if let Ok(val) = std::env::var(name) {
                cmd.env(name, val);
            }
        }

        debug!(
            command = %command,
            timeout_secs,
            cwd = cwd.as_deref().unwrap_or(""),
            tool.call_id = %inv.call_id,
            "invoking shell command",
        );

        let guard = ChildGuard::spawn(&mut cmd, None).map_err(|e| ToolError::Invocation {
            name: "Bash".to_string(),
            source: Box::new(e),
        })?;
        let finished = guard
            .run_capped_within(
                MAX_OUTPUT_BYTES_PER_STREAM,
                Some(Duration::from_secs(timeout_secs)),
            )
            .await
            .map_err(|e| ToolError::Invocation {
                name: "Bash".to_string(),
                source: Box::new(e),
            })?;
        let Collected {
            status,
            stdout,
            stderr,
            ..
        } = match finished {
            Finished::Exited(collected) => collected,
            Finished::TimedOut { stdout, stderr } => {
                warn!(timeout_secs, "shell command timed out");
                return Err(ToolError::Recoverable {
                    name: "Bash".to_string(),
                    kind: RecoverableKind::Timeout,
                    message: format!(
                        "command timed out after {timeout_secs}s\nstdout:\n{}\nstderr:\n{}",
                        String::from_utf8_lossy(&stdout.bytes),
                        String::from_utf8_lossy(&stderr.bytes),
                    ),
                });
            },
        };
        let stdout_truncated = stdout.total > MAX_OUTPUT_BYTES_PER_STREAM;
        let stderr_truncated = stderr.total > MAX_OUTPUT_BYTES_PER_STREAM;
        let stdout = String::from_utf8_lossy(&stdout.bytes);
        let stderr = String::from_utf8_lossy(&stderr.bytes);

        let (exit_code_label, signal_suffix) = format_status(status);

        debug!(
            exit_code = exit_code_label.as_str(),
            signal_suffix = signal_suffix.as_str(),
            stdout_truncated,
            stderr_truncated,
            "shell command finished",
        );

        let mut out = String::new();
        if stdout_truncated {
            let _ = writeln!(
                out,
                "[stdout truncated at {MAX_OUTPUT_BYTES_PER_STREAM} bytes]",
            );
        }
        if stderr_truncated {
            let _ = writeln!(
                out,
                "[stderr truncated at {MAX_OUTPUT_BYTES_PER_STREAM} bytes]",
            );
        }
        let _ = write!(
            out,
            "exit_code: {exit_code_label}{signal_suffix}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        );
        Ok(out)
    }
}

/// Render a child process exit status into the two header pieces used
/// by the model-facing tool output. `exit_code_label` is the numeric
/// exit code on a normal exit, or the literal `"signal"` when the
/// child was killed (in which case `signal_suffix` carries
/// ` (signal: N)`). Keeping signal information visible to the model
/// matches the wire-format `NodePayloadFailure { signal }` addition
/// in `schema_version: 2` so the agent reasons over the same data.
fn format_status(status: std::process::ExitStatus) -> (String, String) {
    if let Some(code) = status.code() {
        (code.to_string(), String::new())
    } else if let Some(sig) = signal_from_status(status) {
        ("signal".to_string(), format!(" (signal: {sig})"))
    } else {
        ("unknown".to_string(), String::new())
    }
}

#[cfg(unix)]
fn signal_from_status(status: std::process::ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt as _;
    status.signal()
}

#[cfg(not(unix))]
fn signal_from_status(_status: std::process::ExitStatus) -> Option<i32> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    use serde_json::json;
    use tempfile::TempDir;

    #[tokio::test]
    async fn runs_simple_command_and_captures_stdout() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo hello" }),
            )
            .await
            .expect("echo should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("hello"),
            "stdout should contain 'hello': {out}"
        );
    }

    #[tokio::test]
    async fn captures_stderr_output() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo err 1>&2" }),
            )
            .await
            .expect("stderr redirect should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(out.contains("err"), "stderr should contain 'err': {out}");
    }

    #[tokio::test]
    async fn returns_nonzero_exit_code_in_output_not_as_error() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "exit 42" }),
            )
            .await
            .expect("non-zero exit must not be an error");

        assert!(
            out.contains("exit_code: 42"),
            "output should contain exit_code 42: {out}"
        );
    }

    #[tokio::test]
    async fn missing_command_arg_returns_invalid_args() {
        let handler = BashHandler::default();
        let err = handler
            .invoke(ToolInvocation::for_test("call-1"), json!({}))
            .await
            .expect_err("missing command must fail");

        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Bash");
                assert!(message.contains("command"), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = BashHandler::default().schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["command", "timeout_secs", "cwd"] {
            assert!(
                properties.contains_key(field),
                "properties missing {field}: {schema}"
            );
        }

        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("schema must expose a required array")
            .iter()
            .map(|v| v.as_str().expect("required entries are strings"))
            .collect();
        assert!(
            required.contains(&"command"),
            "`command` must be required: {required:?}"
        );
        assert!(
            !required.contains(&"timeout_secs"),
            "`timeout_secs` must remain optional: {required:?}"
        );
        assert!(
            !required.contains(&"cwd"),
            "`cwd` must remain optional: {required:?}"
        );
    }

    #[tokio::test]
    async fn cwd_denied_when_roots_is_empty() {
        let tmp = TempDir::new().expect("create tempdir");
        let handler = BashHandler::default();
        let result = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "pwd", "cwd": tmp.path().to_str().unwrap() }),
            )
            .await;

        assert!(
            matches!(result, Err(ToolError::Denied { .. })),
            "cwd without a jail boundary must be denied, got {result:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn no_cwd_with_empty_roots_is_allowed() {
        // Regression guard for the deny scope: the empty-roots
        // deny path must fire ONLY when the LLM passes an explicit `cwd`.
        // A bash call without `cwd` has no chdir to jail, so it must
        // continue to succeed even when the agent has no roots
        // configured. Without this test, a future refactor could move
        // the deny check outside the `if let Some(dir) = &cwd` branch
        // and silently break every agent that runs Bash in its default
        // working directory.
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo no-cwd-needed" }),
            )
            .await
            .expect("Bash without cwd must succeed regardless of roots");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("no-cwd-needed"),
            "stdout payload missing: {out}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_outside_root_is_denied_when_root_is_set() {
        // F3 regression: BashHandler must jail the `cwd` field when policy.roots
        // is non-empty. An LLM trying to cd outside the root must get Denied.
        let root = TempDir::new().expect("create root");
        let outside = TempDir::new().expect("create outside");
        let roots = vec![root.path().to_path_buf()];

        let handler = BashHandler::default();
        let err = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "command": "pwd",
                    "cwd": outside.path().to_str().unwrap()
                }),
            )
            .await
            .expect_err("cwd outside root must be denied");

        assert!(
            matches!(err, ToolError::Denied { .. }),
            "expected Denied, got {err:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_escape_is_denied_not_invocation() {
        let root = TempDir::new().expect("create root");
        let roots = vec![root.path().to_path_buf()];

        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "command": "pwd", "cwd": "../" }),
            )
            .await
            .expect_err("cwd escaping the root must be refused");

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cwd_inside_root_is_allowed_when_root_is_set() {
        // Companion: cwd inside the declared root must work normally.
        let root = TempDir::new().expect("create root");
        let canonical = root.path().canonicalize().expect("canonicalize");
        let roots = vec![root.path().to_path_buf()];

        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "command": "pwd -P",
                    "cwd": root.path().to_str().unwrap()
                }),
            )
            .await
            .expect("cwd inside root must succeed");

        let expected = canonical.to_str().expect("utf8");
        assert!(
            out.contains(expected),
            "output should contain root path {expected}: {out}",
        );
    }

    /// F16 regression: switching from `try_join!` to `join!` must still
    /// drain both pipes to EOF when the child writes to stdout *and*
    /// stderr in the same invocation. Both payloads must reach the
    /// captured output verbatim.
    #[tokio::test]
    async fn bash_join_drains_both_pipes_on_eof() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({
                    "command": "echo out_marker; echo err_marker 1>&2",
                }),
            )
            .await
            .expect("dual-stream write should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
        assert!(
            out.contains("out_marker"),
            "stdout payload missing from captured output: {out}",
        );
        assert!(
            out.contains("err_marker"),
            "stderr payload missing from captured output: {out}",
        );
    }

    /// F6 regression: on Unix the child must run in its own process
    /// group. The handler spawns `/bin/sh -c <command>`, so `$$` inside
    /// the command is the *direct* child's PID. With `process_group(0)`
    /// set, that child became its own group leader, so its PGID equals
    /// its PID. Without the fix, the child would inherit the test
    /// runner's process group and the two would differ.
    #[cfg(unix)]
    #[tokio::test]
    async fn bash_process_group_is_set() {
        let handler = BashHandler::default();
        let out = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({
                    "command": "echo $$; ps -o pgid= -p $$",
                }),
            )
            .await
            .expect("pgid query should succeed");

        assert!(out.contains("exit_code: 0"), "unexpected output: {out}");

        // Pull the two whitespace-separated numbers out of stdout: the
        // first is the child shell's PID (`$$`), the second is the PGID
        // reported by `ps`. The handler's output format places stdout
        // after the `stdout:\n` line and before `stderr:`.
        let stdout_section = out
            .split("stdout:\n")
            .nth(1)
            .and_then(|s| s.split("\nstderr:").next())
            .expect("stdout section present");
        let nums: Vec<u32> = stdout_section
            .split_whitespace()
            .filter_map(|s| s.parse::<u32>().ok())
            .collect();
        assert_eq!(
            nums.len(),
            2,
            "expected two numeric tokens (PID, PGID) in {stdout_section:?}",
        );
        assert_eq!(
            nums[0], nums[1],
            "child must be its own process group leader: PID={} PGID={}",
            nums[0], nums[1],
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_grandchild_does_not_hang_the_tool() {
        let handler = BashHandler::default();
        let call = handler.invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "sleep 100 & echo hi" }),
        );
        let out = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("Bash must not wait for the grandchild")
            .unwrap();
        assert!(out.contains("exit_code: 0") && out.contains("hi"), "{out}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeout_is_recoverable_and_keeps_partial_output() {
        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": "echo started; sleep 100", "timeout_secs": 1 }),
            )
            .await
            .expect_err("command must time out");
        assert!(
            matches!(
                &err,
                ToolError::Recoverable { kind: RecoverableKind::Timeout, message, .. }
                    if message.contains("started")
            ),
            "{err:?}",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timed_out_command_leaves_no_grandchild() {
        use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
        let tmp = TempDir::new().expect("create tempdir");
        let pid_file = tmp.path().join("pid");
        let command = format!("sleep 100 & echo $! > {}; wait", pid_file.display());

        let err = BashHandler::default()
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "command": command, "timeout_secs": 1 }),
            )
            .await
            .expect_err("command must time out");
        assert!(format!("{err:?}").contains("timed out"), "{err:?}");

        let pid = read_pid_file(&pid_file).await;
        assert!(
            wait_until_gone(pid).await,
            "grandchild {pid} survived the timeout"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn without_a_cwd_the_shell_starts_in_the_first_root() {
        let root = TempDir::new().expect("tempdir");
        let roots = [root.path().to_path_buf()];

        let out = BashHandler::default()
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "command": "pwd -P" }),
            )
            .await
            .expect("pwd runs");

        let want = root.path().canonicalize().expect("canonical");
        assert!(out.contains(&want.to_string_lossy().to_string()), "{out}");
    }
}
