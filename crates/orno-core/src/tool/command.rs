//! `cmd.<name>` tools: a pipeline command with a `tool` block, offered to agents and
//! run through the same [`ShellExecutor`] as `ctx.cmd`, so caps, timeout, sandbox and env match.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use tracing::{debug, instrument, warn};

use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{NodeError, PipelineError, RecoverableKind, SandboxError, ToolError};
use crate::events::{ToolDenialCode, truncate_tail};
use crate::execution::RunnerConfig;
use crate::node::shell::ShellExecutor;
use crate::node::{NodeExecutor, NodeRequest, ShellNodeRequest, move_sandbox_into};
use crate::pipeline::{CommandSpec, Root, RootMode};
use crate::sandbox::{SandboxSpec, overlaps_ro_root};

/// A declared command as the agent tool `cmd.<name>`. Arguments the model
/// supplies are appended to the fixed `argv`; no shell is interposed.
pub struct CommandToolHandler {
    tool_name: String,
    description: String,
    effect: ToolEffect,
    allow_args: bool,
    program: String,
    fixed_args: Vec<String>,
    env: BTreeMap<String, String>,
    timeout: Option<Duration>,
    sandbox: Option<SandboxSpec>,
    shell: ShellExecutor,
    stderr_tail_bytes: usize,
}

impl CommandToolHandler {
    /// The tool for command `name`, or `None` when it declares no `tool` block. A failure
    /// reports the same stream tail as `ctx.cmd` by default; see [`Self::with_stderr_tail_bytes`].
    ///
    /// Errors: `PipelineError::UnresolvedSecret` when an env value is still a secret
    /// handle, `PipelineError::Validation` for an empty `argv`.
    #[must_use = "a handler does nothing until it is registered on an agent"]
    pub fn new(
        name: &str,
        spec: &CommandSpec,
        shell: ShellExecutor,
    ) -> Result<Option<Self>, PipelineError> {
        let Some(tool) = &spec.tool else {
            return Ok(None);
        };
        let Some((program, fixed_args)) = spec.argv.split_first() else {
            return Err(PipelineError::Validation(format!(
                "commands.{name}.argv must not be empty"
            )));
        };
        let env = spec
            .env
            .iter()
            .map(|(key, value)| Ok((key.clone(), value.expose()?.to_owned())))
            .collect::<Result<_, PipelineError>>()?;
        Ok(Some(Self {
            tool_name: format!("cmd.{name}"),
            description: tool.description.clone(),
            effect: tool.effect.into(),
            allow_args: tool.allow_args,
            program: program.clone(),
            fixed_args: fixed_args.to_vec(),
            env,
            timeout: spec.timeout_secs.map(Duration::from_secs),
            sandbox: spec.sandbox.clone(),
            shell,
            stderr_tail_bytes: RunnerConfig::default().max_output_bytes,
        }))
    }

    /// Report at most `bytes` of each stream's tail when the command fails, as the run's
    /// `--stderr-tail-bytes` does for `ctx.cmd`.
    #[must_use]
    pub fn with_stderr_tail_bytes(mut self, bytes: usize) -> Self {
        self.stderr_tail_bytes = bytes;
        self
    }

    fn invalid(&self, message: impl Into<String>) -> ToolError {
        ToolError::InvalidArgs {
            name: self.tool_name.clone(),
            message: message.into(),
        }
    }

    /// The model's extra argv entries; any supplied `args` on a fixed-argv command is refused.
    fn parse_args(&self, args: Value) -> Result<Vec<String>, ToolError> {
        let Value::Object(mut fields) = args else {
            return Err(self.invalid("arguments must be a JSON object"));
        };
        if let Some(key) = fields.keys().find(|key| *key != "args") {
            return Err(self.invalid(format!("unknown field `{key}`")));
        }
        let Some(supplied) = fields.remove("args") else {
            return Ok(Vec::new());
        };
        if !self.allow_args {
            return Err(self.invalid("this command takes no `args`; call it with `{}`"));
        }
        let Value::Array(items) = supplied else {
            return Err(self.invalid("`args` must be an array of strings"));
        };
        items
            .into_iter()
            .map(|item| match item {
                Value::String(arg) if arg.contains('\0') => {
                    Err(self.invalid("`args` entries must not contain NUL bytes"))
                },
                Value::String(arg) => Ok(arg),
                _ => Err(self.invalid("`args` must be an array of strings")),
            })
            .collect()
    }

    /// Bash's read-only-root rule: an unconfined command could write anywhere, and a sandboxed
    /// one writes through its `rw` mounts, which must stay clear of every caller and ancestor `ro` root.
    fn check_ro_roots(
        &self,
        inv: &ToolInvocation<'_>,
        sandbox: Option<&SandboxSpec>,
    ) -> Result<(), ToolError> {
        let mut ro_roots = inv
            .roots
            .iter()
            .chain(inv.ancestor_roots.iter().flat_map(|roots| roots.iter()))
            .filter(|root| root.mode() == RootMode::Ro)
            .map(Root::path);
        let Some(sandbox) = sandbox else {
            return match ro_roots.next() {
                Some(ro) => Err(self.ro_root_denial(
                    ro,
                    format!(
                        "`{}` needs a `sandbox` to keep the read-only root `{}` read-only",
                        self.tool_name,
                        ro.display(),
                    ),
                )),
                None => Ok(()),
            };
        };
        if sandbox.rw.is_empty() {
            return Ok(());
        }
        let rw: Vec<(&Path, PathBuf)> = sandbox
            .rw
            .iter()
            .map(|path| (path.as_path(), located(path)))
            .collect();
        for ro in ro_roots {
            let ro_at = located(ro);
            if let Some((declared, _)) = rw.iter().find(|(_, at)| overlaps_ro_root(at, &ro_at)) {
                return Err(self.ro_root_denial(
                    ro,
                    format!(
                        "`{}` sandbox `rw` path `{}` overlaps the read-only root `{}`",
                        self.tool_name,
                        declared.display(),
                        ro.display(),
                    ),
                ));
            }
        }
        Ok(())
    }

    fn ro_root_denial(&self, ro: &Path, reason: String) -> ToolError {
        warn!(
            tool.name = %self.tool_name,
            root.path = %ro.display(),
            "refusing a command tool that could write into a read-only root"
        );
        ToolError::Denied {
            code: ToolDenialCode::ReadOnlyRoot,
            reason,
        }
    }

    /// The declared sandbox, its mounts moved into `workspace` as `ctx.cmd` moves them. A
    /// sandbox without `rw` mounts keeps the worktree read-only instead of gaining it as `rw`.
    fn sandbox_in(&self, workspace: Option<&Path>) -> Option<SandboxSpec> {
        let mut sandbox = self.sandbox.clone()?;
        let Some(dir) = workspace else {
            return Some(sandbox);
        };
        let read_only = sandbox.rw.is_empty();
        let here = std::env::current_dir().ok();
        move_sandbox_into(&mut sandbox, here.as_deref(), dir);
        if read_only {
            sandbox.rw.retain(|path| path != dir);
            if !sandbox.ro.iter().any(|path| path == dir) {
                sandbox.ro.push(dir.to_path_buf());
            }
        }
        Some(sandbox)
    }

    /// A sandbox that cannot start is denied like Bash's; any other executor failure is an
    /// invocation error.
    fn launch_failure(&self, error: NodeError) -> ToolError {
        let sandbox_error = match &error {
            NodeError::Execution { source, .. } => source.downcast_ref::<SandboxError>(),
            _ => None,
        };
        if let Some(sandbox_error) = sandbox_error {
            warn!(
                tool.name = %self.tool_name,
                error = %sandbox_error,
                "sandboxed command tool cannot start"
            );
            return ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                reason: format!(
                    "sandboxed `{}` cannot start: {sandbox_error}",
                    self.tool_name
                ),
            };
        }
        warn!(tool.name = %self.tool_name, "command tool could not run");
        ToolError::Invocation {
            name: self.tool_name.clone(),
            source: Box::new(error),
        }
    }

    /// The command's own `timeout_secs`, capped by what is left of the calling agent's call.
    fn time_limit(&self, deadline: Option<Instant>) -> Result<Option<Duration>, ToolError> {
        let left = deadline.map(|end| end.saturating_duration_since(Instant::now()));
        if left == Some(Duration::ZERO) {
            return Err(self.recoverable(
                RecoverableKind::Timeout,
                "not started: the calling agent's deadline has passed".to_string(),
            ));
        }
        Ok(match (self.timeout, left) {
            (Some(own), Some(left)) => Some(own.min(left)),
            (own, left) => own.or(left),
        })
    }

    fn recoverable(&self, kind: RecoverableKind, message: String) -> ToolError {
        ToolError::Recoverable {
            name: self.tool_name.clone(),
            kind,
            message,
        }
    }

    /// The executor's `{stdout, stderr, exit_code, signal, timed_out}` as a tool result:
    /// exit 0 is the output, anything else a recoverable failure with the streams' tails.
    fn render(&self, output: &Value, limit: Option<Duration>) -> Result<String, ToolError> {
        let stdout = output["stdout"].as_str().unwrap_or_default();
        let stderr = output["stderr"].as_str().unwrap_or_default();
        let (kind, headline) = if output["timed_out"].as_bool() == Some(true) {
            let after = limit.map_or_else(String::new, |limit| format!(" after {limit:.1?}"));
            (RecoverableKind::Timeout, format!("timed out{after}"))
        } else if let Some(signal) = output["signal"].as_i64() {
            (
                RecoverableKind::ToolReported,
                format!("killed by signal {signal}"),
            )
        } else {
            match output["exit_code"].as_i64() {
                Some(0) => {
                    let mut text = format!("exit_code: 0\nstdout:\n{stdout}");
                    if !stderr.is_empty() {
                        text.push_str("\nstderr:\n");
                        text.push_str(stderr);
                    }
                    return Ok(text);
                },
                Some(code) => (RecoverableKind::ToolReported, format!("exit code {code}")),
                None => (
                    RecoverableKind::ToolReported,
                    "ended without an exit code".to_string(),
                ),
            }
        };
        debug!(tool.name = %self.tool_name, outcome = %headline, "command tool failed");
        let mut message = format!("`{}` {headline}", self.tool_name);
        for (stream, text) in [("stderr", stderr), ("stdout", stdout)] {
            if !text.is_empty() {
                let _ = write!(
                    message,
                    "\n{stream} (tail):\n{}",
                    truncate_tail(text, self.stderr_tail_bytes)
                );
            }
        }
        Err(self.recoverable(kind, message))
    }
}

/// `path` canonicalized when it exists, else made absolute as written.
fn located(path: &Path) -> PathBuf {
    path.canonicalize()
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_path_buf())
}

#[async_trait]
impl ToolHandler for CommandToolHandler {
    fn name(&self) -> &str {
        &self.tool_name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn schema(&self) -> Value {
        let properties = if self.allow_args {
            json!({ "args": { "type": "array", "items": { "type": "string" } } })
        } else {
            json!({})
        };
        json!({ "type": "object", "properties": properties, "additionalProperties": false })
    }

    fn effect(&self) -> ToolEffect {
        self.effect
    }

    #[instrument(
        name = "invoke",
        skip(self, inv, args),
        fields(tool.name = %self.tool_name, node.id = %inv.node_id, tool.call_id = %inv.call_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let extra = self.parse_args(args)?;
        let sandbox = self.sandbox_in(inv.workspace);
        self.check_ro_roots(&inv, sandbox.as_ref())?;
        let limit = self.time_limit(inv.deadline)?;
        debug!(
            args = extra.len(),
            timeout_ms = limit.map(|limit| limit.as_millis()),
            sandboxed = sandbox.is_some(),
            workspace = inv.workspace.map(|dir| dir.display().to_string()),
            "running command tool"
        );
        let request = NodeRequest::Shell(ShellNodeRequest {
            command: self.program.clone(),
            args: self.fixed_args.iter().cloned().chain(extra).collect(),
            stdin: None,
            env: self.env.clone(),
            timeout: limit,
            sandbox,
            cwd: inv.workspace.map(Path::to_path_buf),
        });
        // The caller's ids, so truncation envelopes attribute the output to the agent call.
        let response = self
            .shell
            .execute(inv.run_id, inv.node_id, request)
            .await
            .map_err(|error| self.launch_failure(error))?;
        self.render(&response.output, limit)
    }
}

/// One handler per command in `commands` that declares `tool`, in map order, each reporting
/// at most `stderr_tail_bytes` of a failed command's streams.
///
/// Errors: as [`CommandToolHandler::new`].
pub fn command_tool_handlers(
    commands: &BTreeMap<String, CommandSpec>,
    shell: &ShellExecutor,
    stderr_tail_bytes: usize,
) -> Result<Vec<Arc<dyn ToolHandler>>, PipelineError> {
    let mut handlers: Vec<Arc<dyn ToolHandler>> = Vec::new();
    for (name, spec) in commands {
        if let Some(handler) = CommandToolHandler::new(name, spec, shell.clone())? {
            handlers.push(Arc::new(handler.with_stderr_tail_bytes(stderr_tail_bytes)));
        }
    }
    Ok(handlers)
}
