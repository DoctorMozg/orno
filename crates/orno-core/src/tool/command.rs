//! `cmd.<name>` tools: a pipeline command with a `tool` block, offered to agents and
//! run through the same [`ShellExecutor`] as `ctx.cmd`, so caps, timeout, sandbox and env match.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tracing::{debug, instrument, warn};

use super::fs_util::run_blocking;
use super::{ToolEffect, ToolHandler, ToolInvocation, deadline_expired};
use crate::error::{NodeError, PipelineError, RecoverableKind, SandboxError, ToolError};
use crate::events::{ToolDenialCode, truncate_tail};
use crate::execution::RunnerConfig;
use crate::node::{ShellExecutor, ShellNodeRequest, ShellOutput, move_sandbox_from_current_dir};
use crate::pipeline::{CommandSpec, RootMode};
#[cfg(test)]
use crate::sandbox::probe_test::Probe;
use crate::sandbox::{SandboxSpec, canonical_or_absolute, overlaps_ro_root, probe_fs};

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
        tool_name: &str,
        ro_roots: &[PathBuf],
        sandbox: Option<&SandboxSpec>,
    ) -> Result<(), ToolError> {
        if ro_roots.is_empty() || sandbox.is_some_and(|spec| spec.rw.is_empty()) {
            return Ok(());
        }
        let rw = sandbox.map(|spec| {
            spec.rw
                .iter()
                .map(|path| {
                    (
                        path.as_path(),
                        located(
                            path,
                            #[cfg(test)]
                            Probe::CommandOverlapMount,
                        ),
                    )
                })
                .collect::<Vec<_>>()
        });
        let roots = ro_roots.iter().map(|root| {
            // With no sandbox the declared root suffices for the diagnostic.
            (
                root.as_path(),
                if sandbox.is_some() {
                    located(
                        root,
                        #[cfg(test)]
                        Probe::CommandOverlapRoot,
                    )
                } else {
                    root.clone()
                },
            )
        });
        for root in roots {
            if let Some(violation) =
                command_root_violations(std::slice::from_ref(&root), rw.as_deref()).next()
            {
                warn!(
                    tool.name = %tool_name,
                    root.path = %violation.root.display(),
                    "refusing a command tool that could write into a read-only root"
                );
                return Err(ToolError::Denied {
                    code: ToolDenialCode::ReadOnlyRoot,
                    reason: violation.reason(tool_name),
                });
            }
        }
        Ok(())
    }

    async fn sandbox_in(&self, inv: &ToolInvocation<'_>) -> Result<Option<SandboxSpec>, ToolError> {
        let ro_roots: Vec<_> = inv
            .roots
            .iter()
            .chain(inv.ancestor_roots.iter().flat_map(|roots| roots.iter()))
            .filter(|root| root.mode() == RootMode::Ro)
            .map(|root| root.path().to_path_buf())
            .collect();
        let Some(mut sandbox) = self.sandbox.clone() else {
            Self::check_ro_roots(&self.tool_name, &ro_roots, None)?;
            return Ok(None);
        };
        let workspace = inv.workspace.map(Path::to_path_buf);
        let tool_name = self.tool_name.clone();
        run_blocking("command tool", move || {
            if let Some(dir) = workspace {
                move_sandbox_from_current_dir(&mut sandbox, &dir);
            }
            Self::check_ro_roots(&tool_name, &ro_roots, Some(&sandbox))?;
            Ok(Some(sandbox))
        })
        .await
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

    fn recoverable(&self, kind: RecoverableKind, message: String) -> ToolError {
        ToolError::Recoverable {
            name: self.tool_name.clone(),
            kind,
            message,
        }
    }

    /// A successful exit returns the output. Recoverable failures carry the streams' tails.
    fn render(&self, output: &ShellOutput, limit: Option<Duration>) -> Result<String, ToolError> {
        let stdout = output.stdout.as_str();
        let stderr = output.stderr.as_str();
        let (kind, headline) = if output.timed_out {
            let after = limit.map_or_else(String::new, |limit| format!(" after {limit:.1?}"));
            (RecoverableKind::Timeout, format!("timed out{after}"))
        } else if let Some(signal) = output.signal {
            (
                RecoverableKind::ToolReported,
                format!("killed by signal {signal}"),
            )
        } else {
            match output.exit_code {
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

pub(crate) struct CommandRootViolation<'a> {
    root: &'a Path,
    mount: Option<&'a Path>,
}

impl CommandRootViolation<'_> {
    pub(crate) fn reason(&self, tool: &str) -> String {
        let root = self.root.display();
        match self.mount {
            Some(mount) => format!(
                "`{tool}` sandbox `rw` path `{}` overlaps the read-only root `{root}`",
                mount.display(),
            ),
            None => {
                format!("`{tool}` needs a `sandbox` to keep the read-only root `{root}` read-only")
            },
        }
    }
}

/// Match each writable mount against the resolved roots. Missing mounts describe an unconfined command.
pub(crate) fn command_root_violations<'a>(
    roots: &'a [(&'a Path, PathBuf)],
    mounts: Option<&'a [(&'a Path, PathBuf)]>,
) -> impl Iterator<Item = CommandRootViolation<'a>> {
    let unconfined = roots
        .first()
        .filter(|_| mounts.is_none())
        .map(|(root, _)| CommandRootViolation { root, mount: None });
    unconfined
        .into_iter()
        .chain(mounts.unwrap_or_default().iter().filter_map(|(mount, at)| {
            let (root, _) = roots.iter().find(|(_, root)| overlaps_ro_root(at, root))?;
            Some(CommandRootViolation {
                root,
                mount: Some(mount),
            })
        }))
}

/// `path` canonicalized when it exists, else made absolute as written.
fn located(path: &Path, #[cfg(test)] probe: Probe) -> PathBuf {
    canonical_or_absolute(path, probe_fs!(probe, at path, path.canonicalize()))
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

    fn protected_argument_pointers(&self, args: &Value) -> Vec<String> {
        args.get("args")
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |items| {
                (0..items.len())
                    .map(|index| format!("/args/{index}"))
                    .collect()
            })
    }

    #[instrument(
        name = "invoke",
        skip(self, inv, args),
        fields(tool.name = %self.tool_name, node.id = %inv.node_id, tool.call_id = %inv.call_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let extra = self.parse_args(args)?;
        inv.effective_timeout(&self.tool_name, self.timeout)?;
        let prepare = async {
            let sandbox = self.sandbox_in(&inv).await?;
            debug!(
                args = extra.len(),
                sandboxed = sandbox.is_some(),
                workspace = inv.workspace.map(|dir| dir.display().to_string()),
                "preparing command tool"
            );
            let request = ShellNodeRequest {
                command: self.program.clone(),
                args: self.fixed_args.iter().cloned().chain(extra).collect(),
                stdin: None,
                env: self.env.clone(),
                timeout: self.timeout,
                sandbox,
                cwd: inv.workspace.map(Path::to_path_buf),
            };
            self.shell
                .prepare(inv.node_id, request)
                .await
                .map_err(|error| self.launch_failure(error))
        };
        let prepared = match inv.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), prepare)
                .await
                .map_err(|_| deadline_expired(&self.tool_name))?,
            None => prepare.await,
        };
        let limit = inv.effective_timeout(&self.tool_name, self.timeout)?;
        let mut prepared = prepared?;
        prepared.timeout = limit;
        // The caller's ids, so truncation envelopes attribute the output to the agent call.
        let output = self
            .shell
            .run_prepared(inv.run_id, inv.node_id, prepared)
            .await
            .map_err(|error| self.launch_failure(error))?;
        self.render(&output, limit)
    }
}

/// Validate every command that declares a `tool` block without constructing
/// a [`ShellExecutor`] or [`CommandToolHandler`].
#[cfg_attr(
    not(feature = "script"),
    expect(dead_code, reason = "preflight validation only serves run_builder")
)]
pub(crate) fn validate_command_tools(
    commands: &BTreeMap<String, CommandSpec>,
) -> Result<(), String> {
    for (name, spec) in commands {
        if spec.tool.is_none() {
            continue;
        }
        if spec.argv.is_empty() {
            return Err(PipelineError::Validation(format!(
                "commands.{name}.argv must not be empty"
            ))
            .to_string());
        }
        for value in spec.env.values() {
            value.expose().map_err(|error| error.to_string())?;
        }
    }
    Ok(())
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
