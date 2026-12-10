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
use crate::error::{PipelineError, RecoverableKind, ToolError};
use crate::events::ToolDenialCode;
use crate::node::shell::ShellExecutor;
use crate::node::{NodeExecutor, NodeRequest, ShellNodeRequest};
use crate::pipeline::{CommandSpec, Root, RootMode};
use crate::sandbox::{SandboxSpec, overlaps_ro_root};

/// Bytes of each stream a failed command reports back to the model.
const FAILURE_TAIL_BYTES: usize = 4 * 1024;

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
}

impl CommandToolHandler {
    /// The tool for command `name`, or `None` when it declares no `tool` block.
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
        }))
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
    fn check_ro_roots(&self, inv: &ToolInvocation<'_>) -> Result<(), ToolError> {
        let mut ro_roots = inv
            .roots
            .iter()
            .chain(inv.ancestor_roots.iter().flat_map(|roots| roots.iter()))
            .filter(|root| root.mode() == RootMode::Ro)
            .map(Root::path);
        let Some(sandbox) = &self.sandbox else {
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
                let _ = write!(message, "\n{stream} (tail):\n{}", tail(text));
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

/// The last [`FAILURE_TAIL_BYTES`] of `text`, cut forward to a character boundary.
fn tail(text: &str) -> &str {
    let Some(mut start) = text.len().checked_sub(FAILURE_TAIL_BYTES) else {
        return text;
    };
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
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
        self.check_ro_roots(&inv)?;
        let limit = self.time_limit(inv.deadline)?;
        debug!(
            args = extra.len(),
            timeout_ms = limit.map(|limit| limit.as_millis()),
            sandboxed = self.sandbox.is_some(),
            "running command tool"
        );
        let request = NodeRequest::Shell(ShellNodeRequest {
            command: self.program.clone(),
            args: self.fixed_args.iter().cloned().chain(extra).collect(),
            stdin: None,
            env: self.env.clone(),
            timeout: limit,
            sandbox: self.sandbox.clone(),
            cwd: None,
        });
        // The caller's ids, so truncation envelopes attribute the output to the agent call.
        let response = self
            .shell
            .execute(inv.run_id, inv.node_id, request)
            .await
            .map_err(|source| {
                warn!(tool.name = %self.tool_name, "command tool could not run");
                ToolError::Invocation {
                    name: self.tool_name.clone(),
                    source: Box::new(source),
                }
            })?;
        self.render(&response.output, limit)
    }
}

/// One handler per command in `commands` that declares `tool`, in map order.
///
/// Errors: as [`CommandToolHandler::new`].
pub fn command_tool_handlers(
    commands: &BTreeMap<String, CommandSpec>,
    shell: &ShellExecutor,
) -> Result<Vec<Arc<dyn ToolHandler>>, PipelineError> {
    let mut handlers: Vec<Arc<dyn ToolHandler>> = Vec::new();
    for (name, spec) in commands {
        if let Some(handler) = CommandToolHandler::new(name, spec, shell.clone())? {
            handlers.push(Arc::new(handler));
        }
    }
    Ok(handlers)
}
