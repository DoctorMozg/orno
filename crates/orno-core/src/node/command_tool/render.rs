//! Argument parsing, launch error mapping, and stream rendering for `CommandToolHandler`.

use std::fmt::Write as _;
use std::time::Duration;

use serde_json::Value;

use crate::error::{NodeError, RecoverableKind, SandboxError, ToolError};
use crate::events::{ToolDenialCode, truncate_tail};

use super::super::ShellOutput;
use super::CommandToolHandler;

impl CommandToolHandler {
    fn invalid(&self, message: impl Into<String>) -> ToolError {
        ToolError::InvalidArgs {
            name: self.tool_name.clone(),
            message: message.into(),
        }
    }

    /// The model's extra argv entries; any supplied `args` on a fixed-argv command is refused.
    pub(super) fn parse_args(&self, args: Value) -> Result<Vec<String>, ToolError> {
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

    /// A sandbox that cannot start is denied like Bash's; any other executor failure is an
    /// invocation error.
    pub(super) fn launch_failure(&self, error: NodeError) -> ToolError {
        let NodeError::Execution { source, .. } = &error;
        if let Some(sandbox_error) = source.downcast_ref::<SandboxError>() {
            tracing::event!(
                target: "orno_core::node::command_tool",
                tracing::Level::WARN,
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
        tracing::event!(
            target: "orno_core::node::command_tool",
            tracing::Level::WARN,
            tool.name = %self.tool_name,
            "command tool could not run"
        );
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
    pub(super) fn render(
        &self,
        output: &ShellOutput,
        limit: Option<Duration>,
    ) -> Result<String, ToolError> {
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
        tracing::event!(
            target: "orno_core::node::command_tool",
            tracing::Level::DEBUG,
            tool.name = %self.tool_name,
            outcome = %headline,
            "command tool failed"
        );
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
