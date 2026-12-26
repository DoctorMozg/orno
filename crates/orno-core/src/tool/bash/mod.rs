//! `Bash` tool — run a shell command. Requires both
//! `allow_mutations` and `allow_network`.

mod capture;
mod command;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::{ToolEffect, ToolHandler, ToolInvocation, deadline_expired};
use crate::error::ToolError;
use crate::middleware::command::CommandIdentity;
use crate::sandbox::SandboxBackend;

pub(crate) use capture::BashCapture;
use capture::capture_command_for;
use command::apply_child_env;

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
const PROJECTION_TAIL_BYTES_PER_STREAM: usize = 32 * 1024;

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

/// The `Bash` builtin runs sandboxed calls through its configured backend.
#[derive(Debug, Default, Clone)]
pub struct BashHandler {
    backend: Option<Arc<dyn SandboxBackend>>,
}

impl BashHandler {
    /// A handler that uses this backend when the agent requires a sandbox.
    #[must_use]
    pub fn with_sandbox(backend: Option<Arc<dyn SandboxBackend>>) -> Self {
        Self { backend }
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

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/command".into(), "/cwd".into()]
    }

    fn preserve_arguments_without_pii(&self) -> bool {
        true
    }

    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        self.invoke_captured(inv, args, false)
            .await?
            .render_fallback()
    }

    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        model_cap: usize,
    ) -> Result<super::ToolOutput, ToolError> {
        let enable_projection = inv
            .middleware
            .is_some_and(|policy| policy.command_filter.is_some());
        self.invoke_captured(inv, args, enable_projection)
            .await?
            .render_for_model(model_cap)
            .map(super::ToolOutput::from)
    }
}

impl BashHandler {
    /// Capture both streams before any model-facing formatting. Runtime
    /// policy may inspect or suppress incomplete streams at this boundary.
    #[instrument(skip(self, inv, args), fields(tool.name = "Bash", tool.call_id = %inv.call_id))]
    pub(crate) async fn invoke_captured(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        enable_projection: bool,
    ) -> Result<BashCapture, ToolError> {
        #[cfg(not(unix))]
        {
            let _ = (inv, args, enable_projection);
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

        let requested = requested_timeout(timeout_secs)?;
        inv.effective_timeout("Bash", Some(requested))?;

        let privacy = inv.privacy();
        let private_capture = privacy.pii_policy().is_some();
        if private_capture {
            privacy.check_identity(&command)?;
        }
        if let Some(cwd) = &cwd
            && (private_capture || inv.sandbox.is_some())
        {
            privacy.check_identity(cwd)?;
        }
        let prepare = self.command(&inv, &command, cwd.as_deref());
        let mut cmd = match inv.deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), prepare)
                .await
                .map_err(|_| deadline_expired("Bash"))?,
            None => prepare.await,
        }
        .map_err(|error| privacy.protect_jail_diagnostic(error))?;
        apply_child_env(&mut cmd, inv.bash_env, inv.sandbox.is_some())?;

        let identity = enable_projection
            .then(|| CommandIdentity::identify(&command))
            .flatten();
        let timeout = inv
            .effective_timeout("Bash", Some(requested))?
            .expect("Bash always has a timeout");
        debug!(
            timeout_secs = timeout.as_secs_f64(),
            sandboxed = inv.sandbox.is_some(),
            "invoking shell command",
        );
        let mut captured = capture_command_for(&mut cmd, timeout, identity, private_capture)
            .await
            .map_err(|error| privacy.protect_jail_diagnostic(error))?;
        captured.protect_streams(&inv)?;
        captured.trace_completion();
        Ok(captured)
    }
}

fn requested_timeout(timeout_secs: Option<u64>) -> Result<Duration, ToolError> {
    if let Some(secs) = timeout_secs
        && !(MIN_TIMEOUT_SECS..=MAX_TIMEOUT_SECS).contains(&secs)
    {
        return Err(ToolError::Invocation {
            name: "Bash".to_string(),
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("timeout_secs must be between {MIN_TIMEOUT_SECS} and {MAX_TIMEOUT_SECS}"),
            )),
        });
    }
    Ok(Duration::from_secs(
        timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
    ))
}

#[cfg(test)]
mod tests;
