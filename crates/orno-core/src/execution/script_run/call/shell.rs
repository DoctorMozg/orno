//! Command (`ctx.cmd.*`) request assembly, environment/effect checks, and execution.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::events::NodeFailure;
use crate::middleware::privacy::Boundary;
use crate::node::{NodeExecutor, ShellNodeRequest, ShellOutput};
use crate::pipeline::CommandSpec;
use crate::script::HostCall;

use super::super::tape::CallUsage;
use super::{CallEnv, CallOutput, unknown};

impl CallEnv {
    /// The shell request for declared command `name` called with `payload`,
    /// and the limit it runs under.
    pub(super) async fn shell_request(
        &self,
        name: &str,
        payload: &Value,
        cwd: Option<PathBuf>,
    ) -> Result<(ShellNodeRequest, Option<Duration>), NodeFailure> {
        let spec = self
            .guard
            .spec()
            .commands
            .get(name)
            .ok_or_else(|| unknown("command", name))?;
        if !payload.is_object() {
            return Err(Self::invalid_option("command payload", "an object"));
        }
        let limit = Self::timeout_of(payload)?.or(spec.timeout_secs.map(Duration::from_secs));
        let mut argv = spec.argv.clone();
        if !payload["args"].is_null() {
            let invalid_args = || Self::invalid_option("args", "an array of strings");
            for arg in payload["args"].as_array().ok_or_else(invalid_args)? {
                argv.push(arg.as_str().ok_or_else(invalid_args)?.to_owned());
            }
        }
        let stdin = match &payload["stdin"] {
            Value::Null => None,
            Value::String(text) => Some(text.clone()),
            _ => return Err(Self::invalid_option("stdin", "a string")),
        };
        let program = argv.remove(0);

        let env = Self::shell_env(spec, &payload["env"])?;
        let sandbox = match (&spec.sandbox, &cwd) {
            (Some(sandbox), Some(dir)) => {
                let (mut sandbox, dir) = (sandbox.clone(), dir.clone());
                let rebased = tokio::task::spawn_blocking(move || {
                    crate::node::move_sandbox_from_current_dir(&mut sandbox, &dir);
                    sandbox
                })
                .await
                .map_err(|error| NodeFailure::ExecutorError {
                    error: format!("command workspace binding failed: {error}"),
                })?;
                Some(rebased)
            },
            (sandbox, _) => sandbox.clone(),
        };
        let request = ShellNodeRequest {
            sandbox,
            cwd,
            command: program,
            args: argv,
            stdin,
            env,
            timeout: limit,
        };
        self.check_shell_effects(name, payload, &request)?;
        Ok((request, limit))
    }

    fn shell_env(
        spec: &CommandSpec,
        overrides: &Value,
    ) -> Result<BTreeMap<String, String>, NodeFailure> {
        let mut env = BTreeMap::new();
        for (key, value) in &spec.env {
            let text = value.expose().map_err(|err| NodeFailure::ExecutorError {
                error: err.to_string(),
            })?;
            env.insert(key.clone(), text.to_string());
        }
        if !overrides.is_null() {
            let invalid_env = || Self::invalid_option("env", "an object of strings");
            for (key, value) in overrides.as_object().ok_or_else(invalid_env)? {
                if key.is_empty() || key.contains(['=', '\0']) {
                    return Err(Self::invalid_option(
                        "env key",
                        "a non-empty name without '=' or NUL",
                    ));
                }
                env.insert(
                    key.clone(),
                    value.as_str().ok_or_else(invalid_env)?.to_owned(),
                );
            }
        }
        Ok(env)
    }

    fn check_shell_effects(
        &self,
        name: &str,
        payload: &Value,
        request: &ShellNodeRequest,
    ) -> Result<(), NodeFailure> {
        let policy = self.guard.spec().default_middleware();
        if policy.pii.is_none() && self.guard.redactor().is_noop() {
            return Ok(());
        }
        // Explicit secret handles are the command's credential channel.
        let env = request
            .env
            .iter()
            .filter(|(key, _)| {
                payload["env"].get(key.as_str()).is_some()
                    || !self.identity.is_declared_secret_env(name, key.as_str())
            })
            .collect::<BTreeMap<_, _>>();
        let mut effects = payload
            .as_object()
            .cloned()
            .map_or_else(|| json!({}), Value::Object);
        effects["argv"] = json!(self.guard.spec().commands[name].argv);
        effects["env"] = json!(env);
        effects["cwd"] = json!(request.cwd.clone().or_else(|| std::env::current_dir().ok()));
        self.guard
            .redactor()
            .protect_json(&mut effects, &policy, Boundary::Identity)
            .then_some(())
            .ok_or(NodeFailure::PrivacyBlocked)
    }

    pub(super) async fn run_cmd(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let cwd = match self.workspace_of(call).await {
            Ok(dir) => dir,
            Err(failure) => return CallOutput::rejected(failure),
        };
        let (request, limit) = match self.shell_request(&call.name, &call.payload, cwd).await {
            Ok(prepared) => prepared,
            Err(failure) => return CallOutput::rejected(failure),
        };

        let started = Instant::now();
        let ShellOutput {
            stdout,
            stderr,
            exit_code,
            signal,
            timed_out,
        } = match exec.run_shell(&self.run_id, node_id, request).await {
            Ok(output) => output,
            Err(err) => {
                return CallOutput::rejected(Self::executor_failure(&err));
            },
        };
        let failure = if timed_out {
            let limit = limit.unwrap_or_default();
            self.recorder
                .record_timeout(node_id, limit, started.elapsed())
                .await;
            Some(NodeFailure::TimedOut {
                limit_secs: limit.as_secs(),
                stderr_tail: None,
            })
        } else if exit_code == Some(0) {
            None
        } else {
            Some(NodeFailure::NodePayloadFailure {
                exit_code,
                signal,
                stderr_tail: None,
            })
        };
        let result = json!({
            "ok": failure.is_none(),
            "exit_code": exit_code,
            "signal": signal,
            "timed_out": timed_out,
            "stdout": stdout,
            "stderr": stderr,
        });
        CallOutput {
            failure,
            js: Ok(result),
            usage: CallUsage::default(),
            cutoff_publication: None,
        }
    }
}
