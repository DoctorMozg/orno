//! Privacy-aware run outcome mapping and script exception formatting.

use serde_json::{Value, json};

use super::{End, ReplayMiss, ScriptRunOutcome, ScriptRunner};
use crate::error::ScriptError;
use crate::events::{BudgetKind, Redactor, RunFailure, truncate_excerpt, truncate_tail};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::Boundary;
use crate::script::Thrown;

/// Lines of the JS stack kept on `RunFinished.error`.
const STACK_TAIL_LINES: usize = 8;

/// Shapes run failures and JS exceptions under the run's redactor and byte cap.
pub(super) struct FailureShaper<'a> {
    redactor: &'a Redactor,
    max_output_bytes: usize,
}

impl<'a> FailureShaper<'a> {
    pub(super) fn new(redactor: &'a Redactor, max_output_bytes: usize) -> Self {
        Self {
            redactor,
            max_output_bytes,
        }
    }

    pub(super) fn outcome_of(
        &self,
        end: End,
        failed_nodes: Vec<String>,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> ScriptRunOutcome {
        let failure =
            |error| ScriptRunOutcome::failed_with_nodes(failed_nodes.clone(), Some(error));
        match end {
            End::Script(Ok(mut output), _) => {
                if let Some(value) = output.as_mut()
                    && !self
                        .redactor
                        .protect_json(value, defaults, Boundary::Content)
                {
                    return failure(RunFailure::InvalidOutput {
                        reason: "run output blocked by privacy policy".to_string(),
                    });
                }
                ScriptRunOutcome {
                    ok: true,
                    failed_nodes,
                    output,
                    error: None,
                    kept_worktrees: Vec::new(),
                }
            },
            End::Script(Err(error), thrown) => {
                failure(self.script_failure(error, thrown, defaults, metadata_only))
            },
            End::Interrupted(_) => {
                let mut outcome = ScriptRunOutcome::failed_with_nodes(failed_nodes, None);
                outcome.interrupt();
                outcome
            },
            End::StartupDeadline => failure(RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            }),
            End::Breach(budget_kind) => failure(RunFailure::BudgetExceeded { budget_kind }),
            End::Internal(message) | End::DispatchFailed(message) => {
                failure(RunFailure::Internal {
                    message: self.protect_diagnostic(&message, defaults, metadata_only),
                })
            },
            End::ProtocolFailure(message) => failure(RunFailure::Internal { message }),
            End::ReplayMiss(ReplayMiss { node_id, reason }) => {
                failure(RunFailure::ReplayMiss { node_id, reason })
            },
        }
    }

    pub(super) fn script_failure(
        &self,
        error: ScriptError,
        thrown: Option<Thrown>,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> RunFailure {
        match error {
            ScriptError::Exception { message, stack } => self.exception(
                ScriptException {
                    message,
                    stack,
                    thrown,
                },
                defaults,
                metadata_only,
            ),
            ScriptError::Timeout { .. } => RunFailure::BudgetExceeded {
                budget_kind: BudgetKind::WallClock,
            },
            ScriptError::MemoryLimit { limit_bytes } => RunFailure::MemoryLimit {
                limit_bytes: limit_bytes as u64,
            },
            ScriptError::RunResult { reason } => RunFailure::InvalidOutput {
                reason: self.protect_diagnostic(&reason, defaults, metadata_only),
            },
            ScriptError::ProtocolFailure { message } => RunFailure::Internal { message },
            other => RunFailure::Internal {
                message: self.protect_diagnostic(&other.to_string(), defaults, metadata_only),
            },
        }
    }

    fn exception(
        &self,
        exception: ScriptException,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> RunFailure {
        let omitted = || RunFailure::Exception {
            message: "script exception details omitted by privacy policy".into(),
            stack_tail: String::new(),
        };
        if metadata_only {
            return omitted();
        }
        let ScriptException {
            mut message,
            stack,
            thrown,
        } = exception;
        if defaults.pii.is_some() {
            let (structured, prefix) = match thrown {
                Some(Thrown::Opaque) => return omitted(),
                Some(Thrown::Json(value)) => (Some(value), "thrown non-error value: "),
                None => (
                    serde_json::from_str::<Value>(&message)
                        .ok()
                        .filter(|value| value.is_array() || value.is_object()),
                    "",
                ),
            };
            if let Some(mut value) = structured {
                if !self
                    .redactor
                    .protect_json(&mut value, defaults, Boundary::Content)
                {
                    return omitted();
                }
                message = format!("{prefix}{value}");
            }
        }
        let mut detail = json!({ "message": message, "stack": stack });
        if !self
            .redactor
            .protect_json(&mut detail, defaults, Boundary::Content)
        {
            return omitted();
        }
        let cap = self.max_output_bytes;
        RunFailure::Exception {
            message: truncate_excerpt(detail["message"].as_str().unwrap_or_default(), cap),
            stack_tail: truncate_tail(
                &stack_tail(detail["stack"].as_str().unwrap_or_default()),
                cap,
            ),
        }
    }

    fn protect_diagnostic(
        &self,
        message: &str,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> String {
        self.redactor.with_snapshot(|snapshot| {
            crate::events::protect_diagnostic_with_snapshot(
                message,
                snapshot,
                defaults,
                metadata_only,
                self.max_output_bytes,
            )
        })
    }
}

impl ScriptRunner {
    pub(super) fn failure_shaper(&self) -> FailureShaper<'_> {
        FailureShaper::new(&self.redactor, self.config.max_output_bytes)
    }

    pub(super) fn outcome_of(
        &self,
        end: End,
        failed_nodes: Vec<String>,
        defaults: &ResolvedMiddleware,
        metadata_only: bool,
    ) -> ScriptRunOutcome {
        self.failure_shaper()
            .outcome_of(end, failed_nodes, defaults, metadata_only)
    }
}

struct ScriptException {
    message: String,
    stack: String,
    thrown: Option<Thrown>,
}

fn stack_tail(stack: &str) -> String {
    let lines: Vec<&str> = stack.lines().collect();
    let from = lines.len().saturating_sub(STACK_TAIL_LINES);
    lines[from..].join("\n")
}
