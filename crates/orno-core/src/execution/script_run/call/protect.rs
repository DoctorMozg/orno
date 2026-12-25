//! Settlement, rejection, and custom-publication privacy protection.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::events::redactor::RedactionSnapshot;
use crate::events::{NodeFailure, Redactor, truncate_excerpt, truncate_tail};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::pipeline::PipelineSpec;
use crate::script::{HostCall, HostKind};

use super::CallOutput;
use super::messages::{MessageGuard, take_array};

/// Privacy and size-bounding guard for host-call inputs, outputs, and failures.
pub(in crate::execution::script_run) struct ResultGuard {
    pub(super) redactor: Arc<Redactor>,
    pub(super) spec: Arc<PipelineSpec>,
    pub(super) max_output_bytes: usize,
    pub(super) max_node_output_bytes: usize,
}

impl ResultGuard {
    pub(in crate::execution::script_run) fn new(
        redactor: Arc<Redactor>,
        spec: Arc<PipelineSpec>,
        max_output_bytes: usize,
        max_node_output_bytes: usize,
    ) -> Self {
        Self {
            redactor,
            spec,
            max_output_bytes,
            max_node_output_bytes,
        }
    }

    pub(in crate::execution::script_run) fn protect_settlement(
        &self,
        call: &HostCall,
        mut output: CallOutput,
        policy: &ResolvedMiddleware,
    ) -> CallOutput {
        if let Ok(value) = &mut output.js {
            if !self.protect_result(call, value, policy) {
                return output.privacy_blocked();
            }
            if call.kind == HostKind::Custom
                && let Err(failure) = self.check_custom_size("result", value)
            {
                output = CallOutput::rejected(failure);
            }
        }
        let Ok(value) = &output.js else {
            return self.protect_rejection(output, policy);
        };
        if let Some(
            NodeFailure::NodePayloadFailure { stderr_tail, .. }
            | NodeFailure::TimedOut { stderr_tail, .. },
        ) = &mut output.failure
        {
            *stderr_tail = value["stderr"]
                .as_str()
                .map(|stderr| truncate_tail(stderr, self.max_output_bytes));
        }
        output
    }

    fn protect_rejection(&self, mut output: CallOutput, policy: &ResolvedMiddleware) -> CallOutput {
        let Err(detail) = &mut output.js else {
            unreachable!("rejection protection requires a rejected call");
        };
        let boundary = Boundary::Structured {
            protected: &["/kind"],
            is_valid: &|value| value["message"].is_string(),
        };
        let Some(mut failure) = output
            .failure
            .take()
            .or_else(|| serde_json::from_value(detail.clone()).ok())
        else {
            return output.privacy_blocked();
        };
        let protected = if policy.pii.is_none() && self.redactor.is_noop() {
            true
        } else if policy.pii.is_none() {
            self.redactor.with_snapshot(|snapshot| {
                if rejection_shape_is_clear(detail, snapshot) {
                    redact_failure_text(&mut failure, snapshot);
                    snapshot.protect_json(&mut detail["message"], Boundary::Content);
                    true
                } else {
                    snapshot.protect_json(detail, boundary)
                        && update_protected_failure(detail, &mut failure)
                }
            })
        } else {
            // Keep one aggregate privacy evaluation for recognizers and pointer rules.
            self.redactor.protect_json(detail, policy, boundary)
                && update_protected_failure(detail, &mut failure)
        };
        if !protected {
            return output.privacy_blocked();
        }
        let message = (detail["message"] != failure.message()).then(|| {
            truncate_excerpt(
                detail["message"].as_str().unwrap_or_default(),
                self.max_output_bytes,
            )
        });
        self.bound_failure(&mut failure);
        let mut safe = CallOutput::rejected(failure);
        if let (Some(message), Err(detail)) = (message, &mut safe.js) {
            detail["message"] = Value::String(message);
        }
        safe.usage = output.usage;
        safe.cutoff_publication = output.cutoff_publication;
        safe
    }

    pub(in crate::execution::script_run) fn custom_panic_output(
        &self,
        failure: NodeFailure,
    ) -> CallOutput {
        let policy = self.spec.default_middleware();
        self.protect_rejection(CallOutput::rejected(failure), &policy)
    }

    pub(in crate::execution::script_run) fn recheck_custom_output(
        &self,
        mut output: CallOutput,
        snapshot: &RedactionSnapshot<'_>,
    ) -> CallOutput {
        let policy = self.spec.default_middleware();
        match &mut output.js {
            Ok(value) => {
                if protect_custom_publication(value, Boundary::Content, &policy, snapshot)
                    && self.check_custom_size("result", value).is_ok()
                {
                    return output;
                }
            },
            Err(detail) => {
                let boundary = Boundary::Structured {
                    protected: &["/kind"],
                    is_valid: &|value| value["message"].is_string(),
                };
                if protect_custom_publication(detail, boundary, &policy, snapshot)
                    && let Ok(failure) = serde_json::from_value::<NodeFailure>(detail.clone())
                {
                    output.failure = Some(failure);
                    return output;
                }
            },
        }

        let mut refused = output.privacy_blocked();
        if let Err(detail) = &mut refused.js {
            snapshot.protect_json(&mut detail["message"], Boundary::Content);
        }
        refused
    }

    fn protect_result(
        &self,
        call: &HostCall,
        value: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        let boundary = match call.kind {
            HostKind::Agent => return self.protect_agent_result(call, value, policy),
            HostKind::Cmd => Boundary::Structured {
                protected: &["/ok", "/exit_code", "/signal", "/timed_out"],
                is_valid: &|value| value["stdout"].is_string() && value["stderr"].is_string(),
            },
            HostKind::Worktree => Boundary::Identity,
            HostKind::Custom => Boundary::Content,
            HostKind::Merge => {
                if policy.pii.is_some()
                    && let Some(steps) = value["results"].as_array_mut()
                {
                    for step in steps {
                        if let Some(tail) = step.get_mut("stderr_tail") {
                            *tail = json!("[output omitted: incomplete git diagnostic]");
                        }
                    }
                }
                Boundary::Content
            },
        };
        self.redactor.protect_json(value, policy, boundary)
    }

    /// The transcript is protected per message, so the size cap applies to
    /// each message rather than to the whole conversation.
    fn protect_agent_result(
        &self,
        call: &HostCall,
        value: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> bool {
        // Custom executors may return no transcript.
        let transcript = take_array(value, "transcript");
        let boundary = Boundary::Structured {
            protected: &["/usage", "/finish_reason"],
            is_valid: &|value| self.valid_agent_result(&call.name, value),
        };
        if !self.redactor.protect_json(value, policy, boundary) {
            return false;
        }
        let Some(messages) = transcript else {
            return true;
        };
        let guard = MessageGuard {
            redactor: &self.redactor,
            policy,
            call,
        };
        let Some(messages) = guard.protect("transcript", messages) else {
            return false;
        };
        value["transcript"] = Value::Array(messages);
        true
    }

    fn valid_agent_result(&self, name: &str, value: &Value) -> bool {
        value.get("text").is_some()
            && value.get("state").is_some()
            && self.spec.agents[name]
                .output_schema
                .as_ref()
                .is_none_or(|schema| {
                    value.get("json").is_some_and(|output| {
                        jsonschema::validator_for(schema)
                            .is_ok_and(|validator| validator.is_valid(output))
                    })
                })
    }

    fn bound_failure(&self, failure: &mut NodeFailure) {
        let max = self.max_output_bytes;
        match failure {
            NodeFailure::ExecutorError { error } => *error = truncate_tail(error, max),
            NodeFailure::ToolDenied {
                tool_name, reason, ..
            } => {
                *tool_name = truncate_excerpt(tool_name, max);
                *reason = truncate_excerpt(reason, max);
            },
            NodeFailure::ContextOverflow { reason } => *reason = truncate_excerpt(reason, max),
            NodeFailure::OutputSchemaViolation { errors } => {
                for error in errors {
                    *error = truncate_excerpt(error, max);
                }
            },
            _ => {},
        }
    }
}

fn rejection_shape_is_clear(detail: &Value, snapshot: &RedactionSnapshot<'_>) -> bool {
    detail.as_object().is_some_and(|fields| {
        fields.iter().all(|(key, value)| {
            snapshot.protect_json(&mut json!(key), Boundary::Identity)
                && (!matches!(key.as_str(), "kind" | "reason_code" | "budget_kind")
                    || snapshot.protect_json(&mut value.clone(), Boundary::Identity))
        })
    })
}

/// Redact one string as content under the run's secret snapshot.
pub(in crate::execution::script_run) fn protect_text(
    snapshot: &RedactionSnapshot<'_>,
    text: String,
) -> String {
    let mut value = Value::String(text);
    snapshot.protect_json(&mut value, Boundary::Content);
    let Value::String(clean) = value else {
        unreachable!("redacting text preserves its JSON type");
    };
    clean
}

fn redact_failure_text(failure: &mut NodeFailure, snapshot: &RedactionSnapshot<'_>) {
    let redact = |text: &mut String| *text = protect_text(snapshot, std::mem::take(text));
    match failure {
        NodeFailure::NoExecutorRegistered { node_kind } => redact(node_kind),
        NodeFailure::ExecutorError { error } => redact(error),
        NodeFailure::ToolDenied {
            tool_name, reason, ..
        } => {
            redact(tool_name);
            redact(reason);
        },
        NodeFailure::ContextOverflow { reason } | NodeFailure::Cancelled { reason } => {
            redact(reason);
        },
        NodeFailure::OutputSchemaViolation { errors } => errors.iter_mut().for_each(redact),
        NodeFailure::NodePayloadFailure { stderr_tail, .. }
        | NodeFailure::TimedOut { stderr_tail, .. } => {
            if let Some(tail) = stderr_tail {
                redact(tail);
            }
        },
        NodeFailure::IterationLimitExceeded { .. }
        | NodeFailure::BudgetExceeded { .. }
        | NodeFailure::PrivacyBlocked => {},
    }
}

fn update_protected_failure(detail: &Value, failure: &mut NodeFailure) -> bool {
    if let Ok(protected) = serde_json::from_value::<NodeFailure>(detail.clone()) {
        *failure = protected;
        true
    } else {
        false
    }
}

fn protect_custom_publication(
    value: &mut Value,
    boundary: Boundary<'_>,
    policy: &ResolvedMiddleware,
    snapshot: &RedactionSnapshot<'_>,
) -> bool {
    if policy.pii.is_none() {
        return snapshot.protect_json(value, boundary);
    }

    // Active PII policy treats a change to any JSON key as a refusal.
    if !custom_keys_are_safe(value, snapshot) || !snapshot.protect_json(value, boundary) {
        return false;
    }
    match privacy::apply(Payload::Json(value), boundary, policy, None).disposition {
        Disposition::Unchanged => true,
        // A middleware replacement must also be safe under the current matcher.
        Disposition::Redacted => snapshot.protect_json(value, Boundary::Identity),
        Disposition::Blocked(_) => false,
    }
}

fn custom_keys_are_safe(value: &Value, snapshot: &RedactionSnapshot<'_>) -> bool {
    match value {
        Value::Object(entries) => entries.iter().all(|(key, item)| {
            snapshot.protect_json(&mut Value::String(key.clone()), Boundary::Identity)
                && custom_keys_are_safe(item, snapshot)
        }),
        Value::Array(items) => items
            .iter()
            .all(|item| custom_keys_are_safe(item, snapshot)),
        _ => true,
    }
}
