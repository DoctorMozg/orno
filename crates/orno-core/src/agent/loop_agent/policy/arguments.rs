//! Schema validation and privacy protection for tool-call arguments.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use jsonschema::Validator;
use serde_json::Value;

use crate::error::{AgentError, ToolError};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{BlockReason, Boundary, Decision, Disposition, Payload};
use crate::tool::ToolHandler;

use super::super::LoopAgent;
use super::ToolCall;
use super::network::{URL_KEYS, network_url};

/// Each tool's argument validator, built on its first checked call and kept for the run.
#[derive(Default)]
pub(in crate::agent::loop_agent) struct ArgumentValidators(Mutex<HashMap<String, Arc<Validator>>>);

impl ArgumentValidators {
    fn for_tool(&self, handler: &dyn ToolHandler) -> Option<Arc<Validator>> {
        let name = handler.name();
        if let Some(validator) = self.cached(name) {
            return Some(validator);
        }
        #[cfg(test)]
        crate::middleware::pipeline::counters::record(|c| c.validator_compiles += 1);
        let validator = Arc::new(jsonschema::validator_for(&handler.schema()).ok()?);
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), Arc::clone(&validator));
        Some(validator)
    }

    fn cached(&self, name: &str) -> Option<Arc<Validator>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
    }
}

fn protected_arguments(handler: &dyn ToolHandler, args: &Value) -> Vec<String> {
    let mut pointers = handler.protected_argument_pointers(args);
    let network = handler.gate_network_arguments();
    let remote_paths = handler.protect_target_paths();
    if network || remote_paths {
        collect_targets(args, "", None, (network, remote_paths), &mut pointers);
    }
    pointers
}

fn collect_targets(
    value: &Value,
    pointer: &str,
    key: Option<&str>,
    effects: (bool, bool),
    pointers: &mut Vec<String>,
) {
    let (network, remote_paths) = effects;
    let target_key = key.is_some_and(|key| {
        (network && URL_KEYS.contains(&key))
            || (remote_paths && matches!(key, "path" | "paths" | "cwd" | "directory"))
    });
    if target_key
        || (network
            && value
                .as_str()
                .is_some_and(|text| network_url(text, key).is_some()))
    {
        pointers.push(pointer.to_owned());
        return;
    }
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_targets(item, &format!("{pointer}/{index}"), key, effects, pointers);
            }
        },
        Value::Object(entries) => {
            for (key, item) in entries {
                let token = key.replace('~', "~0").replace('/', "~1");
                collect_targets(
                    item,
                    &format!("{pointer}/{token}"),
                    Some(key),
                    effects,
                    pointers,
                );
            }
        },
        _ => {},
    }
}

fn args_schema_error(name: &str, message: &str) -> AgentError {
    AgentError::Tool {
        name: name.to_owned(),
        source: ToolError::InvalidArgs {
            name: name.to_owned(),
            message: message.to_owned(),
        },
    }
}

fn privacy_refusal(reason: BlockReason) -> AgentError {
    AgentError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(reason),
            rules: Vec::new(),
        },
    }
}

impl LoopAgent {
    pub(in crate::agent::loop_agent) fn protect_denied_arguments(
        &self,
        middleware: &ResolvedMiddleware,
        args: &mut Value,
    ) {
        if self
            .apply_privacy(middleware, Payload::Json(args), Boundary::Content)
            .is_err()
        {
            *args = Value::Object(serde_json::Map::new());
        }
        self.config.redactor.redact_json(args);
    }

    pub(super) fn prepare_arguments(
        &self,
        call: &ToolCall<'_>,
        args: &mut Value,
    ) -> Result<(), AgentError> {
        let pii = call.middleware.pii.is_some();
        if !pii && call.handler.preserve_arguments_without_pii() {
            return Ok(());
        }

        let secret_candidate = (!pii && !self.config.redactor.is_noop())
            .then(|| {
                let mut candidate = args.clone();
                self.config.redactor.redact_json(&mut candidate);
                candidate
            })
            .filter(|candidate| candidate != args);
        if !pii && secret_candidate.is_none() {
            return Ok(());
        }

        // The handler's full declaration is authoritative even if tool selection
        // omitted it from the provider request.
        let wire_name = &call.tool_call.fn_name;
        let validator = call
            .validators
            .for_tool(call.handler)
            .ok_or_else(|| args_schema_error(wire_name, "tool has an invalid argument schema"))?;
        let protected = protected_arguments(call.handler, args);
        let is_valid = |value: &Value| validator.is_valid(value);
        if pii {
            let pointers = protected.iter().map(String::as_str).collect::<Vec<_>>();
            self.apply_privacy(
                call.middleware,
                Payload::Json(args),
                Boundary::Structured {
                    protected: &pointers,
                    is_valid: &is_valid,
                },
            )?;
        } else if let Some(candidate) = secret_candidate {
            if protected
                .iter()
                .any(|path| args.pointer(path) != candidate.pointer(path))
            {
                return Err(privacy_refusal(BlockReason::Identity));
            }
            if !is_valid(&candidate) {
                return Err(privacy_refusal(BlockReason::Schema));
            }
            *args = candidate;
        }
        let original = &call.tool_call.fn_arguments;
        if args != original
            && protected_arguments(call.handler, args)
                .iter()
                .any(|path| args.pointer(path) != original.pointer(path))
        {
            return Err(privacy_refusal(BlockReason::Identity));
        }

        if call.handler.validate_protected_arguments() && !is_valid(args) {
            return Err(args_schema_error(
                wire_name,
                "arguments do not match the tool schema",
            ));
        }
        Ok(())
    }
}
