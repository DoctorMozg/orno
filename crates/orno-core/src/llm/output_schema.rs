//! `output_schema` support: the compiled schema, the synthetic `Respond`
//! tool built from it, and the cap on corrective feedback.

use serde_json::Value;

use crate::llm::OrnoChatTool;

/// Wire and declared name of the synthetic tool the agent finishes through.
pub(crate) const RESPOND_TOOL: &str = "Respond";

/// Schema violations reported per feedback, so a huge instance cannot
/// flood the history or the failure event.
const MAX_REPORTED_ERRORS: usize = 10;

/// A compiled `output_schema` plus the original document that is sent to
/// the provider as the `Respond` parameters.
pub(crate) struct OutputSchema {
    schema: Value,
    validator: jsonschema::Validator,
}

impl OutputSchema {
    /// Compile `schema` and require an object root, because providers only
    /// accept object-typed tool parameters.
    ///
    /// Errors: a message naming the problem; the caller adds the agent name.
    pub(crate) fn compile(schema: &Value) -> Result<Self, String> {
        if schema.get("type").and_then(Value::as_str) != Some("object") {
            return Err("output_schema must have `\"type\": \"object\"` at its root".to_string());
        }
        let validator = jsonschema::validator_for(schema)
            .map_err(|e| format!("output_schema is not a valid JSON Schema: {e}"))?;
        Ok(Self {
            schema: schema.clone(),
            validator,
        })
    }

    pub(crate) fn tool(&self) -> OrnoChatTool {
        OrnoChatTool {
            name: RESPOND_TOOL.to_string(),
            description: "Deliver your final answer. The task is not complete until you call \
                          this tool; the arguments must match the schema."
                .to_string(),
            schema: self.schema.clone(),
        }
    }

    pub(crate) fn is_valid(&self, args: &Value) -> bool {
        self.validator.is_valid(args)
    }

    fn violations(&self, args: &Value) -> Vec<String> {
        self.validator
            .iter_errors(args)
            .take(MAX_REPORTED_ERRORS)
            .map(|e| {
                let path = e.instance_path().to_string();
                if path.is_empty() {
                    e.to_string()
                } else {
                    format!("{path}: {e}")
                }
            })
            .collect()
    }
}

/// What the loop should do after judging one attempt to finish.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Verdict {
    Accepted,
    /// Feed these errors back to the model and keep looping.
    Retry(Vec<String>),
    /// The correction budget is spent; fail the run with these errors.
    Exhausted(Vec<String>),
}

/// Per-run output contract: the schema and how many corrections are spent.
/// Invalid `Respond` calls and plain-text finishes share `max_corrections`;
/// the rejection after it is spent is terminal.
pub(crate) struct OutputContract {
    schema: OutputSchema,
    corrections: u8,
    max_corrections: u8,
}

impl OutputContract {
    pub(crate) fn new(schema: OutputSchema, max_corrections: u8) -> Self {
        Self {
            schema,
            corrections: 0,
            max_corrections,
        }
    }

    pub(crate) fn tool(&self) -> OrnoChatTool {
        self.schema.tool()
    }

    pub(crate) fn is_valid(&self, args: &Value) -> bool {
        self.schema.is_valid(args)
    }

    /// Judge the arguments of one `Respond` call.
    pub(crate) fn judge(&mut self, args: &Value) -> Verdict {
        let errors = self.schema.violations(args);
        if errors.is_empty() {
            Verdict::Accepted
        } else {
            self.reject(errors)
        }
    }

    /// Spend a correction using only schema metadata. Validation errors can
    /// contain instance values and even instance-derived property names.
    pub(crate) fn reject_protected(&mut self, args: &Value) -> Verdict {
        let errors = self
            .schema
            .validator
            .iter_errors(args)
            .take(MAX_REPORTED_ERRORS)
            .map(|error| format!("violated schema constraint at #{}", error.schema_path()))
            .collect();
        self.reject(errors)
    }

    /// Judge a turn that ended in plain text without calling `Respond`.
    pub(crate) fn missing_respond(&mut self) -> Verdict {
        self.reject(vec![format!(
            "the turn ended without calling `{RESPOND_TOOL}`"
        )])
    }

    fn reject(&mut self, errors: Vec<String>) -> Verdict {
        self.corrections += 1;
        if self.corrections > self.max_corrections {
            Verdict::Exhausted(errors)
        } else {
            Verdict::Retry(errors)
        }
    }
}

/// Tool-result text fed back after an invalid `Respond` call.
pub(crate) fn invalid_args_feedback(errors: &[String]) -> String {
    format!(
        "error: arguments do not match the output schema:\n- {}\nCall `{RESPOND_TOOL}` again with corrected arguments.",
        errors.join("\n- "),
    )
}

/// User message sent after a plain-text finish.
pub(crate) fn missing_respond_feedback() -> String {
    format!("Your answer was not delivered. Call the `{RESPOND_TOOL}` tool with your final answer.")
}

/// Tool-result text for a call refused because the calls left are kept for
/// answers: this agent's `Respond` when `respond` is set, else its caller's.
pub(crate) fn reserved_turn_feedback(respond: bool) -> String {
    if respond {
        format!(
            "not run: only `{RESPOND_TOOL}` can run now. Call `{RESPOND_TOOL}` with what you \
             have and say what is left unfinished."
        )
    } else {
        "not run: the tool calls left are kept for the calling agent's answer. Reply now with \
         what you have and say what is left unfinished."
            .to_string()
    }
}

/// Appended to the last tool result before the turn where only `Respond` runs.
pub(crate) fn final_turn_notice() -> String {
    format!(
        "Your tool budget is spent: on your next turn only `{RESPOND_TOOL}` will run. Call \
         `{RESPOND_TOOL}` now with what you have and say what is left unfinished."
    )
}

#[cfg(test)]
mod tests;
