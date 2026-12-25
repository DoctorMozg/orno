//! Request validation and initial [`RunState`] construction.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::agent::{AgentRequest, BudgetScope};
use crate::error::AgentError;
use crate::llm::OrnoChatTool;
use crate::llm::output_schema::{OutputContract, OutputSchema};
use crate::middleware::budget::ContextFit;
use crate::pipeline::DEFAULT_OUTPUT_CORRECTIONS;

use super::super::history::History;
use super::super::policy::ArgumentValidators;
use super::super::turns::check_seeded_history;
use super::super::{LoopAgent, check_tool_alias, wire_name};
use super::state::RunState;
use super::usage::UsageCharger;

impl LoopAgent {
    pub(super) fn validate_request<'a>(
        &self,
        req: &'a AgentRequest,
    ) -> Result<HashMap<String, &'a str>, AgentError> {
        if req.policy.max_iterations == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_iterations must be >= 1".to_string(),
            ));
        }
        if req.initial_prompt.is_empty() && req.history.is_empty() {
            return Err(AgentError::InvalidPolicy(
                "initial_prompt must be non-empty when history is empty".to_string(),
            ));
        }
        check_seeded_history(&req.history).map_err(AgentError::InvalidPolicy)?;

        let mut registered = HashSet::new();
        for handler in &self.config.tools {
            if !registered.insert(handler.name()) {
                return Err(AgentError::InvalidPolicy(format!(
                    "duplicate registered tool `{}`",
                    handler.name()
                )));
            }
        }

        let mut by_wire = HashMap::new();
        for name in &req.allowed_tools {
            if let Some(reason) =
                check_tool_alias(&mut by_wire, name, req.output_schema.is_some()).next()
            {
                return Err(AgentError::InvalidPolicy(reason));
            }
        }

        // Fail up-front so the model never sees a schema it cannot call.
        for name in &req.allowed_tools {
            let handler = self
                .find_handler(name)
                .ok_or_else(|| AgentError::UnregisteredTool { name: name.clone() })?;
            if handler.requires_jail() && req.policy.roots.is_empty() {
                return Err(AgentError::InvalidPolicy(format!(
                    "policy.roots must be non-empty for tool `{name}`, which requires a root jail"
                )));
            }
        }

        if req.output_schema.is_some() && req.policy.max_tool_calls == 0 {
            return Err(AgentError::InvalidPolicy(
                "max_tool_calls must be >= 1 when output_schema is set: `Respond` counts as a tool call"
                    .to_string(),
            ));
        }
        Ok(by_wire)
    }

    pub(super) fn new_run_state<'a>(
        &self,
        run_id: &'a str,
        node_id: &'a str,
        req: &'a AgentRequest,
        (state_buffer, wire_to_declared): (&'a Mutex<Value>, HashMap<String, &'a str>),
    ) -> Result<RunState<'a>, AgentError> {
        let allowed = || {
            self.config
                .tools
                .iter()
                .filter(|h| req.allowed_tools.iter().any(|n| n == h.name()))
        };
        let output = req
            .output_schema
            .as_ref()
            .map(|schema| {
                let corrections = req
                    .policy
                    .max_output_corrections
                    .unwrap_or(DEFAULT_OUTPUT_CORRECTIONS);
                OutputSchema::compile(schema)
                    .map(|schema| OutputContract::new(schema, corrections))
                    .map_err(|e| {
                        AgentError::InvalidPolicy(format!("agent `{}`: {e}", req.agent_name))
                    })
            })
            .transpose()?;
        let mut declared_tools: Vec<OrnoChatTool> = allowed()
            .map(|h| OrnoChatTool {
                name: wire_name(h.name()),
                description: h.description().to_string(),
                schema: h.schema(),
            })
            .collect();
        declared_tools.extend(output.as_ref().map(OutputContract::tool));
        // Linked to the parent scope so child spend counts against
        // every ancestor's limits.
        let budget = BudgetScope::new(
            req.policy.max_total_tokens,
            req.policy.max_cost_usd,
            req.policy.max_tool_calls,
            req.parent_budget.clone(),
        );
        let charger = UsageCharger::for_request(Arc::clone(&budget), req);
        let mut st = RunState {
            run_id,
            node_id,
            req,
            state_buffer,
            declared_tools: Arc::new(declared_tools),
            wire_to_declared,
            history: History::new(),
            seeded_prefix_len: 0,
            transcript: Vec::new(),
            context: ContextFit::default(),
            budget,
            charger,
            parse_retries_used: 0,
            output,
            iteration: 0,
            last_effort: Mutex::new(None),
            validators: ArgumentValidators::default(),
        };
        st.open_conversation();
        st.seeded_prefix_len = st.history.snapshot().len();
        Ok(st)
    }
}
