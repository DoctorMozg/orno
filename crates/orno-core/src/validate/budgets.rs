//! Retry, budget, pricing coverage, and output-schema semantic checks.

use std::collections::BTreeSet;

use crate::llm::output_schema::OutputSchema;
use crate::pipeline::schema::{
    AgentConfig, AgentPolicy, MAX_RECOVERY_RETRIES, OnHistoryOverflow, OnIterationLimit,
    RetryPolicy,
};
use crate::pipeline::spec::PipelineSpec;

/// `at` names the scope, `retry` for the plan or `agents.<name>.retry`.
pub(super) fn validate_retry(at: &str, retry: &RetryPolicy, errors: &mut Vec<String>) {
    if !(1..=10).contains(&retry.max_attempts) {
        errors.push(format!("{at}.max_attempts must be between 1 and 10"));
    }
    if retry.base_delay_ms == 0 {
        errors.push(format!("{at}.base_delay_ms must be greater than zero"));
    }
    if retry.max_delay_ms < retry.base_delay_ms {
        errors.push(format!(
            "{at}.max_delay_ms must be at least base_delay_ms ({})",
            retry.base_delay_ms
        ));
    }
}

/// `window` is the agent's effective context budget window, if any: a
/// response that fills it leaves no room for the prompt.
pub(super) fn validate_output_cap(
    name: &str,
    policy: &AgentPolicy,
    window: Option<u32>,
    errors: &mut Vec<String>,
) {
    let Some(cap) = policy.max_output_tokens else {
        return;
    };
    if cap == 0 {
        errors.push(format!("agent `{name}`: max_output_tokens must be > 0"));
    } else if let Some(window) = window
        && cap >= window
    {
        errors.push(format!(
            "agent `{name}`: max_output_tokens ({cap}) must be below the context budget's \
             window_tokens ({window})"
        ));
    }
}

pub(super) fn validate_budgets(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    let policy = &config.policy;
    if policy.max_iterations == 0 {
        errors.push(format!("agent `{name}`: max_iterations must be > 0"));
    }
    if policy.max_total_tokens == 0 {
        errors.push(format!("agent `{name}`: max_total_tokens must be > 0"));
    }
    if policy.max_tool_calls == 0 && !config.allowed_tools.is_empty() {
        errors.push(format!(
            "agent `{name}`: max_tool_calls is 0 but agent has allowed_tools"
        ));
    }
    for (field, value) in [
        ("max_parse_retries", Some(policy.max_parse_retries)),
        ("max_output_corrections", policy.max_output_corrections),
    ] {
        if value.is_some_and(|v| v > MAX_RECOVERY_RETRIES) {
            errors.push(format!(
                "agent `{name}`: {field} must be at most {MAX_RECOVERY_RETRIES}"
            ));
        }
    }
    if policy.max_output_corrections.is_some() && config.output_schema.is_none() {
        errors.push(format!(
            "agent `{name}`: max_output_corrections needs an output_schema"
        ));
    }
    if policy.on_iteration_limit == OnIterationLimit::WrapUp {
        if config.output_schema.is_some() {
            errors.push(format!(
                "agent `{name}`: on_iteration_limit `wrap_up` conflicts with output_schema, \
                 which already keeps the last turn for `Respond`"
            ));
        }
        if policy.max_iterations < 2 {
            errors.push(format!(
                "agent `{name}`: on_iteration_limit `wrap_up` needs max_iterations >= 2, \
                 because the warning rides on an earlier turn's tool result"
            ));
        }
    }
    if policy.on_history_overflow == OnHistoryOverflow::Summarize
        && policy.max_message_history_bytes.is_none()
    {
        errors.push(format!(
            "agent `{name}`: on_history_overflow is `summarize` but \
             max_message_history_bytes is null, so the history never overflows"
        ));
    }
}

pub(super) fn validate_cost(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    if let Some(max) = config.policy.max_cost_usd
        && !(max.is_finite() && max > 0.0)
    {
        errors.push(format!(
            "agent `{name}`: max_cost_usd must be a finite number greater than zero"
        ));
    }
    if let Some(price) = &config.price {
        for (field, value) in [
            ("input_usd_per_mtok", Some(price.input_usd_per_mtok)),
            ("output_usd_per_mtok", Some(price.output_usd_per_mtok)),
            ("cache_read_usd_per_mtok", price.cache_read_usd_per_mtok),
            ("cache_write_usd_per_mtok", price.cache_write_usd_per_mtok),
            (
                "cache_write_1h_usd_per_mtok",
                price.cache_write_1h_usd_per_mtok,
            ),
        ]
        .into_iter()
        .filter_map(|(field, value)| Some((field, value?)))
        {
            if !(value.is_finite() && value >= 0.0) {
                errors.push(format!(
                    "agent `{name}`: price.{field} must be a finite number >= 0"
                ));
            }
        }
    }
}

/// A cost limit covers the whole subagent tree, so a call it cannot price
/// would silently escape it. Every agent reachable from a limited one must
/// declare a `price`.
pub(super) fn validate_cost_coverage(spec: &PipelineSpec, errors: &mut Vec<String>) {
    for (root, root_config) in &spec.agents {
        if root_config.policy.max_cost_usd.is_none() {
            continue;
        }
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut pending = vec![root.as_str()];
        while let Some(name) = pending.pop() {
            let Some(config) = spec.agents.get(name) else {
                continue;
            };
            if !seen.insert(name) {
                continue;
            }
            if config.price.is_none() {
                errors.push(if name == root {
                    format!("agent `{root}`: max_cost_usd is set but the agent has no `price`")
                } else {
                    format!(
                        "agent `{name}`: has no `price`, but it is reachable from agent \
                         `{root}`, which sets max_cost_usd"
                    )
                });
            }
            pending.extend(spec.delegated_children(config).map(|(name, _)| name));
        }
    }
}

pub(super) fn validate_output_schema(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    let Some(schema) = &config.output_schema else {
        return;
    };
    if let Err(problem) = OutputSchema::compile(schema) {
        errors.push(format!("agent `{name}`: {problem}"));
    }
    // `Respond` is a tool call, so a zero cap would fail every run.
    if config.policy.max_tool_calls == 0 {
        errors.push(format!(
            "agent `{name}`: output_schema is set but max_tool_calls is 0; \
             `Respond` counts as a tool call"
        ));
    }
}
