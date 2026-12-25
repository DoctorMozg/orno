//! Decode SDK `StartRequest` limit overrides into `RunnerConfig` using the CLI range rules.

use serde_json::Number;

use crate::execution::config::RunnerConfig;
use crate::execution::sdk_protocol::StartRequest;

/// Checks a parallel-call limit against the range `--max-parallel` and the
/// SDK `max_parallel` option share, so both refuse the same values.
pub fn max_parallel_calls(value: u64) -> Result<usize, String> {
    let max = u64::from(u32::MAX);
    if !(1..=max).contains(&value) {
        return Err(format!("must be from 1 to {max}, got {value}"));
    }
    usize::try_from(value).map_err(|_| format!("{value} does not fit this platform"))
}

/// Match the limits and defaults of the corresponding CLI flags.
pub fn runner_config_from_start(request: &StartRequest) -> Result<RunnerConfig, String> {
    let defaults = RunnerConfig::default();
    let max_parallel_calls = match option_count("max_parallel", request.max_parallel.as_ref())? {
        Some(value) => max_parallel_calls(value)
            .map_err(|reason| format!("SDK option `max_parallel` {reason}"))?,
        None => defaults.max_parallel_calls,
    };
    Ok(RunnerConfig {
        max_output_bytes: option_bytes("excerpt_bytes", request.excerpt_bytes.as_ref())?
            .unwrap_or(defaults.max_output_bytes),
        max_node_output_bytes: option_bytes(
            "max_node_output_bytes",
            request.max_node_output_bytes.as_ref(),
        )?
        .unwrap_or(defaults.max_node_output_bytes),
        max_parallel_calls,
    })
}

fn option_count(option: &str, value: Option<&Number>) -> Result<Option<u64>, String> {
    value
        .map(|number| {
            number.as_u64().ok_or_else(|| {
                format!("SDK option `{option}` must be a non-negative integer, got {number}")
            })
        })
        .transpose()
}

fn option_bytes(option: &str, value: Option<&Number>) -> Result<Option<usize>, String> {
    option_count(option, value)?
        .map(|bytes| {
            usize::try_from(bytes)
                .map_err(|_| format!("SDK option `{option}` is too large, got {bytes}"))
        })
        .transpose()
}
