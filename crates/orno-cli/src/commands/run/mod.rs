//! `orno run` and `orno sdk-run`: load pipelines, resolve env and secrets, and stream events.
//!
//! Sub-modules:
//! - `shared`       — leaf constants and refusal types shared across run modules
//! - `stdout_frame` — serialized SDK stdout frame and non-blocking write loop
//! - `file_output`  — isolated file-mode stdout sink with terminal flush grace
//! - `js`           — live/resume/replay orchestration for file and SDK runs
//! - `js_tape`      — `--record` / `--resume` recording setup and admission
//! - `mcp`          — MCP startup failure and interrupt reporting
//! - `sdk`          — SDK bridge, settlement engine, reply privacy, and wire repair
//! - `sdk_hooks`    — loop hooks answered by the SDK host
//! - `sdk_out`      — ordered, bounded SDK stdout queue drained by one writer thread
//! - `secrets`      — dotenv parsing, inline `-e` handling, `resolve_declared`, and redaction
//! - `transport`    — `GenAiTransport` and the test transport escape hatch

mod file_output;
pub(crate) mod js;
mod js_tape;
mod mcp;
mod sdk;
mod sdk_hooks;
mod sdk_out;
mod sdk_stdout;
pub(crate) mod secrets;
mod shared;
mod stdout_frame;
pub(super) mod transport;

use std::path::PathBuf;

use orno_core::execution::RunnerConfig;

pub use js::{run_script, run_sdk};
pub(crate) use js_tape::check_tape_env;
pub(in crate::commands) use shared::replay_run_inputs;

/// Parsed CLI flags for `orno sdk-run`.
#[derive(Debug, Default)]
pub struct SdkRunArgs {
    pub host: Option<String>,
    pub record: Option<PathBuf>,
    pub replay: Option<PathBuf>,
    pub resume: Option<PathBuf>,
}

impl From<crate::cli::SdkRunCli> for SdkRunArgs {
    fn from(cli: crate::cli::SdkRunCli) -> Self {
        Self {
            host: cli.host,
            record: cli.record,
            replay: cli.replay,
            resume: cli.resume,
        }
    }
}

impl From<crate::cli::EnvArgs> for RunFlags {
    /// Flags for `validate` / `plan`, which take only the env bindings.
    fn from(args: crate::cli::EnvArgs) -> Self {
        Self {
            inline_env: args.env,
            env_files: args.env_file,
            ..Self::default()
        }
    }
}

/// Parsed CLI flags consumed by the env/secrets resolver and the runner.
#[derive(Debug, Default)]
pub struct RunFlags {
    pub inline_env: Vec<String>,
    pub env_files: Vec<PathBuf>,
    pub secrets_files: Vec<PathBuf>,
    /// Threaded into `RunnerConfig.max_output_bytes`. The CLI resolves the
    /// default-vs-verbose policy before this struct is built.
    pub max_output_bytes: usize,
    /// Threaded into `RunnerConfig.max_node_output_bytes`. Caps a command's
    /// captured stdout/stderr per stream. Default 8 MiB (resolved by the CLI
    /// before this struct is built).
    pub max_node_output_bytes: usize,
    /// Threaded into `RunnerConfig.max_parallel_calls`.
    pub max_parallel_calls: usize,
    /// Where to write the call recording.
    pub record: Option<PathBuf>,
    /// The recording to answer calls from before going live.
    pub resume: Option<PathBuf>,
    /// Render progress on stderr.
    pub progress: bool,
}

/// Checks a parallel-call limit against the range `--max-parallel` and the
/// SDK `max_parallel` option share, so both refuse the same values.
pub(crate) fn max_parallel_calls(value: u64) -> Result<usize, String> {
    let max = u64::from(u32::MAX);
    if !(1..=max).contains(&value) {
        return Err(format!("must be from 1 to {max}, got {value}"));
    }
    usize::try_from(value).map_err(|_| format!("{value} does not fit this platform"))
}

fn runner_config(flags: &RunFlags) -> RunnerConfig {
    RunnerConfig {
        max_output_bytes: flags.max_output_bytes,
        max_node_output_bytes: flags.max_node_output_bytes,
        max_parallel_calls: flags.max_parallel_calls,
    }
}
