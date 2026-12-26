//! Parsed CLI flag structs and `RunnerConfig` conversion shared across run subcommands.

use std::path::PathBuf;

use orno_core::execution::RunnerConfig;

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

pub(super) fn runner_config(flags: &RunFlags) -> RunnerConfig {
    RunnerConfig {
        max_output_bytes: flags.max_output_bytes,
        max_node_output_bytes: flags.max_node_output_bytes,
        max_parallel_calls: flags.max_parallel_calls,
    }
}
