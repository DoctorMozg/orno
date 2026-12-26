use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use clap_complete::Shell;

#[derive(Parser, Debug)]
#[command(
    name = "orno",
    version,
    about = "CI-native runner for strict agentic loops written in JavaScript",
    long_about = None
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

/// Values for the names a JS pipeline declares in `export const env`.
#[derive(Args, Debug, Default)]
pub struct EnvArgs {
    /// Inline `KEY=VAL` binding for a name in the script's `export const env`.
    /// Repeatable; last flag wins. Refused for names in `export const
    /// secrets`, since argv leaks into shell history.
    #[arg(short = 'e', long = "env", value_name = "KEY=VAL")]
    pub env: Vec<String>,

    /// Dotenv file with values for the script's declared `env` names.
    /// Repeatable. Later files shadow earlier ones. On Unix, a file with
    /// group or other access may supply only declared environment values.
    #[arg(long = "env-file", value_name = "PATH")]
    pub env_file: Vec<PathBuf>,
}

/// CLI flags for the hidden `sdk-run` worker subcommand.
#[derive(Args, Debug, Default)]
pub struct SdkRunCli {
    /// SDK host identifier (`python` or `node`).
    #[arg(long = "host", value_name = "HOST")]
    pub host: Option<String>,

    /// Record every agent and command call to this file.
    #[arg(long = "record", value_name = "PATH")]
    pub record: Option<PathBuf>,

    /// Replay a recorded run offline.
    #[arg(long = "replay", value_name = "PATH")]
    pub replay: Option<PathBuf>,

    /// Resume a recorded run, running live from the first miss.
    #[arg(long = "resume", value_name = "PATH")]
    pub resume: Option<PathBuf>,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Private worker protocol for SDK clients.
    #[command(hide = true)]
    SdkRun(SdkRunCli),

    /// Execute a JS pipeline: a `.js` / `.mjs` file with `plan()` and `run()`.
    Run {
        /// Path to the pipeline file (`.js` or `.mjs`).
        pipeline: PathBuf,

        #[command(flatten)]
        env: EnvArgs,

        /// Dotenv file with values for the script's declared secrets.
        /// Repeatable; later files shadow earlier.
        #[arg(long = "secrets-file", value_name = "PATH")]
        secrets_file: Vec<PathBuf>,

        /// Verbose diagnostics: bumps tracing to `debug` (unless
        /// `RUST_LOG` is already set) and lifts the default
        /// `--stderr-tail-bytes` cap from 2 KB to 64 KB. Failure
        /// records always appear regardless; this flag controls how
        /// much detail they carry.
        #[arg(short = 'v', long = "verbose")]
        verbose: bool,

        /// Cap on captured stderr (and similarly bounded payloads) in
        /// failure diagnostics. Default 2048 in normal mode, 65536
        /// when `--verbose`. An explicit value here always wins.
        #[arg(long = "stderr-tail-bytes", value_name = "BYTES")]
        stderr_tail_bytes: Option<usize>,

        /// Cap on a command's captured `stdout` or `stderr`, per stream. A
        /// child that writes more on either stream has the captured prefix
        /// retained and a `node_output_truncated` envelope emitted; the
        /// child keeps running so it does not block on a full pipe buffer.
        /// Default 8 MiB. Distinct from `--stderr-tail-bytes` (which caps
        /// log-line excerpts only).
        #[arg(long = "max-node-output-bytes", value_name = "BYTES")]
        max_node_output_bytes: Option<usize>,

        /// Most `ctx.agent` / `ctx.cmd` calls that run at once; the rest
        /// wait their turn. Default 4.
        #[arg(long = "max-parallel", value_name = "N", value_parser = parse_max_parallel)]
        max_parallel: Option<usize>,

        /// Record every agent and command call to this file for
        /// `orno replay` and `--resume`. Fails if the file exists.
        #[arg(long = "record", value_name = "PATH")]
        record: Option<PathBuf>,

        /// Answer calls from this recording while each call's id and
        /// request match it, then run live from the first call that does
        /// not. The run keeps the recorded run id. Pair with `--record` to
        /// save the combined run.
        #[arg(long = "resume", value_name = "PATH")]
        resume: Option<PathBuf>,

        /// Show per-call progress and a phase summary on stderr.
        #[arg(long)]
        progress: bool,
    },

    /// Replay a recorded run. No LLM calls, no network, no MCP servers,
    /// no commands: every external interaction is served from the
    /// recording.
    Replay {
        /// Recording written by `orno run --record`.
        recording: PathBuf,

        /// The pipeline file to run, when it is not at the path the
        /// recording names.
        #[arg(long = "script", value_name = "PATH")]
        script: Option<PathBuf>,

        /// Show per-call progress and a phase summary on stderr.
        #[arg(long)]
        progress: bool,
    },

    /// Evaluate a pipeline's `plan()` and validate the spec it returns,
    /// without running it.
    Validate {
        /// Path to the pipeline file.
        pipeline: PathBuf,

        #[command(flatten)]
        env: EnvArgs,
    },

    /// Print the spec `plan()` returns as pretty JSON, with secrets shown as
    /// handles. No LLM calls, no tool execution, no network.
    Plan {
        /// Path to the pipeline file.
        pipeline: PathBuf,

        #[command(flatten)]
        env: EnvArgs,
    },

    /// Generate and validate a pipeline without executing its run function.
    Draft {
        /// Describe the workflow to generate.
        goal: String,
        /// Provider to use for drafting.
        #[arg(long, value_parser = clap::builder::PossibleValuesParser::new(orno_core::llm::KNOWN_PROVIDERS.iter().copied()))]
        provider: String,
        /// Provider-side model identifier for drafting.
        #[arg(long)]
        model: String,
        /// Path to a new .js or .mjs file.
        #[arg(long)]
        output: PathBuf,
    },

    /// Print the JSON Schema of the spec `plan()` returns to stdout.
    Schema {
        /// Print the schema of the event envelopes `orno run` writes instead.
        #[arg(long)]
        events: bool,
    },

    /// Print the TypeScript declarations (`orno.d.ts`) for pipeline
    /// scripts to stdout.
    Types,

    /// Generate shell completions.
    Completions {
        /// Shell to generate completions for.
        shell: Shell,
    },
}

fn parse_max_parallel(raw: &str) -> Result<usize, String> {
    let value = raw.parse::<u64>().map_err(|err| err.to_string())?;
    orno_core::execution::sdk_host::max_parallel_calls(value)
}

#[cfg(test)]
mod tests;
