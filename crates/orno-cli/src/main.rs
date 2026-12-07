#![allow(missing_docs)] // binary crate; docs target is orno-core
#![allow(unreachable_pub)] // clap derive produces pub types we don't re-export
#![allow(clippy::print_stdout)] // CLI subcommands (schema, validate) write to stdout intentionally
#![allow(clippy::print_stderr)] // main() error handler writes to stderr intentionally

mod cli;
mod commands;

use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use clap::Parser;
use time::format_description::well_known::Rfc3339;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::dynamic_filter_fn;
use tracing_subscriber::fmt::time::UtcTime;
use tracing_subscriber::prelude::*;

use crate::cli::{Cli, Command};
use crate::commands::Interrupted;
use orno_core::execution::{DEFAULT_MAX_PARALLEL_CALLS, RunnerConfig};

/// Default cap on captured stderr in failure WARNs when `--verbose`
/// is passed without an explicit `--stderr-tail-bytes`. Verbose mode
/// is opt-in for operators who already accept that tool output may
/// surface; the higher cap matches the intent.
const VERBOSE_DEFAULT_TAIL_BYTES: usize = 65_536;

static SUPPRESS_MCP_DEPENDENCY_TRACING: AtomicBool = AtomicBool::new(false);

fn suppress_mcp_dependency_tracing() {
    // Keep the filter active until exit because background tasks can log during shutdown.
    SUPPRESS_MCP_DEPENDENCY_TRACING.store(true, Ordering::Relaxed);
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let args = Cli::parse();

    // Verbose flag is read once here so tracing init and the runner
    // config see the same value. Other subcommands ignore it.
    let verbose = matches!(&args.command, Command::Run { verbose: true, .. });
    init_tracing(verbose);

    match dispatch(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            // Signal path: `run` / `replay` already emitted a sentinel
            // `RunFinished { ok: false }` and (for `run`) drained MCP
            // servers. Exit 130/143 silently — printing "error:
            // interrupted by SIGINT" would noise up CI logs for a
            // deliberate cancellation.
            if let Some(Interrupted(sig)) = err.downcast_ref() {
                return ExitCode::from(sig.exit_code());
            }
            // `{:#}` walks the anyhow source chain on a single line.
            // Without it, only the top-level message reaches stderr in
            // release builds and the actual cause is invisible.
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        },
    }
}

async fn dispatch(args: Cli) -> Result<()> {
    match args.command {
        Command::SdkRun => commands::run::run_sdk().await,
        Command::Run {
            pipeline,
            env,
            env_file,
            secrets_file,
            verbose,
            stderr_tail_bytes,
            max_node_output_bytes,
            max_parallel,
            record,
            resume,
            progress,
        } => {
            let flags = commands::run::RunFlags {
                inline_env: env,
                env_files: env_file,
                secrets_files: secrets_file,
                max_output_bytes: stderr_tail_bytes.unwrap_or(if verbose {
                    VERBOSE_DEFAULT_TAIL_BYTES
                } else {
                    2048
                }),
                max_node_output_bytes: max_node_output_bytes
                    .unwrap_or(RunnerConfig::default().max_node_output_bytes),
                max_parallel_calls: max_parallel.map_or(DEFAULT_MAX_PARALLEL_CALLS, |n| {
                    usize::try_from(n).unwrap_or(usize::MAX)
                }),
                record,
                resume,
                progress,
            };
            commands::run::run_script(&pipeline, flags).await
        },
        Command::Replay {
            recording,
            script,
            progress,
        } => commands::replay::run(&recording, script.as_deref(), progress).await,
        Command::Validate { pipeline, env } => {
            commands::validate::run(&pipeline, &commands::run::RunFlags::from(env))
        },
        Command::Plan { pipeline, env } => {
            commands::plan::run(&pipeline, &commands::run::RunFlags::from(env))
        },
        Command::Draft {
            goal,
            provider,
            model,
            output,
        } => commands::draft::run(&goal, &provider, &model, &output).await,
        Command::Schema { events } => commands::schema::run(events),
        Command::Types => commands::types::run(),
        Command::Completions { shell } => commands::completions::run(shell),
    }
}

/// Tracing goes to stderr as JSON so users can pipe CI logs straight
/// into their log pipeline. Pipeline output (event envelopes, schema)
/// goes to stdout — keeping the two streams separable by design.
/// Timestamps match the `EventEnvelope.timestamp` format (RFC 3339 UTC)
/// so a run's stdout and stderr are trivially joinable on wall clock.
///
/// `verbose` bumps the default filter from `info` to `debug` so users
/// get richer tracing without touching `RUST_LOG`. An explicit `RUST_LOG`
/// sets the log levels within the run's privacy restrictions.
fn init_tracing(verbose: bool) {
    let default_level = if verbose { "debug" } else { "info" };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .with_timer(UtcTime::new(Rfc3339))
        .json()
        .finish()
        .with(dynamic_filter_fn(|metadata, _| {
            let target = metadata.target();
            !(SUPPRESS_MCP_DEPENDENCY_TRACING.load(Ordering::Relaxed)
                && (target == "rmcp" || target.starts_with("rmcp::")))
        }))
        .init();
}
