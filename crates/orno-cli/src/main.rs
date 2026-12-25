#![allow(missing_docs)] // binary crate; docs target is orno-core
#![allow(unreachable_pub)] // clap derive produces pub types we don't re-export
#![allow(clippy::print_stdout)] // CLI subcommands (schema, validate) write to stdout intentionally
#![allow(clippy::print_stderr)] // main() error handler writes to stderr intentionally

mod cli;
mod commands;
mod tracing_setup;

use std::process::ExitCode;

use anyhow::Result;
use clap::Parser;

use crate::cli::{Cli, Command};
use crate::commands::Interrupted;
use orno_core::execution::{DEFAULT_MAX_PARALLEL_CALLS, RunnerConfig};

/// Default cap on captured stderr in failure WARNs when `--verbose`
/// is passed without an explicit `--stderr-tail-bytes`.
const VERBOSE_DEFAULT_TAIL_BYTES: usize = 65_536;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> ExitCode {
    let args = Cli::parse();

    let verbose = matches!(&args.command, Command::Run { verbose: true, .. });
    tracing_setup::init_tracing(verbose);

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
        Command::SdkRun(sdk) => commands::run::run_sdk(sdk.into()).await,
        Command::Run {
            pipeline,
            env,
            secrets_file,
            verbose,
            stderr_tail_bytes,
            max_node_output_bytes,
            max_parallel,
            record,
            resume,
            progress,
        } => {
            let defaults = RunnerConfig::default();
            let tail = if verbose {
                VERBOSE_DEFAULT_TAIL_BYTES
            } else {
                defaults.max_output_bytes
            };
            let flags = commands::run::RunFlags {
                secrets_files: secrets_file,
                max_output_bytes: stderr_tail_bytes.unwrap_or(tail),
                max_node_output_bytes: max_node_output_bytes
                    .unwrap_or(defaults.max_node_output_bytes),
                max_parallel_calls: max_parallel.unwrap_or(DEFAULT_MAX_PARALLEL_CALLS),
                record,
                resume,
                progress,
                ..commands::run::RunFlags::from(env)
            };
            commands::run::run_script(&pipeline, flags).await
        },
        Command::Replay {
            recording,
            script,
            progress,
        } => commands::replay::run(&recording, script.as_deref(), progress).await,
        Command::Validate { pipeline, env } => {
            commands::validate::run(&pipeline, &commands::run::RunFlags::from(env)).await
        },
        Command::Plan { pipeline, env } => {
            commands::plan::run(&pipeline, &commands::run::RunFlags::from(env)).await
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
