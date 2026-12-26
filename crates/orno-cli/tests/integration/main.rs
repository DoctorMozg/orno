//! Unified integration test binary for `orno`.

mod cli;
#[cfg(feature = "test-transport")]
mod draft;
#[cfg(unix)]
mod middleware_bench;
mod middleware_compat;
mod middleware_runtime;
mod progress;
mod script;
#[cfg(target_os = "linux")]
mod script_sandbox;
mod script_tape;
mod sdk_run;
mod sdk_tape;
#[cfg(unix)]
mod secrets_pipe;
mod staged_review;
mod worktree;
