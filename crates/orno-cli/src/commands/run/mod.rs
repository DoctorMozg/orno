//! `orno run` and `orno sdk-run`: load pipelines, resolve env and secrets, and stream events.
//!
//! Sub-modules:
//! - `flags`        — parsed CLI flags (`RunFlags`, `SdkRunArgs`) and `RunnerConfig` mapping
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
pub(in crate::commands) mod flags;
pub(crate) mod js;
mod js_tape;
mod mcp;
mod sdk;
mod sdk_hooks;
mod sdk_out;
mod sdk_stdout;
pub(crate) mod secrets;
pub(in crate::commands) mod shared;
mod stdout_frame;
pub(super) mod transport;

pub use flags::RunFlags;
pub use js::{run_script, run_sdk};
