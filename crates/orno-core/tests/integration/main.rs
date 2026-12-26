//! Unified integration test binary for `orno-core`.
//!
//! Separate binaries remain only for suites that require isolation:
//! - `public_paths.rs` (checked across individual `--no-default-features` combinations in CI),
//! - `mcp_real.rs` (live ignored MCP server tests run via `--test mcp_real`),
//! - `mcp_fake/` (installs a process-global tracing subscriber in `traces.rs`).

#[path = "../../src/test_support/scoped_dispatch.rs"]
mod scoped_dispatch;

mod architecture;
#[cfg(feature = "script")]
mod custom_node;
mod embed_contract;
mod events_schema;
#[cfg(feature = "mcp-auth")]
mod mcp_oauth;
#[cfg(feature = "script")]
mod prepared_run;
#[cfg(unix)]
mod sandbox_backend;
#[cfg(feature = "script")]
mod script_entry;
mod secrets_audit;
#[cfg(feature = "script")]
mod tape_identity;
