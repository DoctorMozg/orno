//! Process tracing initialization and MCP dependency log suppression.

use std::sync::atomic::{AtomicBool, Ordering};

use time::format_description::well_known::Rfc3339;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::dynamic_filter_fn;
use tracing_subscriber::fmt::time::UtcTime;
use tracing_subscriber::prelude::*;

static SUPPRESS_MCP_DEPENDENCY_TRACING: AtomicBool = AtomicBool::new(false);

pub(crate) fn suppress_mcp_dependency_tracing() {
    // Keep the filter active until exit because background tasks can log during shutdown.
    SUPPRESS_MCP_DEPENDENCY_TRACING.store(true, Ordering::Relaxed);
}

/// Tracing goes to stderr as JSON so CI logs and stdout event streams stay
/// separable and joinable on RFC 3339 UTC timestamps.
pub(crate) fn init_tracing(verbose: bool) {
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
