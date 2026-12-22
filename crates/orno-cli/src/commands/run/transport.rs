//! LLM transport selection: live `GenAiTransport`, or the test-only escape
//! hatch that swaps in `DummyTransport` / `ScriptedTransport` when the
//! `test-transport` feature is active.

use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(any(test, feature = "test-transport"))]
use anyhow::anyhow;
use anyhow::{Context, Result};

#[cfg(any(test, feature = "test-transport"))]
use orno_core::llm::{DummyTransport, ScriptedTransport};
use orno_core::llm::{GenAiTransport, LlmTransport};

/// Test-only escape hatch: when set to `dummy`, `orno run` swaps
/// `GenAiTransport` for `DummyTransport` so integration tests can
/// snapshot the event stream without a live API key. When set to
/// `scripted`, tests can drive multi-turn agent and subagent loops by
/// pre-seeding the response queue via `ORNO_TEST_SCRIPTED_TAPE`.
/// Only honored when the `test-transport` feature is
/// enabled (or `cfg(test)` is live for in-crate unit tests); a
/// stock `cargo install` build silently ignores the variable.
#[cfg(any(test, feature = "test-transport"))]
const TEST_TRANSPORT_ENV: &str = "ORNO_TEST_LLM_TRANSPORT";

/// Resolve the `LlmTransport` for a run. Honors the `ORNO_TEST_LLM_TRANSPORT`
/// escape hatch (`dummy` / `scripted`) only when the `test-transport`
/// feature is enabled (or in `cfg(test)` builds); production binaries
/// fall straight through to `GenAiTransport`.
pub(crate) fn build_transport<'a>(
    providers: impl IntoIterator<Item = &'a str>,
    secrets: &BTreeMap<String, String>,
) -> Result<Arc<dyn LlmTransport>> {
    if let Some(transport) = try_test_transport()? {
        return Ok(transport);
    }
    let transport =
        GenAiTransport::from_providers(providers, secrets).context("constructing LLM transport")?;
    Ok(Arc::new(transport))
}

/// Resolve the test-only `ORNO_TEST_LLM_TRANSPORT` escape hatch when
/// the `test-transport` feature (or `cfg(test)`) gates it in. Returns
/// `Some(transport)` for `dummy` / `scripted`, `None` otherwise — the
/// caller falls back to the live `GenAiTransport`. Misconfiguration of
/// the `scripted` mode (missing `ORNO_TEST_SCRIPTED_TAPE`, malformed
/// tape) surfaces as a structured anyhow error rather than a panic so
/// the integration harness can assert on a clean message.
#[cfg(any(test, feature = "test-transport"))]
pub(super) fn try_test_transport() -> Result<Option<Arc<dyn LlmTransport>>> {
    let Ok(val) = std::env::var(TEST_TRANSPORT_ENV) else {
        return Ok(None);
    };
    match val.as_str() {
        "dummy" => Ok(Some(Arc::new(DummyTransport))),
        "scripted" => {
            let tape_path = std::env::var("ORNO_TEST_SCRIPTED_TAPE").map_err(|_| {
                anyhow!("ORNO_TEST_SCRIPTED_TAPE must be set when ORNO_TEST_LLM_TRANSPORT=scripted")
            })?;
            let json = std::fs::read_to_string(&tape_path)
                .with_context(|| format!("reading scripted tape `{tape_path}`"))?;
            let responses: Vec<orno_core::llm::LlmResponse> = serde_json::from_str(&json)
                .with_context(|| {
                    format!("parsing scripted tape `{tape_path}` as Vec<LlmResponse>")
                })?;
            let mut transport = ScriptedTransport::new(responses);
            if let Ok(gate) = std::env::var("ORNO_TEST_SCRIPTED_STREAM_GATE") {
                transport = transport.with_stream_gate(gate);
            }
            if let Some(path) = std::env::var_os("ORNO_TEST_SCRIPTED_REQUESTS") {
                transport = transport.with_request_sink(path.into());
            }
            Ok(Some(Arc::new(transport)))
        },
        _ => Ok(None),
    }
}

/// Production-build counterpart to the cfg-gated `try_test_transport`.
/// Always returns `None` so the live `GenAiTransport` is the only
/// transport path a stock `cargo install` build can reach.
#[cfg(not(any(test, feature = "test-transport")))]
pub(super) fn try_test_transport() -> Result<Option<Arc<dyn LlmTransport>>> {
    Ok(None)
}
