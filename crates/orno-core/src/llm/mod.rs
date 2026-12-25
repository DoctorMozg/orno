//! LLM transport seam.
//!
//! Callers speak to `LlmTransport`, never to a concrete SDK. The
//! production implementation (`GenAiTransport`) wraps `genai`; the
//! `DummyTransport` is kept for tests and offline CI paths.

mod destination;
pub mod dummy;
mod genai;
mod messages;
pub(crate) mod output_schema;
pub mod providers;
mod request;
pub(crate) mod size;
pub mod stream;
pub(crate) mod wire;

use std::future::Future;
use std::pin::Pin;

use async_trait::async_trait;

use crate::error::{AgentError, LlmError};
pub use crate::vocab::{Effort, EffortResolution, EndpointOverride, Usage};

pub use destination::DestinationPolicy;
pub(crate) use destination::{check_url_shape, malformed_destination};
pub use dummy::{DummyTransport, ScriptedTransport};
pub(crate) use genai::has_legacy_effort_suffix;
pub use genai::{GenAiTransport, GenAiTransportOptions};
pub use messages::{
    ImagePart, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, RawBlock, ReasoningPart,
};
pub use providers::{KNOWN_PROVIDERS, ProviderDescriptor, ProviderProtocol, provider_api_key_env};
pub(crate) use providers::{header_credentials, is_credential_header};
pub use request::{LlmRequest, LlmResponse};
pub use stream::{StreamDelta, StreamObserver};

/// Every LLM call goes through this trait; implementations wrap a
/// provider SDK or decorate another transport.
#[async_trait]
pub trait LlmTransport: Send + Sync {
    /// Send one request and return the model's reply.
    ///
    /// # Errors
    ///
    /// Returns an [`LlmError`] when the provider call, configuration or
    /// response parsing fails.
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError>;

    /// Send one request, hand reply text to `observer` as it arrives, and
    /// return the reply [`complete`](Self::complete) would have returned.
    ///
    /// A transport that streams hands every delta to `observer` before this
    /// returns, and its deltas concatenate to the reply's `content`. The
    /// default calls `complete` and emits none, so the returned reply, not the
    /// deltas, is authoritative.
    ///
    /// # Errors
    ///
    /// Returns an [`LlmError`] when the provider call, configuration or
    /// response parsing fails, including after some deltas were delivered.
    async fn stream(
        &self,
        req: LlmRequest,
        _observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        self.complete(req).await
    }

    /// Prepare any outbound destinations before the agent records a request start.
    /// The returned future sends the prepared request when polled.
    /// Network transports must override this method and check every destination
    /// they will reach against `policy`. The default delegates to an in-process transport.
    ///
    /// # Errors
    ///
    /// Returns an error if preparation fails or `policy` refuses a destination.
    async fn prepare_protected(
        &self,
        req: LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        Ok(self.complete(req))
    }

    /// The effort `req` asks for and the level this transport sends for it;
    /// `None` when the request has no effort. Called after
    /// [`prepare_protected`](Self::prepare_protected) for a protected call, so a
    /// network transport probes only when [`DestinationPolicy::allows_unprepared_probe`]
    /// holds. The default, for in-process transports, reports the endpoint default.
    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        _policy: &DestinationPolicy,
    ) -> Option<EffortResolution> {
        req.effort.map(|requested| EffortResolution {
            requested,
            resolved: None,
        })
    }

    /// Bytes `req` occupies on this transport's wire, for context budgeting.
    /// The default is the generic `OpenAI`-compatible estimate,
    /// [`wire_input_bytes`](crate::middleware::budget::wire_input_bytes).
    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        size::wire_input_bytes(req)
    }
}

/// A completion that the transport has prepared but has not started.
pub type PreparedCompletion<'a> =
    Pin<Box<dyn Future<Output = Result<LlmResponse, LlmError>> + Send + 'a>>;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod provider_registry_tests;

#[cfg(test)]
mod destination_policy_tests;
