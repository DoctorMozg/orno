//! LLM transport errors.

use thiserror::Error;

/// Errors surfaced from [`crate::llm::LlmTransport`] implementations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum LlmError {
    /// The transport refused the request before sending it to the provider.
    #[error("LLM request rejected: {0}")]
    Rejected(String),

    /// Provider authentication failed (HTTP 401 or 403). The API key
    /// is either missing, invalid, or unauthorized for the requested
    /// model. Maps from `genai::Error::HttpError` on 4xx auth codes
    /// and from `RequiresApiKey` / `NoAuthData` pre-flight failures.
    #[error("authentication failed for provider `{provider}`")]
    AuthFailed { provider: String },

    /// Provider rate-limited the request (HTTP 429). Callers may want
    /// to retry; v0.1 does not retry automatically.
    #[error("provider `{provider}` rate-limited the request")]
    RateLimited { provider: String },

    /// The requested model is not available on the provider (HTTP 404
    /// on the chat endpoint). Usually a typo in the agent config.
    #[error("model `{model}` is not available on provider `{provider}`")]
    ModelNotFound { provider: String, model: String },

    /// Generic API error — any non-auth, non-rate-limit, non-404 HTTP
    /// failure. Carries status code and body so the operator can
    /// diagnose without re-running with debug tracing.
    #[error("provider `{provider}` returned HTTP {status}: {body}")]
    ApiError {
        provider: String,
        status: u16,
        body: String,
    },

    /// Network-level failure, timeout, or any non-HTTP transport
    /// problem surfaced by the underlying client.
    #[error("transport error calling LLM")]
    Transport(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Misconfiguration caught before any network call — unknown
    /// provider key, missing API-key env var, malformed endpoint URL.
    #[error("LLM configuration error: {0}")]
    ConfigError(String),

    /// The provider returned a response that could not be parsed.
    /// Usually a genai adapter problem rather than an orno bug.
    #[error("failed to parse LLM response: {0}")]
    ParseError(String),
}
