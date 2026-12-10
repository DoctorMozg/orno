//! Embedder switches for [`GenAiTransport`](super::GenAiTransport). The
//! defaults keep the CLI's behavior; an embedder changes a field after
//! `GenAiTransportOptions::default()`.

/// Options for [`GenAiTransport::from_providers_with_options`](super::GenAiTransport::from_providers_with_options).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct GenAiTransportOptions {
    /// Read a provider key missing from the secrets map from its environment
    /// variable (`ANTHROPIC_API_KEY`, ...). When `false` the environment is never
    /// consulted for a key: a default-endpoint request without its key in the map
    /// fails with `LlmError::ConfigError`, and a `base_url` agent sends an empty key.
    pub env_key_fallback: bool,
    /// Add the top-level automatic `cache_control` marker when an agent enables
    /// the prompt cache. When `false` direct `anthropic` calls keep only the
    /// explicit system-prompt and last-tool breakpoints, and `openrouter`
    /// `anthropic/*` models, which have only the top-level marker, get none at all.
    pub top_level_cache_marker: bool,
}

impl Default for GenAiTransportOptions {
    fn default() -> Self {
        Self {
            env_key_fallback: true,
            top_level_cache_marker: true,
        }
    }
}
