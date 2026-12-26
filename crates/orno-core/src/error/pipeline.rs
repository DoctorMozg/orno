//! Pipeline validation and secret-resolution errors.

use thiserror::Error;

/// Why a pipeline spec cannot be used.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PipelineError {
    #[error("pipeline validation failed: {0}")]
    Validation(String),

    /// A secret reference reached a use site before `resolve_secrets`.
    #[error("secret `{name}` was not resolved before use")]
    UnresolvedSecret { name: String },
}
