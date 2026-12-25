//! A spec string that is either literal text or a reference to a declared
//! secret.
//!
//! The reference is the typed form of the `{"$secret": "NAME"}` handle a
//! pipeline builds with `secret("NAME")`. Only the fields declared as
//! `SecretString` accept it, so a handle anywhere else fails schema
//! validation. `PipelineSpec::resolve_secrets` swaps every reference for the
//! value; the same names feed the run's `Redactor`.

use std::collections::BTreeMap;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::PipelineError;

/// Literal text, or the name of a secret whose value is supplied at run
/// start.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[non_exhaustive]
pub enum SecretString {
    /// `{"$secret": "NAME"}`.
    Secret(SecretRef),
    /// Plain text, used as is.
    Literal(String),
}

/// The handle form of a secret reference.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SecretRef {
    /// Name declared in `export const secrets`.
    #[serde(rename = "$secret")]
    pub name: String,
    /// Literal text put before the value, as in `Bearer <token>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

impl SecretRef {
    /// Create a `SecretRef` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            prefix: None,
        }
    }
}

impl SecretString {
    /// A reference to the secret `name`.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn secret(name: impl Into<String>) -> Self {
        Self::Secret(SecretRef::new(name))
    }

    /// The referenced secret's name, `None` for literal text.
    #[must_use]
    pub fn secret_name(&self) -> Option<&str> {
        match self {
            Self::Secret(handle) => Some(&handle.name),
            Self::Literal(_) => None,
        }
    }

    /// The literal text, `None` for a reference.
    #[must_use]
    pub fn literal(&self) -> Option<&str> {
        match self {
            Self::Literal(text) => Some(text),
            Self::Secret(_) => None,
        }
    }

    /// The text to use at run time.
    ///
    /// Errors: `PipelineError::UnresolvedSecret` for a reference that
    /// `PipelineSpec::resolve_secrets` has not replaced.
    pub fn expose(&self) -> Result<&str, PipelineError> {
        match self {
            Self::Literal(text) => Ok(text),
            Self::Secret(handle) => Err(PipelineError::UnresolvedSecret {
                name: handle.name.clone(),
            }),
        }
    }

    /// This value with a reference replaced by `secrets[name]`; `None` when
    /// the reference has no value.
    pub(crate) fn resolved(&self, secrets: &BTreeMap<String, String>) -> Option<Self> {
        match self {
            Self::Literal(_) => Some(self.clone()),
            Self::Secret(handle) => secrets.get(&handle.name).map(|value| {
                let prefix = handle.prefix.as_deref().unwrap_or_default();
                Self::Literal(format!("{prefix}{value}"))
            }),
        }
    }
}

impl From<&str> for SecretString {
    fn from(text: &str) -> Self {
        Self::Literal(text.to_string())
    }
}

impl From<String> for SecretString {
    fn from(text: String) -> Self {
        Self::Literal(text)
    }
}

/// Never prints the text: a literal may be a credential, and a reference
/// shows only its name.
impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(_) => f.write_str("<redacted>"),
            Self::Secret(handle) => write!(f, "secret({})", handle.name),
        }
    }
}

/// Environment names that conventionally hold a credential, such as
/// `GITHUB_TOKEN` or `AWS_SECRET_ACCESS_KEY`.
#[must_use]
pub fn credential_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    upper == "AUTH"
        || [
            "TOKEN",
            "PASSWORD",
            "PASSWD",
            "SECRET",
            "CREDENTIAL",
            "CREDENTIALS",
            "AUTHORIZATION",
            "COOKIE",
            "APIKEY",
            "API_KEY",
            "PRIVATE_KEY",
            "ACCESS_KEY",
        ]
        .iter()
        .any(|&name| {
            upper == name
                || upper
                    .strip_suffix(name)
                    .is_some_and(|prefix| prefix.ends_with('_'))
        })
}

/// Shortest literal env value masked without a credential-shaped name.
const MIN_OPAQUE_ENV_VALUE_LEN: usize = 16;

/// An env value that looks like a token under an ordinary name: long, mixing
/// letters and digits, or a URL with userinfo. Words, numbers and paths stay
/// visible, since masking them rewrites ordinary command output.
#[must_use]
pub fn opaque_env_value(value: &str) -> bool {
    if value.contains(char::is_whitespace) {
        return false;
    }
    if let Some((_, rest)) = value.split_once("://") {
        return rest
            .split('/')
            .next()
            .is_some_and(|authority| authority.contains('@'));
    }
    value.len() >= MIN_OPAQUE_ENV_VALUE_LEN
        && !value.starts_with(['/', '.', '~'])
        && value.bytes().any(|b| b.is_ascii_alphabetic())
        && value.bytes().any(|b| b.is_ascii_digit())
}

/// Prints map keys but hides values, which carry credentials for MCP
/// `env` and `headers`.
pub(super) struct RedactedValues<'a, V>(pub(super) &'a BTreeMap<String, V>);

impl<V> fmt::Debug for RedactedValues<'_, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.keys().map(|k| (k, "<redacted>")))
            .finish()
    }
}

#[cfg(test)]
mod tests;
