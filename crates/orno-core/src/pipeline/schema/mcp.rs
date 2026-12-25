//! MCP server, default, and HTTP authentication declaration types.

use std::collections::BTreeMap;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::super::secret::{RedactedValues, SecretString};
use super::DeclaredEffect;

/// Plan-wide defaults for MCP servers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct McpDefaults {
    /// Per-call `tools/call` timeout in seconds for servers that do not set
    /// their own; a server's value wins, then this, then 30.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_timeout_secs: Option<u64>,
}

/// MCP server declaration. Two transports in v0.1: stdio subprocess and
/// HTTP.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "transport", rename_all = "snake_case")]
#[non_exhaustive]
pub enum McpServerConfig {
    Stdio(McpStdioConfig),
    Http(McpHttpConfig),
}

impl McpServerConfig {
    /// The side effects the author grants this server's tools.
    #[must_use]
    pub fn effect(&self) -> DeclaredEffect {
        match self {
            Self::Stdio(stdio) => stdio.effect,
            Self::Http(http) => http.effect,
        }
    }
}

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct McpStdioConfig {
    /// argv vector. Not passed through a shell.
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, SecretString>,
    /// Per-call `tools/call` timeout in seconds. Defaults to 30 when omitted.
    #[serde(default)]
    pub call_timeout_secs: Option<u64>,
    /// Seconds the whole startup (spawn or connect, then `tools/list`) may
    /// take. Defaults to 30 when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup_timeout_secs: Option<u64>,
    /// Side effects of this server's tools. MCP tool annotations are not
    /// read: this is the only grant, and the default assumes both.
    #[serde(default, skip_serializing_if = "is_default_effect")]
    pub effect: DeclaredEffect,
}

impl McpStdioConfig {
    /// Create a `McpStdioConfig` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(command: Vec<String>) -> Self {
        Self {
            command,
            env: BTreeMap::new(),
            call_timeout_secs: None,
            startup_timeout_secs: None,
            effect: DeclaredEffect::default(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct McpHttpConfig {
    pub url: String,
    #[serde(default)]
    pub auth: Option<McpAuthConfig>,
    #[serde(default)]
    pub headers: BTreeMap<String, SecretString>,
    /// Per-call `tools/call` timeout in seconds. Defaults to 30 when omitted.
    #[serde(default)]
    pub call_timeout_secs: Option<u64>,
    /// Seconds the whole startup (spawn or connect, then `tools/list`) may
    /// take. Defaults to 30 when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup_timeout_secs: Option<u64>,
    /// Side effects of this server's tools. MCP tool annotations are not
    /// read: this is the only grant, and the default assumes both.
    #[serde(default, skip_serializing_if = "is_default_effect")]
    pub effect: DeclaredEffect,
}

impl McpHttpConfig {
    /// Create a `McpHttpConfig` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth: None,
            headers: BTreeMap::new(),
            call_timeout_secs: None,
            startup_timeout_secs: None,
            effect: DeclaredEffect::default(),
        }
    }
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes the field by reference"
)]
fn is_default_effect(effect: &DeclaredEffect) -> bool {
    *effect == DeclaredEffect::default()
}

/// MCP HTTP authentication. `bearer` takes a single token; `basic`
/// takes `user`/`password`; the `oauth_*` kinds fetch their own token;
/// `none` is the absence-of-auth sentinel and equals omitting `auth`.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum McpAuthConfig {
    Bearer {
        token: SecretString,
    },
    Basic {
        user: String,
        password: SecretString,
    },
    /// `OAuth` 2.0 client credentials with a shared secret. Orno discovers the
    /// token endpoint, fetches a token at startup and renews it on expiry.
    OauthClientSecret {
        client_id: String,
        client_secret: SecretString,
        #[serde(default)]
        scopes: Vec<String>,
        /// Token audience; defaults to the server url.
        #[serde(default)]
        resource: Option<String>,
    },
    /// `OAuth` 2.0 client credentials proven by a signed JWT (RFC 7523).
    OauthPrivateKeyJwt {
        client_id: String,
        /// PEM, RSA or EC; the key type must match `algorithm`.
        private_key: SecretString,
        algorithm: JwtAlgorithm,
        /// JWT `aud`; defaults to the issuer from the server's metadata.
        #[serde(default)]
        audience: Option<String>,
        #[serde(default)]
        scopes: Vec<String>,
        #[serde(default)]
        resource: Option<String>,
    },
    None,
}

/// Signing algorithms for `oauth_private_key_jwt`: the set the MCP client supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "UPPERCASE")]
#[non_exhaustive]
pub enum JwtAlgorithm {
    Rs256,
    Rs384,
    Rs512,
    Es256,
    Es384,
}

impl fmt::Debug for McpStdioConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpStdioConfig")
            .field("command", &self.command)
            .field("env", &RedactedValues(&self.env))
            .field("call_timeout_secs", &self.call_timeout_secs)
            .field("startup_timeout_secs", &self.startup_timeout_secs)
            .field("effect", &self.effect)
            .finish()
    }
}

impl fmt::Debug for McpHttpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpHttpConfig")
            .field("url", &self.url)
            .field("auth", &self.auth)
            .field("headers", &RedactedValues(&self.headers))
            .field("call_timeout_secs", &self.call_timeout_secs)
            .field("startup_timeout_secs", &self.startup_timeout_secs)
            .field("effect", &self.effect)
            .finish()
    }
}

impl fmt::Debug for McpAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bearer { .. } => f
                .debug_struct("Bearer")
                .field("token", &"<redacted>")
                .finish(),
            Self::Basic { user, .. } => f
                .debug_struct("Basic")
                .field("user", user)
                .field("password", &"<redacted>")
                .finish(),
            Self::OauthClientSecret {
                client_id,
                scopes,
                resource,
                ..
            } => f
                .debug_struct("OauthClientSecret")
                .field("client_id", client_id)
                .field("client_secret", &"<redacted>")
                .field("scopes", scopes)
                .field("resource", resource)
                .finish(),
            Self::OauthPrivateKeyJwt {
                client_id,
                algorithm,
                audience,
                scopes,
                resource,
                ..
            } => f
                .debug_struct("OauthPrivateKeyJwt")
                .field("client_id", client_id)
                .field("private_key", &"<redacted>")
                .field("algorithm", algorithm)
                .field("audience", audience)
                .field("scopes", scopes)
                .field("resource", resource)
                .finish(),
            Self::None => f.write_str("None"),
        }
    }
}
