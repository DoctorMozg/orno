//! The configuration types a JS pipeline's `plan()` result is made of: agents,
//! their policies and MCP servers. Every variant is explicit; no untagged
//! enums over bool-ish strings (the Norway problem).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

pub use jsonschema::{Draft as SchemaDraft, Registry as SchemaRegistry, Uri as SchemaUri};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::PipelineError;
use crate::llm::{Effort, EndpointOverride, Usage};
use crate::middleware::MiddlewareConfig;

use super::secret::{RedactedValues, SecretString};

/// Resolve the resource part of a schema URI reference without retrieving it.
/// The fallback base is the same one used by the runtime schema validator.
#[must_use]
pub fn resolve_schema_resource(base: Option<&str>, reference: &str) -> Option<String> {
    let resolved = match base {
        Some(base) => {
            jsonschema::uri::resolve_against(&jsonschema::Uri::parse(base).ok()?, reference)
        },
        None => jsonschema::uri::from_str(reference),
    }
    .ok()?;
    Some(resolved.borrow().strip_fragment().as_str().to_owned())
}

/// Prepare a document for reference resolution using the validator's default
/// draft and base URI. The registry's default retriever never fetches external resources.
#[must_use]
pub fn schema_reference_registry(
    schema: &serde_json::Value,
) -> Option<(
    jsonschema::Registry<'_>,
    jsonschema::Uri<String>,
    SchemaDraft,
)> {
    let draft = SchemaDraft::default().detect(schema);
    let resource = draft.create_resource_ref(schema);
    let base = jsonschema::uri::from_str(resource.id().unwrap_or("")).ok()?;
    let registry = jsonschema::Registry::new()
        .draft(draft)
        .skip_ignored_conditionals()
        .add(base.as_str(), resource)
        .ok()?
        .prepare()
        .ok()?;
    Some((registry, base, draft))
}

/// Named agent configuration. Called from `run()` as `ctx.agent.<name>` and
/// delegated to through `subagent.<name>` entries in another agent's
/// `allowed_tools`.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    /// Provider-side model identifier. For `OpenRouter` this is the
    /// slash-prefixed route (`openai/gpt-5`); for direct-vendor
    /// providers this is the vendor's own model name.
    pub model: String,
    /// Optional reasoning effort for the configured model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<Effort>,
    /// `LlmTransport` provider key. Default in v0.1 is `openrouter`.
    pub provider: String,
    /// Optional system prompt.
    #[serde(default)]
    pub system: Option<String>,
    /// What this agent is for, at most 1 KiB. Shown to a parent model as
    /// the description of the `subagent.<name>` tool; without it the
    /// tool carries a generic delegation text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Tool allowlist. Builtin names (`Bash`, `Read`, `Edit`, `Write`,
    /// `Grep`, `Glob`, `WebFetch`, `SetState`), `mcp.<server>.<tool>` / `mcp.<server>.*`, and
    /// `subagent.<agent-name>`. Empty list means the agent has no tools.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    /// JSON Schema (an object schema) the agent's final answer must
    /// satisfy. When set, the agent finishes by calling the synthetic
    /// `Respond` tool, whose parameters are this schema; the validated
    /// value is returned as `AgentResult.json`. Remote `$ref`s are not
    /// resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<serde_json::Value>,
    /// Endpoint that replaces the provider's default (`openai`,
    /// `anthropic`, `openrouter`), or `OLLAMA_HOST` for `ollama`. Same
    /// rule as an MCP http url: `https`, or `http` to a loopback host; a
    /// literal blocked IP is rejected. With it set, the
    /// vendor API-key variable is optional, so auth can come from `headers`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Extra request headers. A value may be a secret handle; every value is
    /// redacted from logs, events and recordings like a secret. A
    /// header named like the provider's auth header (`Authorization`,
    /// `x-api-key`) replaces the one built from the API key.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, SecretString>,
    /// What the model costs; required to meter this agent's spend against
    /// `policy.max_cost_usd`. There is no built-in price table, because
    /// prices go stale.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<Price>,
    pub policy: AgentPolicy,
    /// Whole-plugin overrides of the pipeline's middleware defaults.
    #[serde(default, skip_serializing_if = "MiddlewareConfig::is_empty")]
    pub middleware: MiddlewareConfig,
}

impl AgentConfig {
    /// The endpoint override this agent's `base_url` and `headers` ask for,
    /// `None` when it uses its provider's default.
    ///
    /// Errors: `PipelineError::UnresolvedSecret` when a header still holds a
    /// secret reference.
    pub fn endpoint(&self) -> Result<Option<Arc<EndpointOverride>>, PipelineError> {
        if self.base_url.is_none() && self.headers.is_empty() {
            return Ok(None);
        }
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| Ok((name.clone(), value.expose()?.to_string())))
            .collect::<Result<_, PipelineError>>()?;
        Ok(Some(Arc::new(EndpointOverride {
            base_url: self.base_url.clone(),
            headers,
        })))
    }
}

impl fmt::Debug for AgentConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentConfig")
            .field("model", &self.model)
            .field("effort", &self.effort)
            .field("provider", &self.provider)
            .field("system", &self.system)
            .field("description", &self.description)
            .field("allowed_tools", &self.allowed_tools)
            .field("output_schema", &self.output_schema)
            .field("base_url", &self.base_url)
            .field("headers", &RedactedValues(&self.headers))
            .field("price", &self.price)
            .field("policy", &self.policy)
            .field("middleware", &self.middleware)
            .finish()
    }
}

/// Model prices in USD per million tokens. Without a cache-read price,
/// cached prompt tokens are charged at the input price.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Price {
    pub input_usd_per_mtok: f64,
    pub output_usd_per_mtok: f64,
    /// Price of prompt tokens served from the provider cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_usd_per_mtok: Option<f64>,
}

impl Price {
    /// Cost of one call's reported usage.
    #[must_use]
    pub fn cost_usd(self, usage: &Usage) -> f64 {
        let cached = self.discounted_cache_reads(usage);
        let fresh = usage.prompt_tokens - cached;
        let cache_price = self
            .cache_read_usd_per_mtok
            .unwrap_or(self.input_usd_per_mtok);
        (f64::from(fresh) * self.input_usd_per_mtok
            + f64::from(cached) * cache_price
            + f64::from(usage.completion_tokens) * self.output_usd_per_mtok)
            / 1_000_000.0
    }

    /// Tokens one call charges against `max_total_tokens`: a cached prompt
    /// token counts at the ratio of the cache-read price to the input price.
    #[must_use]
    pub fn budget_tokens(self, usage: &Usage) -> u64 {
        let total = u64::from(usage.total_tokens);
        let cached = self.discounted_cache_reads(usage);
        let Some(cache_price) = self.cache_read_usd_per_mtok else {
            return total;
        };
        if cached == 0 || self.input_usd_per_mtok <= 0.0 {
            return total;
        }
        let ratio = (cache_price / self.input_usd_per_mtok).min(1.0);
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "ratio is in [0, 1], so the product stays within the u32 cache count"
        )]
        let weighted = (f64::from(cached) * ratio).ceil() as u64;
        total - u64::from(cached) + weighted
    }

    /// Cache reads that get the cache price, never more than the prompt.
    fn discounted_cache_reads(self, usage: &Usage) -> u32 {
        if self.cache_read_usd_per_mtok.is_none() {
            return 0;
        }
        usage
            .cache_read_tokens
            .unwrap_or(0)
            .min(usage.prompt_tokens)
    }
}

/// Agent-loop strictness knobs. Every field is required in Rust
/// construction; defaults belong in docs and examples, not silently
/// in code. Wall-clock is **not** here: the run-level `budget.timeout_secs`
/// and the per-call `timeout_secs` option bound it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentPolicy {
    pub max_iterations: u32,
    pub max_total_tokens: u64,
    /// Spend cap in USD across the whole subagent tree, like
    /// `max_total_tokens`. Needs a `price` on this agent and on every
    /// subagent reachable from it. `None` leaves cost unbounded.
    #[serde(default)]
    pub max_cost_usd: Option<f64>,
    pub max_tool_calls: u32,
    pub max_subagent_depth: u32,
    /// Cap on per-call tool output (in bytes) appended to the
    /// conversation history that the next LLM turn sees. A handler may
    /// legally return any size; the loop truncates the head bytes that
    /// fit and appends an ellipsis marker before pushing the
    /// `ToolResult` message. `None` keeps the built-in default (256 KiB)
    /// — large enough for typical Read / `WebFetch` results, small enough
    /// to bound conversation growth on a runaway tool. Set to a small
    /// value in tests to make the truncation observable.
    #[serde(default)]
    pub max_tool_output_bytes: Option<usize>,
    pub allow_mutations: bool,
    pub allow_network: bool,
    /// Gates `ToolEffect::ContextSelf` (the `SetState` builtin).
    /// Defaults to `false` so a pipeline that never references the
    /// tool sees no shape change. When `false`, any `SetState` call
    /// returns a tool-result denial string exactly like
    /// `allow_mutations=false` denies filesystem tools.
    #[serde(default)]
    pub allow_context_writes: bool,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    #[serde(default)]
    pub blocked_domains: Vec<String>,
    /// Malformed tool-argument payloads fed back to the model before the
    /// next one fails the call with `ParseFailed`. Counted per agent loop.
    #[serde(default)]
    pub max_parse_retries: u8,
    /// What a handler-raised denial (a path outside `roots`, a blocked
    /// address) does. Config-level denials the model cannot fix always fail.
    #[serde(default)]
    pub on_tool_denied: DenialRecovery,
    /// What a call to a tool missing from `allowed_tools` does.
    #[serde(default)]
    pub on_unknown_tool: DenialRecovery,
    /// Corrective turns an `output_schema` agent gets for an invalid or
    /// missing `Respond` before the call fails with `OutputSchemaViolation`.
    /// `None` means [`DEFAULT_OUTPUT_CORRECTIONS`]; needs an `output_schema`.
    #[serde(default)]
    pub max_output_corrections: Option<u8>,
    /// What happens when the last iteration is reached without an answer.
    #[serde(default)]
    pub on_iteration_limit: OnIterationLimit,
    /// Filesystem roots the `Read` / `Write` / `Edit` / `Grep` / `Glob`
    /// builtins are jailed to. When the agent's `allowed_tools` list
    /// contains any of those names, this list must be non-empty —
    /// `LoopAgent` rejects with `AgentError::InvalidPolicy` at run start.
    /// An absolute path must sit inside some root; a relative path
    /// resolves against `roots[0]`, which is also the default search
    /// directory for `Grep` / `Glob` and the base for Bash `cwd`.
    ///
    #[serde(default)]
    pub roots: Vec<std::path::PathBuf>,
    /// Soft cap on the approximate byte size of the conversation history
    /// (content lengths of every message; the prompt and system prompt are
    /// not counted). Checked once per turn, after all of the turn's tool
    /// results are in. When the history is over the cap, the loop removes
    /// the oldest whole turns, never separating a tool call from its
    /// results and always keeping the newest turn, so a single turn larger
    /// than the cap stays. `on_history_overflow` decides whether the
    /// removed turns are dropped or summarized.
    ///
    /// `None` disables the cap (not recommended for long-running agents).
    /// The default (4 MiB) is generous enough for normal tool-call loops
    /// and tight enough to prevent multi-gigabyte prompt payloads.
    #[serde(default = "default_max_message_history_bytes")]
    pub max_message_history_bytes: Option<usize>,
    /// What happens to the turns removed by `max_message_history_bytes`.
    /// Defaults to `truncate`.
    #[serde(default)]
    pub on_history_overflow: OnHistoryOverflow,
    /// Acknowledges that `Bash` escapes `allowed_domains` and `roots`:
    /// a shell can open any connection and touch any path orno cannot
    /// see. Pipeline validation rejects an agent that lists `Bash`
    /// next to either confinement unless this is `true`.
    #[serde(default)]
    pub unconfined_shell: bool,
    /// Runs `Bash` inside bubblewrap (Linux only): system directories
    /// read-only, `ro` / `rw` paths mounted as listed, no network unless
    /// `network` is true. With every `rw` path inside `roots` and no network
    /// next to `allowed_domains`, `Bash` no longer needs `unconfined_shell`.
    /// The run refuses to start when `bwrap` is missing.
    #[serde(default)]
    pub sandbox: Option<crate::sandbox::SandboxSpec>,
}

fn default_max_message_history_bytes() -> Option<usize> {
    Some(4 * 1024 * 1024)
}

/// Corrective turns an `output_schema` agent gets when the policy sets none.
pub const DEFAULT_OUTPUT_CORRECTIONS: u8 = 2;

/// Upper bound on `max_parse_retries` and `max_output_corrections`.
pub const MAX_RECOVERY_RETRIES: u8 = 10;

/// Longest accepted agent `description`, in bytes.
pub(crate) const MAX_AGENT_DESCRIPTION_BYTES: usize = 1024;

/// Whether a refused tool call ends the agent call or goes back to the model.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DenialRecovery {
    /// End the call with a `tool_denied` failure.
    #[default]
    Fail,
    /// Return the denial as the tool result and keep looping. The call is
    /// still charged, so `max_tool_calls` bounds repeated denials.
    Feedback,
}

/// What the loop does when it reaches `max_iterations`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnIterationLimit {
    /// Fail with `IterationLimitExceeded` if the last turn still calls tools.
    #[default]
    Fail,
    /// Warn the model in the tool result before its last turn to answer
    /// with what it has. A tool call on the last turn still fails.
    WrapUp,
}

/// What the loop does with the turns it removes to keep the history
/// under `max_message_history_bytes`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnHistoryOverflow {
    /// Drop the oldest turns until the history fits the cap.
    #[default]
    Truncate,
    /// Drop the oldest turns until the history fits half the cap, ask the
    /// agent's model to summarize them, and put the summary (at most an
    /// eighth of the cap) at the start of the history. The summary call is
    /// charged to the token budget and recorded like any other LLM call.
    Summarize,
}

impl OnHistoryOverflow {
    /// The spelling carried on the `history_compacted` event.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Truncate => "truncate",
            Self::Summarize => "summarize",
        }
    }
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

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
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
}

#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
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

#[cfg(test)]
mod credential_debug_tests {
    use super::*;

    #[test]
    fn debug_hides_every_credential_value() {
        let cfg = McpHttpConfig {
            url: "https://mcp.example".to_string(),
            auth: Some(McpAuthConfig::Basic {
                user: "bob".to_string(),
                password: "pw-secret".into(),
            }),
            headers: BTreeMap::from([("Authorization".to_string(), "Bearer hdr-secret".into())]),
            call_timeout_secs: None,
            startup_timeout_secs: None,
        };
        let stdio = McpStdioConfig {
            command: vec!["srv".to_string()],
            env: BTreeMap::from([("TOKEN".to_string(), "env-secret".into())]),
            call_timeout_secs: None,
            startup_timeout_secs: None,
        };
        let bearer = McpAuthConfig::Bearer {
            token: "tok-secret".into(),
        };
        let agent: AgentConfig = serde_json::from_value(serde_json::json!({
            "model": "m",
            "provider": "openai",
            "base_url": "https://proxy.example",
            "headers": { "X-Key": "agent-hdr-secret" },
            "policy": {
                "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0
            }
        }))
        .expect("minimal agent parses");
        let out = format!("{cfg:?} {stdio:?} {bearer:?} {agent:?}");
        assert!(out.contains("X-Key"), "header names stay visible: {out}");
        for leaked in [
            "pw-secret",
            "hdr-secret",
            "env-secret",
            "tok-secret",
            "agent-hdr-secret",
        ] {
            assert!(!out.contains(leaked), "{leaked} leaked: {out}");
        }
        assert!(out.contains("<redacted>"));
        assert!(out.contains("Authorization"));
    }

    #[test]
    fn debug_hides_oauth_credentials_but_keeps_the_client_id() {
        let secret = McpAuthConfig::OauthClientSecret {
            client_id: "client-visible".to_string(),
            client_secret: "oauth-secret".into(),
            scopes: vec![],
            resource: None,
        };
        let jwt = McpAuthConfig::OauthPrivateKeyJwt {
            client_id: "jwt-client-visible".to_string(),
            private_key: "pem-secret".into(),
            algorithm: JwtAlgorithm::Es256,
            audience: None,
            scopes: vec![],
            resource: None,
        };
        let out = format!("{secret:?} {jwt:?}");
        assert!(
            out.contains("client-visible") && out.contains("Es256"),
            "{out}"
        );
        for leaked in ["oauth-secret", "pem-secret"] {
            assert!(!out.contains(leaked), "{leaked} leaked: {out}");
        }
    }
}

#[cfg(test)]
mod unknown_field_tests {
    use serde_json::json;

    use super::*;

    fn agent_with(extra: (&str, serde_json::Value)) -> serde_json::Value {
        let mut agent = json!({
            "model": "m", "provider": "p",
            "policy": {
                "max_iterations": 1, "max_total_tokens": 1, "max_tool_calls": 0,
                "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false,
                "max_parse_retries": 0
            }
        });
        agent[extra.0] = extra.1;
        agent
    }

    #[test]
    fn unknown_agent_key_is_rejected() {
        let err = serde_json::from_value::<AgentConfig>(agent_with(("prompt", json!("y"))))
            .expect_err("unknown key must fail to parse")
            .to_string();
        assert!(err.contains("prompt"), "{err}");
    }

    #[test]
    fn unknown_policy_key_is_rejected() {
        let mut agent = agent_with(("system", json!("x")));
        agent["policy"]["blocked_domain"] = json!(["x.com"]);
        let err = serde_json::from_value::<AgentConfig>(agent)
            .expect_err("typo'd policy key must fail")
            .to_string();
        assert!(err.contains("blocked_domain"), "{err}");
    }

    #[test]
    fn unknown_mcp_key_is_rejected() {
        let server = json!({ "transport": "stdio", "command": ["x"], "cwd": "/" });
        let err = serde_json::from_value::<McpServerConfig>(server)
            .expect_err("unknown mcp key must fail")
            .to_string();
        assert!(err.contains("cwd"), "{err}");
    }
}

#[cfg(test)]
mod price_tests {
    use super::*;
    use rstest::rstest;

    const CACHED: Price = Price {
        input_usd_per_mtok: 10.0,
        output_usd_per_mtok: 20.0,
        cache_read_usd_per_mtok: Some(1.0),
    };
    const UNCACHED: Price = Price {
        cache_read_usd_per_mtok: None,
        ..CACHED
    };

    /// 100k prompt tokens, 80k of them from cache, and 10k completion tokens.
    fn usage(cache_read_tokens: Option<u32>) -> Usage {
        Usage {
            prompt_tokens: 100_000,
            completion_tokens: 10_000,
            total_tokens: 110_000,
            cache_read_tokens,
        }
    }

    #[rstest]
    #[case::cache_priced(CACHED, Some(80_000), 0.2 + 0.08 + 0.2, 20_000 + 8_000 + 10_000)]
    #[case::no_cache_price(UNCACHED, Some(80_000), 1.0 + 0.2, 110_000)]
    #[case::no_cache_reported(CACHED, None, 1.0 + 0.2, 110_000)]
    fn cache_reads_cost_and_count_at_the_cache_price(
        #[case] price: Price,
        #[case] cached: Option<u32>,
        #[case] cost: f64,
        #[case] tokens: u64,
    ) {
        let usage = usage(cached);
        assert!(
            (price.cost_usd(&usage) - cost).abs() < 1e-9,
            "{}",
            price.cost_usd(&usage)
        );
        assert_eq!(price.budget_tokens(&usage), tokens);
    }

    #[test]
    fn a_cache_count_above_the_prompt_is_capped_at_the_prompt() {
        let usage = usage(Some(500_000));
        assert_eq!(CACHED.budget_tokens(&usage), 10_000 + 10_000);
        assert!((CACHED.cost_usd(&usage) - (0.1 + 0.2)).abs() < 1e-9);
    }
}
