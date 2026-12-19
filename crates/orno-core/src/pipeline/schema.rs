//! The configuration types a JS pipeline's `plan()` result is made of: agents,
//! their policies and MCP servers. Every variant is explicit; no untagged
//! enums over bool-ish strings (the Norway problem).

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) use jsonschema::{Draft as SchemaDraft, Registry as SchemaRegistry, Uri as SchemaUri};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::PipelineError;
use crate::llm::{Effort, EndpointOverride, Usage};
use crate::middleware::MiddlewareConfig;
use crate::middleware::cache::CacheTtl;
use crate::tool::ToolEffect;

use super::secret::{RedactedValues, SecretString};

/// Resolve the resource part of a schema URI reference without retrieving it.
/// The fallback base is the same one used by the runtime schema validator.
#[must_use]
pub(crate) fn resolve_schema_resource(base: Option<&str>, reference: &str) -> Option<String> {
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
pub(crate) fn schema_reference_registry(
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
#[non_exhaustive]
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
    /// Retry policy for this agent's LLM calls; overrides the plan's `retry`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryPolicy>,
    /// Whole-plugin overrides of the pipeline's middleware defaults.
    #[serde(default, skip_serializing_if = "MiddlewareConfig::is_empty")]
    pub middleware: MiddlewareConfig,
}

impl AgentConfig {
    /// Create an `AgentConfig` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(model: impl Into<String>, provider: impl Into<String>, policy: AgentPolicy) -> Self {
        Self {
            model: model.into(),
            effort: None,
            provider: provider.into(),
            system: None,
            allowed_tools: Vec::new(),
            output_schema: None,
            base_url: None,
            headers: BTreeMap::new(),
            price: None,
            policy,
            retry: None,
            middleware: MiddlewareConfig::default(),
        }
    }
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
            .field("allowed_tools", &self.allowed_tools)
            .field("output_schema", &self.output_schema)
            .field("base_url", &self.base_url)
            .field("headers", &RedactedValues(&self.headers))
            .field("price", &self.price)
            .field("policy", &self.policy)
            .field("retry", &self.retry)
            .field("middleware", &self.middleware)
            .finish()
    }
}

/// Model prices in USD per million tokens. Without a cache-read price,
/// cached prompt tokens are charged at the input price.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Price {
    pub input_usd_per_mtok: f64,
    pub output_usd_per_mtok: f64,
    /// Price of prompt tokens served from the provider cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_usd_per_mtok: Option<f64>,
    /// Price of prompt tokens written to the provider cache with the 5-minute
    /// TTL; unset means the input price. Anthropic charges 1.25x input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_usd_per_mtok: Option<f64>,
    /// Price of prompt tokens written to the provider cache with the 1-hour
    /// TTL; unset means the input price. Anthropic charges 2x input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_1h_usd_per_mtok: Option<f64>,
}

impl Price {
    /// Create a `Price` with its optional fields set to their defaults.
    #[must_use]
    pub fn new(input_usd_per_mtok: f64, output_usd_per_mtok: f64) -> Self {
        Self {
            input_usd_per_mtok,
            output_usd_per_mtok,
            cache_read_usd_per_mtok: None,
            cache_write_usd_per_mtok: None,
            cache_write_1h_usd_per_mtok: None,
        }
    }
}

impl Price {
    /// Cost of one call's reported usage; writes without a TTL split count as 5m.
    #[must_use]
    pub fn cost_usd(self, usage: &Usage) -> f64 {
        self.cost_usd_with_write_ttl(usage, CacheTtl::FiveMinutes)
    }

    /// Cost of one call's reported usage, pricing cache writes the provider
    /// reported without a 5m/1h split at `unsplit_writes`.
    #[must_use]
    pub fn cost_usd_with_write_ttl(self, usage: &Usage, unsplit_writes: CacheTtl) -> f64 {
        let prompt = usage.input_tokens;
        let reads = usage.cache_read_tokens.unwrap_or(0).min(prompt);
        let writes = usage.cache_write_tokens.unwrap_or(0).min(prompt - reads);
        let writes_1h = match (usage.cache_write_1h_tokens, unsplit_writes) {
            (Some(reported), _) => reported.min(writes),
            (None, CacheTtl::OneHour) => writes,
            (None, CacheTtl::FiveMinutes) => 0,
        };
        let fresh = prompt - reads - writes;
        let input = self.input_usd_per_mtok;
        (f64::from(fresh) * input
            + f64::from(reads) * self.cache_read_usd_per_mtok.unwrap_or(input)
            + f64::from(writes - writes_1h) * self.cache_write_usd_per_mtok.unwrap_or(input)
            + f64::from(writes_1h) * self.cache_write_1h_usd_per_mtok.unwrap_or(input)
            + f64::from(usage.output_tokens) * self.output_usd_per_mtok)
            / 1_000_000.0
    }

    /// Tokens one call charges against `max_total_tokens`: the raw total, with
    /// cache reads at the cache-read to input price ratio and writes at 1:1.
    #[must_use]
    pub fn budget_tokens(self, usage: &Usage) -> u64 {
        let total = usage.raw_total_tokens();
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
        total.saturating_sub(u64::from(cached)) + weighted
    }

    /// Cache reads that get the cache price, never more than the prompt.
    fn discounted_cache_reads(self, usage: &Usage) -> u32 {
        if self.cache_read_usd_per_mtok.is_none() {
            return 0;
        }
        usage.cache_read_tokens.unwrap_or(0).min(usage.input_tokens)
    }
}

/// Agent-loop strictness knobs. Every field is required in Rust
/// construction; defaults belong in docs and examples, not silently
/// in code. Wall-clock is **not** here: the run-level `budget.timeout_secs`
/// and the per-call `timeout_secs` option bound it.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AgentPolicy {
    pub max_iterations: u32,
    pub max_total_tokens: u64,
    /// Cap on the tokens the model may generate in one response. Must be
    /// below `window_tokens` when a context budget applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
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
    /// An entry is a path (`rw`) or `{ path, mode }`; `roots[0]` must be `rw`.
    #[serde(default)]
    pub roots: Vec<Root>,
    /// How `Grep` / `Glob` walk the roots. Set by the pipeline author, never
    /// by model arguments.
    #[serde(default, skip_serializing_if = "SearchPolicy::is_default")]
    pub search: SearchPolicy,
    /// Environment the `Bash` child gets on top of the safe allowlist.
    #[serde(default, skip_serializing_if = "BashEnv::is_empty")]
    pub bash_env: BashEnv,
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

impl AgentPolicy {
    /// Build a bounded policy with effects disabled.
    #[must_use]
    pub fn new(
        max_iterations: u32,
        max_total_tokens: u64,
        max_tool_calls: u32,
        max_subagent_depth: u32,
    ) -> Self {
        Self {
            max_iterations,
            max_total_tokens,
            max_output_tokens: None,
            max_cost_usd: None,
            max_tool_calls,
            max_subagent_depth,
            max_tool_output_bytes: None,
            allow_mutations: false,
            allow_network: false,
            allow_context_writes: false,
            allowed_domains: Vec::new(),
            blocked_domains: Vec::new(),
            max_parse_retries: 0,
            on_tool_denied: DenialRecovery::default(),
            on_unknown_tool: DenialRecovery::default(),
            max_output_corrections: None,
            on_iteration_limit: OnIterationLimit::default(),
            roots: Vec::new(),
            search: SearchPolicy::default(),
            bash_env: BashEnv::default(),
            max_message_history_bytes: default_max_message_history_bytes(),
            on_history_overflow: OnHistoryOverflow::default(),
            unconfined_shell: false,
            sandbox: None,
        }
    }
}

fn default_max_message_history_bytes() -> Option<usize> {
    Some(4 * 1024 * 1024)
}

/// Whether an agent may write under a root or only read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RootMode {
    /// Read-only.
    Ro,
    /// Read-write.
    Rw,
}

/// One filesystem root of an agent. JSON takes a path (read-write) or
/// `{ path, mode }`; an `rw` root prints as a plain path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(from = "RootRepr", into = "RootRepr")]
pub struct Root {
    path: PathBuf,
    mode: RootMode,
}

impl Root {
    /// A read-write root.
    #[must_use]
    pub fn rw(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            mode: RootMode::Rw,
        }
    }

    /// A read-only root.
    #[must_use]
    pub fn ro(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            mode: RootMode::Ro,
        }
    }

    /// The root directory.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the root is writable.
    #[must_use]
    pub fn mode(&self) -> RootMode {
        self.mode
    }
}

// The wire form: a bare path keeps plans written before root modes existed valid.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
enum RootRepr {
    Path(PathBuf),
    Entry(RootEntry),
}

/// A root with an explicit mode.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RootEntry {
    path: PathBuf,
    mode: RootMode,
}

impl From<RootRepr> for Root {
    fn from(repr: RootRepr) -> Self {
        match repr {
            RootRepr::Path(path) => Self::rw(path),
            RootRepr::Entry(RootEntry { path, mode }) => Self { path, mode },
        }
    }
}

impl From<Root> for RootRepr {
    fn from(root: Root) -> Self {
        match root.mode {
            RootMode::Rw => Self::Path(root.path),
            RootMode::Ro => Self::Entry(RootEntry {
                path: root.path,
                mode: root.mode,
            }),
        }
    }
}

/// How `Grep` and `Glob` walk the roots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SearchPolicy {
    /// Visit hidden files and directories.
    #[serde(default)]
    pub hidden: bool,
    /// Skip what `.gitignore` and `.ignore` files exclude.
    #[serde(default = "default_true")]
    pub respect_ignore: bool,
}

impl Default for SearchPolicy {
    fn default() -> Self {
        Self {
            hidden: false,
            respect_ignore: true,
        }
    }
}

impl SearchPolicy {
    /// Whether this is the default policy, which a plan leaves out.
    #[must_use]
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's skip_serializing_if passes the field by reference"
    )]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn default_true() -> bool {
    true
}

/// Environment for the `Bash` child beyond the safe allowlist.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BashEnv {
    /// Variables set to these values. A value may be a secret handle, which is
    /// always redacted; a literal only when its name or value looks like a credential.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, SecretString>,
    /// Variables copied from orno's own environment when present.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pass: Vec<String>,
}

impl BashEnv {
    /// Whether neither variables to set nor to pass are declared.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.set.is_empty() && self.pass.is_empty()
    }
}

/// Retries of a failed LLM call: up to `max_attempts` attempts in all, with
/// exponential backoff from `base_delay_ms` capped at `max_delay_ms`. Which
/// failures are retried is fixed, not configurable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    /// Attempts including the first, 1 to 10.
    pub max_attempts: u32,
    /// Delay before the first retry, in milliseconds.
    pub base_delay_ms: u64,
    /// Upper bound on any single delay, in milliseconds.
    pub max_delay_ms: u64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay_ms: 500,
            max_delay_ms: 8000,
        }
    }
}

/// Corrective turns an `output_schema` agent gets when the policy sets none.
pub const DEFAULT_OUTPUT_CORRECTIONS: u8 = 2;

/// Upper bound on `max_parse_retries` and `max_output_corrections`.
pub const MAX_RECOVERY_RETRIES: u8 = 10;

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

/// The side effects a pipeline author grants a tool orno cannot inspect.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum DeclaredEffect {
    /// No side effects; needs neither gate.
    ReadOnly,
    /// Network access; needs `allow_network`.
    Network,
    /// Local mutations; needs `allow_mutations`.
    Mutations,
    /// Both; needs both gates.
    #[default]
    MutationsAndNetwork,
}

impl From<DeclaredEffect> for ToolEffect {
    fn from(effect: DeclaredEffect) -> Self {
        match effect {
            DeclaredEffect::ReadOnly => Self::ReadOnly,
            DeclaredEffect::Network => Self::Network,
            DeclaredEffect::Mutations => Self::Mutations,
            DeclaredEffect::MutationsAndNetwork => Self::MutationsAndNetwork,
        }
    }
}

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
            effect: DeclaredEffect::default(),
        };
        let stdio = McpStdioConfig {
            command: vec!["srv".to_string()],
            env: BTreeMap::from([("TOKEN".to_string(), "env-secret".into())]),
            call_timeout_secs: None,
            startup_timeout_secs: None,
            effect: DeclaredEffect::default(),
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
    use crate::middleware::cache::CacheTtl;
    use rstest::rstest;

    const CACHED: Price = Price {
        input_usd_per_mtok: 10.0,
        output_usd_per_mtok: 20.0,
        cache_read_usd_per_mtok: Some(1.0),
        cache_write_usd_per_mtok: None,
        cache_write_1h_usd_per_mtok: None,
    };
    const UNCACHED: Price = Price {
        cache_read_usd_per_mtok: None,
        ..CACHED
    };

    /// 100k prompt tokens and 10k completion tokens with the given cache reads, writes and 1h writes.
    fn usage(reads: Option<u32>, writes: Option<u32>, writes_1h: Option<u32>) -> Usage {
        Usage {
            input_tokens: 100_000,
            output_tokens: 10_000,
            total_tokens: 110_000,
            cache_read_tokens: reads,
            cache_write_tokens: writes,
            cache_write_1h_tokens: writes_1h,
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
        let usage = usage(cached, None, None);
        assert!(
            (price.cost_usd(&usage) - cost).abs() < 1e-9,
            "{}",
            price.cost_usd(&usage)
        );
        assert_eq!(price.budget_tokens(&usage), tokens);
    }

    #[test]
    fn a_cache_count_above_the_prompt_is_capped_at_the_prompt() {
        let usage = usage(Some(500_000), None, None);
        assert_eq!(CACHED.budget_tokens(&usage), 10_000 + 10_000);
        assert!((CACHED.cost_usd(&usage) - (0.1 + 0.2)).abs() < 1e-9);
    }

    /// Anthropic-style premiums: 5m writes at 1.25x input, 1h writes at 2x.
    const WRITE_PRICED: Price = Price {
        cache_write_usd_per_mtok: Some(12.5),
        cache_write_1h_usd_per_mtok: Some(20.0),
        ..CACHED
    };
    const FIVE_MINUTE_PRICED: Price = Price {
        cache_write_1h_usd_per_mtok: None,
        ..WRITE_PRICED
    };

    // Per million tokens: input 10, output 20, read 1, 5m write 12.5, 1h write 20.
    // Output is always 10k * 20 = 0.2.
    #[rstest]
    // fresh 70k * 10 = 0.7, reads 30k * 1 = 0.03.
    #[case::reads(WRITE_PRICED, usage(Some(30_000), None, None), CacheTtl::FiveMinutes, 0.7 + 0.03 + 0.2)]
    // fresh 80k * 10 = 0.8, writes 20k * 12.5 = 0.25.
    #[case::five_minute_writes(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::FiveMinutes, 0.8 + 0.25 + 0.2)]
    // The 1h split wins over the TTL: fresh 0.8, 1h writes 20k * 20 = 0.4.
    #[case::one_hour_writes(WRITE_PRICED, usage(None, Some(20_000), Some(20_000)), CacheTtl::FiveMinutes, 0.8 + 0.4 + 0.2)]
    // fresh 50k * 10 = 0.5, reads 0.03, 5m writes 15k * 12.5 = 0.1875, 1h writes 5k * 20 = 0.1.
    #[case::mixed_split(WRITE_PRICED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::OneHour, 0.5 + 0.03 + 0.1875 + 0.1 + 0.2)]
    // No split reported, 5m TTL: all 20k writes at 12.5 = 0.25.
    #[case::missing_split_ttl_5m(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::FiveMinutes, 0.8 + 0.25 + 0.2)]
    // No split reported, 1h TTL: all 20k writes at 20 = 0.4.
    #[case::missing_split_ttl_1h(WRITE_PRICED, usage(None, Some(20_000), None), CacheTtl::OneHour, 0.8 + 0.4 + 0.2)]
    // An unset 1h price falls back to input: 20k * 10 = 0.2.
    #[case::unset_1h_price(FIVE_MINUTE_PRICED, usage(None, Some(20_000), Some(20_000)), CacheTtl::OneHour, 0.8 + 0.2 + 0.2)]
    // 2.3.0 formula: (100k - 30k reads) * 10 = 0.7, reads 30k * 1 = 0.03; writes at input.
    #[case::unset_write_prices_5m(CACHED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::FiveMinutes, 0.7 + 0.03 + 0.2)]
    #[case::unset_write_prices_1h(CACHED, usage(Some(30_000), Some(20_000), None), CacheTtl::OneHour, 0.7 + 0.03 + 0.2)]
    // 2.3.0 formula without any cache price: 100k * 10 = 1.0.
    #[case::unset_cache_prices(UNCACHED, usage(Some(30_000), Some(20_000), Some(5_000)), CacheTtl::OneHour, 1.0 + 0.2)]
    // Writes are capped at the prompt: 100k * 12.5 = 1.25, nothing fresh.
    #[case::writes_above_the_prompt(WRITE_PRICED, usage(None, Some(200_000), None), CacheTtl::FiveMinutes, 1.25 + 0.2)]
    fn cache_write_cost_uses_the_write_prices(
        #[case] price: Price,
        #[case] usage: Usage,
        #[case] ttl: CacheTtl,
        #[case] cost: f64,
    ) {
        let priced = price.cost_usd_with_write_ttl(&usage, ttl);
        assert!(
            (priced - cost).abs() < 1e-9,
            "expected {cost}, got {priced}"
        );
        let default_ttl = price.cost_usd_with_write_ttl(&usage, CacheTtl::FiveMinutes);
        assert!(
            (price.cost_usd(&usage) - default_ttl).abs() < 1e-9,
            "cost_usd prices unsplit writes as 5m: {} vs {default_ttl}",
            price.cost_usd(&usage)
        );
    }

    #[rstest]
    // Writes cost more than input but still count 1:1.
    #[case::writes_only(WRITE_PRICED, usage(None, Some(20_000), Some(5_000)), 110_000)]
    // Reads keep the 1/10 ratio: 110k - 30k + 3k; writes 1:1.
    #[case::reads_and_writes(WRITE_PRICED, usage(Some(30_000), Some(20_000), Some(5_000)), 83_000)]
    #[case::unset_write_prices(CACHED, usage(Some(30_000), Some(20_000), None), 83_000)]
    fn cache_write_tokens_count_one_to_one_against_the_token_budget(
        #[case] price: Price,
        #[case] usage: Usage,
        #[case] tokens: u64,
    ) {
        assert_eq!(price.budget_tokens(&usage), tokens);
    }

    fn split(input: u32, output: u32, total: u32, reads: Option<u32>) -> Usage {
        Usage {
            input_tokens: input,
            output_tokens: output,
            total_tokens: total,
            cache_read_tokens: reads,
            cache_write_tokens: None,
            cache_write_1h_tokens: None,
        }
    }

    const BIG: u64 = 4_294_967_295;

    #[rstest]
    // 15k raw minus 9k reads plus 9k / 10.
    #[case::discounted_fixture(CACHED, split(12_000, 3_000, 15_000, Some(9_000)), 6_900)]
    // The reads exceed the reported total: raw is widened to the 100-token split first.
    #[case::reads_above_the_total(CACHED, split(100, 0, 50, Some(100)), 10)]
    #[case::reads_with_a_zero_total(CACHED, split(100, 10, 0, Some(100)), 20)]
    #[case::total_below_the_split_cached(CACHED, split(100, 25, 50, None), 125)]
    #[case::total_below_the_split_uncached(UNCACHED, split(100, 25, 50, Some(80)), 125)]
    #[case::split_beyond_u32(UNCACHED, split(u32::MAX, u32::MAX, u32::MAX, None), 2 * BIG)]
    // 2 * BIG raw minus BIG reads plus ceil(BIG / 10).
    #[case::split_beyond_u32_cached(
        CACHED,
        split(u32::MAX, u32::MAX, u32::MAX, Some(u32::MAX)),
        BIG + 429_496_730
    )]
    fn budget_tokens_start_from_the_widened_raw_total(
        #[case] price: Price,
        #[case] usage: Usage,
        #[case] tokens: u64,
    ) {
        assert_eq!(price.budget_tokens(&usage), tokens);
    }
}
