//! Semantic checks behind [`super::PipelineSpec::validate`]. Every function
//! appends to a shared error list so one run reports every problem at once.

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io::ErrorKind;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};

use crate::agent::loop_agent::check_tool_alias;
use crate::agent::output_schema::OutputSchema;
use crate::error::PipelineError;
use crate::llm::{KNOWN_PROVIDERS, ProviderDescriptor, has_legacy_effort_suffix};
use crate::sandbox::{canonical_or_absolute, overlaps_ro_root};
use crate::tool::command::command_root_violations;
use crate::tool::net_guard::{is_blocked_ip, literal_ip};
use crate::tool::{ToolDescriptor, ToolEffect, ToolEffects, builtin_descriptor};
use crate::util::git;

use super::schema::{
    AgentConfig, AgentPolicy, MAX_RECOVERY_RETRIES, McpAuthConfig, McpDefaults, McpServerConfig,
    OnHistoryOverflow, OnIterationLimit, RetryPolicy, Root, RootMode,
};
use super::secret::SecretString;
use super::spec::{CallbackToolSpec, CommandSpec, PipelineSpec, ValidationOptions};

/// One error is reported as is, several as a numbered list.
pub(crate) fn collect_errors(mut errors: Vec<String>) -> Result<(), PipelineError> {
    match errors.len() {
        0 => Ok(()),
        1 => Err(PipelineError::Validation(errors.remove(0))),
        n => Err(PipelineError::Validation(format!(
            "{n} errors:\n  - {}",
            errors.join("\n  - ")
        ))),
    }
}

/// Stdio needs a non-empty argv; HTTP needs an http(s) url that is
/// loopback when plain `http`, not a blocked literal IP over https, and
/// at most one source of `Authorization`.
fn mcp_server_error(name: &str, server: &McpServerConfig) -> Option<String> {
    let prefix = format!("mcp_servers.`{name}`");
    match server {
        McpServerConfig::Stdio(stdio) => {
            if stdio.call_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `call_timeout_secs` must be greater than zero"
                ));
            }
            if stdio.startup_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `startup_timeout_secs` must be greater than zero"
                ));
            }
            stdio
                .command
                .is_empty()
                .then(|| format!("{prefix}: stdio transport requires a non-empty `command:` argv"))
        },
        McpServerConfig::Http(http) => {
            if http.call_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `call_timeout_secs` must be greater than zero"
                ));
            }
            if http.startup_timeout_secs == Some(0) {
                return Some(format!(
                    "{prefix}: `startup_timeout_secs` must be greater than zero"
                ));
            }
            let auth_set = !matches!(http.auth, None | Some(McpAuthConfig::None));
            if auth_set
                && http
                    .headers
                    .keys()
                    .any(|k| k.eq_ignore_ascii_case("authorization"))
            {
                return Some(format!(
                    "{prefix}: set either `auth` or an `Authorization` header, not both"
                ));
            }
            if let Some(msg) = http.auth.as_ref().and_then(oauth_error) {
                return Some(format!("{prefix}: {msg}"));
            }
            http_url_error(&http.url).map(|msg| format!("{prefix}: {msg}"))
        },
    }
}

/// Shape checks for the `oauth_*` kinds. Key and secret text is not
/// inspected here: it may still be a handle, and messages must not echo it.
fn oauth_error(auth: &McpAuthConfig) -> Option<String> {
    let (client_id, scopes, resource, audience) = match auth {
        McpAuthConfig::OauthClientSecret {
            client_id,
            scopes,
            resource,
            ..
        } => (client_id, scopes, resource, None),
        McpAuthConfig::OauthPrivateKeyJwt {
            client_id,
            scopes,
            resource,
            audience,
            ..
        } => (client_id, scopes, resource, audience.as_ref()),
        _ => return None,
    };
    if client_id.is_empty() {
        return Some("`auth.client_id` must not be empty".to_string());
    }
    if scopes
        .iter()
        .any(|s| s.is_empty() || s.chars().any(char::is_whitespace))
    {
        return Some(
            "`auth.scopes` entries must be non-empty and contain no whitespace".to_string(),
        );
    }
    if let Some(resource) = resource
        && !reqwest::Url::parse(resource).is_ok_and(|u| u.fragment().is_none())
    {
        return Some("`auth.resource` must be an absolute url without a fragment".to_string());
    }
    audience
        .filter(|a| a.is_empty())
        .map(|_| "`auth.audience` must not be empty".to_string())
}

fn http_url_error(url: &str) -> Option<String> {
    let parsed = match reqwest::Url::parse(url) {
        Ok(parsed) => parsed,
        Err(e) => return Some(format!("invalid url: {e}")),
    };
    let scheme = parsed.scheme();
    if scheme != "https" && scheme != "http" {
        return Some(format!(
            "url scheme `{scheme}` not permitted; use https or http://localhost"
        ));
    }
    // A url is printed by `orno plan` and echoed by transport errors, and its
    // userinfo is not a secret handle, so redaction cannot reach it.
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Some(
            "url must not carry credentials (`user:pass@`); use `auth` or `headers` with `secret()`"
                .to_string(),
        );
    }
    let host = parsed.host_str().unwrap_or("");
    let host_ip = literal_ip(&parsed);
    // Plain http is only safe over loopback, so credentials in
    // `Authorization` headers never travel in clear.
    if scheme == "http" {
        let is_loopback = match host_ip {
            Some(IpAddr::V4(v4)) => v4.is_loopback(),
            Some(IpAddr::V6(v6)) => v6.is_loopback(),
            None => host == "localhost" || host == "localhost.",
        };
        return (!is_loopback).then(|| {
            "`http://` is only allowed for loopback hosts; use `https://` for remote servers"
                .to_string()
        });
    }
    // Loopback is in the blocked set too, but over https a literal loopback
    // IP is just as wrong a target as the other private ranges.
    host_ip.filter(|&ip| is_blocked_ip(ip)).map(|ip| {
        format!(
            "url host `{ip}` is in a blocked range \
             (loopback / private / link-local / CGNAT / documentation / metadata)"
        )
    })
}

/// Check an agent's endpoint override: the url rule is the one MCP http
/// servers use, and every header must be a valid HTTP header. Messages never
/// quote the url or a header value, because either can carry a secret. A
/// header that is still a secret reference has no text to check yet.
///
/// Errors: `PipelineError::Validation` naming the agent and the problem.
pub fn check_endpoint(
    agent: &str,
    base_url: Option<&str>,
    headers: &BTreeMap<String, SecretString>,
) -> Result<(), PipelineError> {
    let mut errors = Vec::new();
    endpoint_errors(agent, base_url, headers, &mut errors);
    match errors.len() {
        0 => Ok(()),
        _ => Err(PipelineError::Validation(errors.join("; "))),
    }
}

fn endpoint_errors(
    agent: &str,
    base_url: Option<&str>,
    headers: &BTreeMap<String, SecretString>,
    errors: &mut Vec<String>,
) {
    if let Some(msg) = base_url.and_then(http_url_error) {
        errors.push(format!("agent `{agent}`: base_url: {msg}"));
    }
    for (name, value) in headers {
        if reqwest::header::HeaderName::from_bytes(name.as_bytes()).is_err() {
            errors.push(format!(
                "agent `{agent}`: `{name}` is not a valid header name"
            ));
        }
        if let Some(text) = value.literal()
            && reqwest::header::HeaderValue::from_str(text).is_err()
        {
            errors.push(format!(
                "agent `{agent}`: header `{name}` has a value that is not valid in an HTTP header"
            ));
        }
    }
}

pub(crate) fn validate_mcp_servers(
    mcp_servers: &BTreeMap<String, McpServerConfig>,
    errors: &mut Vec<String>,
) {
    for (name, server) in mcp_servers {
        errors.extend(mcp_server_error(name, server));
    }

    // `mcp.<server>.<tool>` names are flattened with underscores on the
    // wire, so `foo` and `foo_bar` could not be routed back to one server.
    let names: Vec<&str> = mcp_servers.keys().map(String::as_str).collect();
    for (i, a) in names.iter().enumerate() {
        for b in &names[i + 1..] {
            if a.starts_with(&format!("{b}_")) || b.starts_with(&format!("{a}_")) {
                errors.push(format!(
                    "MCP server names `{a}` and `{b}` share an underscore-prefix relationship \
                     that produces ambiguous wire-form tool names at replay time. \
                     Rename one server."
                ));
            }
        }
    }
}

pub(crate) fn validate_mcp_defaults(defaults: &McpDefaults, errors: &mut Vec<String>) {
    if defaults.call_timeout_secs == Some(0) {
        errors.push("mcp_defaults: `call_timeout_secs` must be greater than zero".to_string());
    }
}

/// `at` names the scope, `retry` for the plan or `agents.<name>.retry`.
pub(crate) fn validate_retry(at: &str, retry: &RetryPolicy, errors: &mut Vec<String>) {
    if !(1..=10).contains(&retry.max_attempts) {
        errors.push(format!("{at}.max_attempts must be between 1 and 10"));
    }
    if retry.base_delay_ms == 0 {
        errors.push(format!("{at}.base_delay_ms must be greater than zero"));
    }
    if retry.max_delay_ms < retry.base_delay_ms {
        errors.push(format!(
            "{at}.max_delay_ms must be at least base_delay_ms ({})",
            retry.base_delay_ms
        ));
    }
}

/// `window` is the agent's effective context budget window, if any: a
/// response that fills it leaves no room for the prompt.
pub(crate) fn validate_output_cap(
    name: &str,
    policy: &AgentPolicy,
    window: Option<u32>,
    errors: &mut Vec<String>,
) {
    let Some(cap) = policy.max_output_tokens else {
        return;
    };
    if cap == 0 {
        errors.push(format!("agent `{name}`: max_output_tokens must be > 0"));
    } else if let Some(window) = window
        && cap >= window
    {
        errors.push(format!(
            "agent `{name}`: max_output_tokens ({cap}) must be below the context budget's \
             window_tokens ({window})"
        ));
    }
}

pub(crate) fn validate_agents(
    spec: &PipelineSpec,
    options: &ValidationOptions,
    errors: &mut Vec<String>,
) {
    let agents = &spec.agents;
    let custom_providers = options.custom_providers();
    validate_cost_coverage(spec, errors);
    let mut custom_tools = BTreeMap::new();
    for descriptor in options.custom_tools() {
        let name = descriptor.name.as_str();
        let generated = match spec.generated_tool(name) {
            // A concrete selection promises this MCP tool. Other advertisement names are only
            // known at discovery, when the live registry checks their actual names for duplicates.
            Some(GeneratedTool::Mcp(..)) => {
                !is_mcp_selector(name)
                    && agents
                        .values()
                        .any(|agent| agent.allowed_tools.iter().any(|tool| tool == name))
            },
            tool => tool.is_some(),
        };
        if builtin_descriptor(name).is_some()
            || generated
            || custom_tools.insert(name, descriptor).is_some()
        {
            errors.push(format!("duplicate tool descriptor for `{name}`"));
        }
    }
    let declared = Declared {
        spec,
        options,
        custom_tools,
        managed_root: OnceCell::new(),
    };
    for (name, config) in agents {
        config.middleware.validate(
            &format!("agents.{name}.middleware"),
            &config.allowed_tools.iter().map(String::as_str),
            errors,
        );
        validate_budgets(name, config, errors);
        validate_roots_have_no_parent_dir(name, config, errors);
        validate_primary_root_is_rw(name, config, errors);
        validate_provider(name, config, &custom_providers, errors);
        if config.effort.is_some() && has_legacy_effort_suffix(&config.provider, &config.model) {
            errors.push(format!(
                "agent `{name}`: `effort` conflicts with a model effort suffix; remove the suffix"
            ));
        }
        validate_bash_confinement(name, config, errors);
        validate_bash_env(name, &config.policy, errors);
        validate_wire_name_collisions(name, config, spec, errors);
        let location = format!("agent `{name}`");
        validate_command_roots(&location, config, &config.policy.roots, &declared, errors);
        validate_output_schema(name, config, errors);
        validate_endpoint(name, config, errors);
        validate_cost(name, config, errors);
        if let Some(retry) = &config.retry {
            validate_retry(&format!("agents.{name}.retry"), retry, errors);
        }
        for tool in &config.allowed_tools {
            validate_tool(name, config, tool, &declared, errors);
        }
    }
    validate_transitive_roots(&declared, errors);
}

fn validate_budgets(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    let policy = &config.policy;
    if policy.max_iterations == 0 {
        errors.push(format!("agent `{name}`: max_iterations must be > 0"));
    }
    if policy.max_total_tokens == 0 {
        errors.push(format!("agent `{name}`: max_total_tokens must be > 0"));
    }
    if policy.max_tool_calls == 0 && !config.allowed_tools.is_empty() {
        errors.push(format!(
            "agent `{name}`: max_tool_calls is 0 but agent has allowed_tools"
        ));
    }
    for (field, value) in [
        ("max_parse_retries", Some(policy.max_parse_retries)),
        ("max_output_corrections", policy.max_output_corrections),
    ] {
        if value.is_some_and(|v| v > MAX_RECOVERY_RETRIES) {
            errors.push(format!(
                "agent `{name}`: {field} must be at most {MAX_RECOVERY_RETRIES}"
            ));
        }
    }
    if policy.max_output_corrections.is_some() && config.output_schema.is_none() {
        errors.push(format!(
            "agent `{name}`: max_output_corrections needs an output_schema"
        ));
    }
    if policy.on_iteration_limit == OnIterationLimit::WrapUp {
        if config.output_schema.is_some() {
            errors.push(format!(
                "agent `{name}`: on_iteration_limit `wrap_up` conflicts with output_schema, \
                 which already keeps the last turn for `Respond`"
            ));
        }
        if policy.max_iterations < 2 {
            errors.push(format!(
                "agent `{name}`: on_iteration_limit `wrap_up` needs max_iterations >= 2, \
                 because the warning rides on an earlier turn's tool result"
            ));
        }
    }
    if policy.on_history_overflow == OnHistoryOverflow::Summarize
        && policy.max_message_history_bytes.is_none()
    {
        errors.push(format!(
            "agent `{name}`: on_history_overflow is `summarize` but \
             max_message_history_bytes is null, so the history never overflows"
        ));
    }
}

fn validate_endpoint(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    endpoint_errors(name, config.base_url.as_deref(), &config.headers, errors);
}

fn validate_cost(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    if let Some(max) = config.policy.max_cost_usd
        && !(max.is_finite() && max > 0.0)
    {
        errors.push(format!(
            "agent `{name}`: max_cost_usd must be a finite number greater than zero"
        ));
    }
    if let Some(price) = &config.price {
        for (field, value) in [
            ("input_usd_per_mtok", Some(price.input_usd_per_mtok)),
            ("output_usd_per_mtok", Some(price.output_usd_per_mtok)),
            ("cache_read_usd_per_mtok", price.cache_read_usd_per_mtok),
            ("cache_write_usd_per_mtok", price.cache_write_usd_per_mtok),
            (
                "cache_write_1h_usd_per_mtok",
                price.cache_write_1h_usd_per_mtok,
            ),
        ]
        .into_iter()
        .filter_map(|(field, value)| Some((field, value?)))
        {
            if !(value.is_finite() && value >= 0.0) {
                errors.push(format!(
                    "agent `{name}`: price.{field} must be a finite number >= 0"
                ));
            }
        }
    }
}

/// A cost limit covers the whole subagent tree, so a call it cannot price
/// would silently escape it. Every agent reachable from a limited one must
/// declare a `price`.
fn validate_cost_coverage(spec: &PipelineSpec, errors: &mut Vec<String>) {
    for (root, root_config) in &spec.agents {
        if root_config.policy.max_cost_usd.is_none() {
            continue;
        }
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        let mut pending = vec![root.as_str()];
        while let Some(name) = pending.pop() {
            let Some(config) = spec.agents.get(name) else {
                continue;
            };
            if !seen.insert(name) {
                continue;
            }
            if config.price.is_none() {
                errors.push(if name == root {
                    format!("agent `{root}`: max_cost_usd is set but the agent has no `price`")
                } else {
                    format!(
                        "agent `{name}`: has no `price`, but it is reachable from agent \
                         `{root}`, which sets max_cost_usd"
                    )
                });
            }
            pending.extend(spec.delegated_children(config).map(|(name, _)| name));
        }
    }
}

fn validate_output_schema(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    let Some(schema) = &config.output_schema else {
        return;
    };
    if let Err(problem) = OutputSchema::compile(schema) {
        errors.push(format!("agent `{name}`: {problem}"));
    }
    // `Respond` is a tool call, so a zero cap would fail every run.
    if config.policy.max_tool_calls == 0 {
        errors.push(format!(
            "agent `{name}`: output_schema is set but max_tool_calls is 0; \
             `Respond` counts as a tool call"
        ));
    }
}

// A `..` component survives the lexical `starts_with` compose-down check
// (`/work/../etc` starts with `/work`), so it is refused outright.
fn validate_provider(name: &str, config: &AgentConfig, custom: &[&str], errors: &mut Vec<String>) {
    let provider = config.provider.as_str();
    if ProviderDescriptor::builtin(provider).is_some() || custom.contains(&provider) {
        return;
    }
    let known: Vec<&str> = KNOWN_PROVIDERS.iter().chain(custom).copied().collect();
    errors.push(format!(
        "agent `{name}`: unknown provider `{provider}`; known: {}",
        known.join(", ")
    ));
}

fn validate_roots_have_no_parent_dir(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    for root in &config.policy.roots {
        if root.path().components().any(|c| c == Component::ParentDir) {
            errors.push(format!(
                "agent `{name}`: root `{}` contains `..`, which would escape the jail",
                root.path().display()
            ));
        }
    }
}

// Relative paths and the Bash cwd resolve against `roots[0]`, so it must be writable.
fn validate_primary_root_is_rw(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    if let Some(first) = config.policy.roots.first()
        && first.mode() != RootMode::Rw
    {
        errors.push(format!(
            "agent `{name}`: `roots[0]` (`{}`) must be an `rw` root; relative paths resolve against it",
            first.path().display()
        ));
    }
}

fn validate_bash_confinement(name: &str, config: &AgentConfig, errors: &mut Vec<String>) {
    let policy = &config.policy;
    let lists_bash = config.allowed_tools.iter().any(|t| t == "Bash");
    if let Some(sandbox) = &policy.sandbox {
        sandbox.check(&format!("agent `{name}` sandbox"), errors);
        if !lists_bash {
            errors.push(format!(
                "agent `{name}` sets `sandbox` but does not list `Bash`; the sandbox only applies to it"
            ));
        }
    }
    let rw_roots: Vec<PathBuf> = policy
        .roots
        .iter()
        .filter(|root| root.mode() == RootMode::Rw)
        .map(|root| root.path().to_path_buf())
        .collect();
    let has_ro_root = rw_roots.len() < policy.roots.len();
    if lists_bash && has_ro_root {
        validate_ro_root_bash(name, policy, &rw_roots, errors);
    }
    if policy.unconfined_shell || !lists_bash {
        return;
    }
    // A sandbox keeps writes inside `roots` and the network shut, but not
    // reads (`ro`, system dirs) and not an open network next to domain rules.
    let sandbox = policy.sandbox.as_ref();
    let mut uncovered = Vec::new();
    if !policy.allowed_domains.is_empty() && sandbox.is_none_or(|s| s.network) {
        uncovered.push("`allowed_domains`");
    }
    // With an `ro` root the stricter check above already covers `roots`.
    if !has_ro_root && !rw_roots.is_empty() && sandbox.is_none_or(|s| !s.rw_within(&rw_roots)) {
        uncovered.push("`roots`");
    }
    if uncovered.is_empty() {
        return;
    }
    let hint = if sandbox.is_some() {
        "its `sandbox` covers `allowed_domains` only with `network: false` and `roots` only          when every absolute `rw` path sits inside a root"
    } else {
        "a shell can reach any host and path, so the confinement would not hold"
    };
    errors.push(format!(
        "agent `{name}` lists `Bash` but declares {}; {hint}. Drop `Bash`, \
         {}set `unconfined_shell: true` to accept that",
        uncovered.join(" and "),
        if sandbox.is_some() {
            "fix the `sandbox`, or "
        } else {
            "add a `sandbox`, or "
        },
    ));
}

// A shell writes wherever it can reach, so only a sandbox keeps an `ro` root
// read-only; `unconfined_shell` cannot waive that.
fn validate_ro_root_bash(
    name: &str,
    policy: &AgentPolicy,
    rw_roots: &[PathBuf],
    errors: &mut Vec<String>,
) {
    let Some(sandbox) = &policy.sandbox else {
        errors.push(format!(
            "agent `{name}` has an `ro` root and lists `Bash`, which needs a `sandbox` to keep \
             that root read-only; `unconfined_shell` does not waive this"
        ));
        return;
    };
    for path in &sandbox.rw {
        if !(path.is_absolute() && rw_roots.iter().any(|root| path.starts_with(root))) {
            errors.push(format!(
                "agent `{name}` sandbox: `rw` path `{}` must be absolute and inside an `rw` root, \
                 because the agent has an `ro` root",
                path.display()
            ));
        } else if let Some(ro) = overlapping_ro_root(path, &policy.roots) {
            errors.push(format!(
                "agent `{name}` sandbox: `rw` path `{}` overlaps `ro` root `{}`; \
                 a writable mount there would reopen the root for writing",
                path.display(),
                ro.display()
            ));
        }
    }
}

/// The first `ro` root that equals, contains, or lies under `path`.
fn overlapping_ro_root<'a>(path: &Path, roots: &'a [Root]) -> Option<&'a Path> {
    roots
        .iter()
        .filter(|root| root.mode() == RootMode::Ro)
        .map(Root::path)
        .find(|ro| overlaps_ro_root(path, ro))
}

/// `LD_*` / `DYLD_*` let a variable choose the code the dynamic loader injects.
fn is_loader_variable(name: &str) -> bool {
    name.starts_with("LD_") || name.starts_with("DYLD_")
}

// Messages name the variable but never its value, which may be a credential.
fn validate_bash_env(name: &str, policy: &AgentPolicy, errors: &mut Vec<String>) {
    let env = &policy.bash_env;
    let names = env
        .set
        .keys()
        .map(|key| ("set", key))
        .chain(env.pass.iter().map(|key| ("pass", key)));
    for (field, key) in names {
        if key.is_empty() || key.contains(['=', '\0']) {
            errors.push(format!(
                "agent `{name}`: `bash_env.{field}` name `{}` is not a valid variable name",
                key.escape_debug()
            ));
        } else if is_loader_variable(key) {
            errors.push(format!(
                "agent `{name}`: `bash_env.{field}` name `{key}` is a dynamic loader variable, \
                 which could inject code into every program the shell starts"
            ));
        }
    }
    for (key, value) in &env.set {
        if value.literal().is_some_and(|text| text.contains('\0')) {
            errors.push(format!(
                "agent `{name}`: `bash_env.set.{}` must not contain NUL bytes",
                key.escape_debug()
            ));
        }
    }
    // Outside a sandbox, a replaced `PATH` decides which host binaries run.
    if env.set.contains_key("PATH") && policy.sandbox.is_none() {
        errors.push(format!(
            "agent `{name}`: `bash_env.set` may set `PATH` only when the agent has a `sandbox`"
        ));
    }
}

fn validate_wire_name_collisions(
    name: &str,
    config: &AgentConfig,
    spec: &PipelineSpec,
    errors: &mut Vec<String>,
) {
    let mut by_wire = HashMap::new();
    let mut selectors = BTreeSet::new();
    for tool in &config.allowed_tools {
        if is_mcp_selector(tool) && spec.generated_tool(tool).is_some() {
            if !selectors.insert(tool) {
                errors.push(format!(
                    "agent `{name}`: duplicate tool `{tool}` in allowed_tools"
                ));
            }
            continue;
        }
        errors.extend(
            check_tool_alias(&mut by_wire, tool, config.output_schema.is_some())
                .map(|reason| format!("agent `{name}`: {reason}")),
        );
    }
}

enum GeneratedTool<'a> {
    Subagent(&'a str, &'a AgentConfig),
    Command(&'a CommandSpec),
    Callback(&'a CallbackToolSpec),
    Mcp(&'a McpServerConfig),
}

impl PipelineSpec {
    /// Resolve generated tools and MCP selections against their actual declarations.
    fn generated_tool<'a>(&'a self, tool: &'a str) -> Option<GeneratedTool<'a>> {
        if let Some(name) = tool.strip_prefix("subagent.") {
            self.agents
                .get(name)
                .map(|config| GeneratedTool::Subagent(name, config))
        } else if let Some(name) = tool.strip_prefix("cmd.") {
            self.commands
                .get(name)
                .filter(|cmd| cmd.tool.is_some())
                .map(GeneratedTool::Command)
        } else if let Some(name) = tool.strip_prefix("callback.") {
            self.callback_tools.get(name).map(GeneratedTool::Callback)
        } else {
            let (server, _) = mcp_tool_parts(tool)?;
            self.mcp_servers.get(server).map(GeneratedTool::Mcp)
        }
    }

    fn delegated_children<'a>(
        &'a self,
        config: &'a AgentConfig,
    ) -> impl Iterator<Item = (&'a str, &'a AgentConfig)> {
        config
            .allowed_tools
            .iter()
            .filter_map(|tool| match self.generated_tool(tool) {
                Some(GeneratedTool::Subagent(name, child)) => Some((name, child)),
                _ => None,
            })
    }
}

struct Declared<'a> {
    spec: &'a PipelineSpec,
    options: &'a ValidationOptions,
    custom_tools: BTreeMap<&'a str, &'a ToolDescriptor>,
    managed_root: OnceCell<Option<PathBuf>>,
}

impl Declared<'_> {
    fn managed_workspace_root(&self, cwd: Option<&Path>) -> Option<&Path> {
        self.managed_root
            .get_or_init(|| {
                if let Some(paths) = &self.options.workspace_paths {
                    paths
                        .managed_repo
                        .as_deref()
                        .and_then(managed_worktree_root)
                } else {
                    cwd.zip(self.options.managed_git(self.spec))
                        .and_then(|(cwd, git)| cwd.join(&git.repo).canonicalize().ok())
                        .as_deref()
                        .and_then(managed_worktree_root)
                }
            })
            .as_deref()
    }
}

fn validate_tool(
    agent: &str,
    config: &AgentConfig,
    tool: &str,
    declared: &Declared<'_>,
    errors: &mut Vec<String>,
) {
    let effects = match declared.spec.generated_tool(tool) {
        Some(GeneratedTool::Subagent(child_name, child)) => {
            validate_compose_down(agent, config, child_name, child, errors);
            return;
        },
        Some(GeneratedTool::Command(command)) => command.tool.as_ref()
            .map(|tool| ToolEffect::from(tool.effect).into()),
        Some(GeneratedTool::Callback(spec)) => Some(ToolEffect::from(spec.effect).into()),
        Some(GeneratedTool::Mcp(cfg)) => Some(ToolEffect::from(cfg.effect()).into()),
        None => builtin_descriptor(tool)
            .or_else(|| declared.custom_tools.get(tool).copied())
            .map(|descriptor| {
                if descriptor.requires_jail && config.policy.roots.is_empty() {
                    errors.push(format!(
                        "agent `{agent}`: `policy.roots` must be non-empty for `{tool}`, which resolves paths against it"
                    ));
                }
                descriptor.effects
            }),
    };
    if let Some(effects) = effects {
        check_effect(agent, tool, effects, &config.policy, errors);
    } else {
        errors.push(format!(
            "agent `{agent}` allowed_tools: {}",
            unregistered_tool(tool, declared.spec)
        ));
    }
}

fn unregistered_tool(tool: &str, spec: &PipelineSpec) -> String {
    if let Some(child) = tool.strip_prefix("subagent.") {
        format!("`{tool}` references undeclared agent `{child}`")
    } else if let Some(command) = tool.strip_prefix("cmd.") {
        if spec.commands.contains_key(command) {
            format!(
                "`{tool}` needs a `tool` block on `commands.{command}` to offer the command to agents"
            )
        } else {
            format!("`{tool}` references undeclared command `{command}`")
        }
    } else if let Some(callback) = tool.strip_prefix("callback.") {
        format!(
            "`{tool}` references undeclared callback tool `{callback}`; declare it under `callback_tools`"
        )
    } else if let Some((server, _)) = mcp_tool_parts(tool) {
        format!("`{tool}` references undeclared MCP server `{server}`")
    } else if tool.starts_with("mcp.") {
        format!(
            "`{tool}` is not a valid mcp tool reference (expected `mcp.<server>.<tool>` or `mcp.<server>.*`)"
        )
    } else {
        format!(
            "`{tool}` is not a known builtin, subagent reference, mcp tool, command tool (`cmd.<name>`), or callback tool (`callback.<name>`)"
        )
    }
}

/// Callback tool names reach the SDK host and the provider's wire name `callback_<name>`,
/// so they keep to the characters every provider accepts.
pub(crate) fn validate_callback_tools(
    tools: &BTreeMap<String, CallbackToolSpec>,
    errors: &mut Vec<String>,
) {
    for (name, tool) in tools {
        if name.is_empty() {
            errors.push("callback_tools: a callback tool name must not be empty".to_string());
        } else if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            errors.push(format!(
                "callback_tools: `{name}` is not a valid callback tool name; \
                 use only ASCII letters, digits, `_` and `-`"
            ));
        }
        let at = format!("callback_tools.{name}");
        if tool.description.trim().is_empty() {
            errors.push(format!("{at}.description must not be empty"));
        }
        if !tool.input_schema.is_object() {
            errors.push(format!("{at}.input_schema must be a JSON Schema object"));
        } else if let Err(problem) = jsonschema::validator_for(&tool.input_schema) {
            errors.push(format!("{at}.input_schema does not compile: {problem}"));
        }
        if tool.timeout_secs == Some(0) {
            errors.push(format!("{at}.timeout_secs must be greater than zero"));
        }
    }
}

/// Parse the MCP namespace before discovery. Runtime expansion recognizes
/// `mcp.<server>.*`; dots in concrete tool names belong to the tool, not the server.
pub(crate) fn mcp_tool_parts(tool: &str) -> Option<(&str, &str)> {
    let (server, name) = tool.strip_prefix("mcp.")?.split_once('.')?;
    if server.is_empty() || server.contains('*') {
        return None;
    }
    if name == "*" || (!name.contains('*') && name.split('.').all(|part| !part.is_empty())) {
        return Some((server, name));
    }
    None
}

fn is_mcp_selector(tool: &str) -> bool {
    matches!(mcp_tool_parts(tool), Some((_, "*")))
}

// Silent runtime denials become explicit validation failures.
fn check_effect(
    agent: &str,
    tool: &str,
    effect: ToolEffects,
    policy: &AgentPolicy,
    errors: &mut Vec<String>,
) {
    if effect.mutations && !policy.allow_mutations {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires mutations but allow_mutations is false"
        ));
    }
    if effect.network && !policy.allow_network {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires network but allow_network is false"
        ));
    }
    if effect.context_self && !policy.allow_context_writes {
        errors.push(format!(
            "agent `{agent}` allowed_tools: `{tool}` requires context writes but allow_context_writes is false"
        ));
    }
}

/// A child may not be more permissive than its parent.
fn validate_compose_down(
    agent: &str,
    parent: &AgentConfig,
    child_name: &str,
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    let (pp, cp) = (&parent.policy, &child.policy);
    let parent_effects = ToolEffects::from_policy(pp);
    let child_effects = ToolEffects::from_policy(cp);
    for (flag, parent_on, child_on) in [
        (
            "allow_mutations",
            parent_effects.mutations,
            child_effects.mutations,
        ),
        (
            "allow_network",
            parent_effects.network,
            child_effects.network,
        ),
        (
            "allow_context_writes",
            parent_effects.context_self,
            child_effects.context_self,
        ),
    ] {
        if !parent_on && child_on {
            errors.push(format!(
                "agent `{agent}` ({flag}=false) cannot delegate to `{child_name}` ({flag}=true)"
            ));
        }
    }
    // An unjailed parent does not constrain its children.
    if !pp.roots.is_empty() {
        let delegation = format!("agent `{agent}` cannot delegate to `{child_name}`");
        validate_child_roots(&delegation, &pp.roots, child, errors);
    }
    // Entering the child spends one unit of the parent's recursion budget.
    if cp.max_subagent_depth.saturating_add(1) > pp.max_subagent_depth {
        errors.push(format!(
            "agent `{agent}` (max_subagent_depth={}) cannot delegate to `{child_name}` \
             (max_subagent_depth={}); child must be at most parent - 1",
            pp.max_subagent_depth, cp.max_subagent_depth,
        ));
    }
}

/// Holds `child` to one delegating agent's `roots`: it may write only where that agent
/// may, read wherever it may, and run Bash beside an `ro` root only when sandboxed.
fn validate_child_roots(
    delegation: &str,
    roots: &[Root],
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    for child_root in &child.policy.roots {
        let path = child_root.path();
        match child_root.mode() {
            RootMode::Rw => {
                if !roots
                    .iter()
                    .any(|root| root.mode() == RootMode::Rw && path.starts_with(root.path()))
                {
                    errors.push(format!(
                        "{delegation}: subagent `rw` root `{}` is not a subdirectory of any \
                         parent `rw` root",
                        path.display(),
                    ));
                } else if let Some(ro) = overlapping_ro_root(path, roots) {
                    errors.push(format!(
                        "{delegation}: subagent `rw` root `{}` overlaps parent `ro` root `{}`",
                        path.display(),
                        ro.display(),
                    ));
                }
            },
            RootMode::Ro => {
                if !roots.iter().any(|root| path.starts_with(root.path())) {
                    errors.push(format!(
                        "{delegation}: subagent root `{}` is not a subdirectory of any parent root",
                        path.display(),
                    ));
                }
            },
        }
    }
    validate_child_shell(delegation, roots, child, errors);
}

/// The child's own Bash rules only see its own roots, so its shell must be sandboxed
/// within them or it could write into the delegating agent's `ro` root.
fn validate_child_shell(
    delegation: &str,
    roots: &[Root],
    child: &AgentConfig,
    errors: &mut Vec<String>,
) {
    let cp = &child.policy;
    if let Some(ro) = roots.iter().find(|root| root.mode() == RootMode::Ro)
        && child.allowed_tools.iter().any(|tool| tool == "Bash")
    {
        let gap = if cp.roots.is_empty() {
            Some("declares no `roots`")
        } else if cp.sandbox.is_none() {
            Some("has no `sandbox`")
        } else if cp.unconfined_shell {
            Some("sets `unconfined_shell`")
        } else {
            None
        };
        if let Some(gap) = gap {
            errors.push(format!(
                "{delegation}: the child lists `Bash` but {gap}, so its shell could write into \
                 the delegating agent's `ro` root `{}`; give the child `roots` and a `sandbox` \
                 without `unconfined_shell`",
                ro.path().display(),
            ));
        }
    }
}

fn validate_command_roots(
    at: &str,
    caller: &AgentConfig,
    roots: &[Root],
    declared: &Declared<'_>,
    errors: &mut Vec<String>,
) {
    let commands =
        caller
            .allowed_tools
            .iter()
            .filter_map(|tool| match declared.spec.generated_tool(tool) {
                Some(GeneratedTool::Command(command)) => Some((tool, command)),
                _ => None,
            });
    let mut commands = commands.peekable();
    if commands.peek().is_none() {
        return;
    }
    let locate = |path: &Path| canonical_or_absolute(path, path.canonicalize());
    let ro_roots: Vec<_> = roots
        .iter()
        .filter(|root| root.mode() == RootMode::Ro)
        .map(|root| (root.path(), locate(root.path())))
        .collect();
    if ro_roots.is_empty() {
        return;
    }
    let primary_is_read_only = roots
        .first()
        .is_some_and(|root| root.mode() == RootMode::Ro);
    let retained_roots = &ro_roots[usize::from(primary_is_read_only)..];
    let cwd = std::env::current_dir().ok().map(|path| locate(&path));
    let protects_workspaces = retained_roots.iter().any(|(_, resolved)| {
        resolved == Path::new(std::path::MAIN_SEPARATOR_STR)
            || declared
                .managed_workspace_root(cwd.as_deref())
                .is_some_and(|workspace| workspace.starts_with(resolved))
    });
    let can_relocate_to_workspace = declared.options.can_relocate_to_workspace(declared.spec);
    for (tool, command) in commands {
        let mounts = command.sandbox.as_ref().map(|sandbox| {
            sandbox
                .rw
                .iter()
                .filter_map(|mount| {
                    let resolved = declared
                        .options
                        .workspace_paths
                        .as_ref()
                        .map_or_else(|| locate(mount), |paths| locate(&paths.base.join(mount)));
                    // Runtime rebases only mounts under the process directory.
                    let may_escape_overlap = can_relocate_to_workspace
                        && !protects_workspaces
                        && cwd.as_ref().is_some_and(|cwd| resolved.starts_with(cwd));
                    (!may_escape_overlap).then_some((mount.as_path(), resolved))
                })
                .collect::<Vec<_>>()
        });
        errors.extend(
            command_root_violations(&ro_roots, mounts.as_deref())
                .map(|violation| format!("{at}: {}", violation.reason(tool))),
        );
    }
}

/// Infers placement only for a canonical standard checkout confirmed by Git discovery.
fn managed_worktree_root(repo: &Path) -> Option<PathBuf> {
    for dir in repo.ancestors() {
        let git_dir = dir.join(".git");
        match git_dir.symlink_metadata() {
            Ok(metadata) if metadata.is_dir() => {
                if git_common_dir(repo)? != git_dir {
                    return None;
                }
                let worktrees = git_dir.join("orno-worktrees");
                return match worktrees.symlink_metadata() {
                    Ok(metadata) if metadata.is_dir() => Some(worktrees),
                    Err(error) if error.kind() == ErrorKind::NotFound => Some(worktrees),
                    _ => None,
                };
            },
            // Linked, redirected and unreadable repositories have no static containment proof.
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            _ => return None,
        }
    }
    None
}

fn git_common_dir(repo: &Path) -> Option<PathBuf> {
    // Match runtime discovery even when validation is called inside a Git hook.
    let mut command = git::command();
    command
        .arg("-C")
        .arg(repo)
        .args(["rev-parse", "--git-common-dir"]);
    let output = command.into_std().output().ok()?;
    output.status.success().then_some(())?;
    repo.join(String::from_utf8_lossy(&output.stdout).trim())
        .canonicalize()
        .ok()
}

/// Holds every descendant to each rooted ancestor's roots, not just its direct parent's,
/// since a root-less or `rw`-only middle agent says nothing about the ancestor's `ro` roots.
fn validate_transitive_roots(declared: &Declared<'_>, errors: &mut Vec<String>) {
    let agents = &declared.spec.agents;
    for (ancestor, config) in agents.iter().filter(|(_, c)| !c.policy.roots.is_empty()) {
        // Breadth-first, so a direct child (already checked by compose-down) is seen first
        // and each descendant is reported once, on its shortest chain; `seen` also ends cycles.
        let mut seen = BTreeSet::from([ancestor.as_str()]);
        let mut queue = VecDeque::from([(config, Vec::<&str>::new())]);
        while let Some((delegator, through)) = queue.pop_front() {
            for (child_name, child) in declared.spec.delegated_children(delegator) {
                if !seen.insert(child_name) {
                    continue;
                }
                if !through.is_empty() {
                    let via = through
                        .iter()
                        .map(|name| format!("`{name}`"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let delegation = format!(
                        "agent `{ancestor}` cannot delegate (through {via}) to `{child_name}`"
                    );
                    validate_child_roots(&delegation, &config.policy.roots, child, errors);
                }
                validate_command_roots(
                    &format!("agent `{child_name}` delegates from rooted agent `{ancestor}`"),
                    child,
                    &config.policy.roots,
                    declared,
                    errors,
                );
                let mut next = through.clone();
                next.push(child_name);
                queue.push_back((child, next));
            }
        }
    }
}

/// Warnings that do not fail validation.
#[must_use]
pub fn warnings(agents: &BTreeMap<String, AgentConfig>) -> Vec<String> {
    // Domain lists under `allow_network=false` never apply until a later
    // flag flip, so surface them as a possible mistake.
    let unused_domains = agents
        .iter()
        .filter(|(_, c)| {
            !c.policy.allow_network
                && (!c.policy.allowed_domains.is_empty() || !c.policy.blocked_domains.is_empty())
        })
        .map(|(name, _)| {
            format!(
                "agent `{name}`: allowed_domains/blocked_domains is set but \
                 allow_network=false — the domain list will never apply"
            )
        });
    // Roots and domain allow-lists only bind builtins, which users may
    // wrongly assume also confines MCP servers.
    let unscoped_mcp = agents
        .iter()
        .filter(|(_, c)| {
            c.allowed_tools.iter().any(|t| t.starts_with("mcp."))
                && (!c.policy.roots.is_empty() || !c.policy.allowed_domains.is_empty())
        })
        .map(|(name, _)| {
            format!(
                "agent `{name}` lists MCP tools but declares `roots`/`allowed_domains`; \
                 MCP servers run out of process; only URLs in the arguments of tools whose server effect includes network are gated"
            )
        });
    unused_domains.chain(unscoped_mcp).collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::pipeline::PipelineSpec;
    use crate::test_support::rerun::{current_test, is_rerun, with_env};
    use crate::util::git::test_repo;

    #[test]
    fn an_outer_git_dir_does_not_hide_the_managed_worktree_root() {
        if !is_rerun() {
            let repo = test_repo::init();
            with_env(
                &current_test!(),
                &[
                    ("GIT_DIR", "/nonexistent".as_ref()),
                    ("ORNO_TEST_REPO", repo.path().as_os_str()),
                ],
            );
            return;
        }
        let repo = std::path::PathBuf::from(std::env::var_os("ORNO_TEST_REPO").expect("repo"))
            .canonicalize()
            .expect("resolve the repository");

        assert_eq!(
            super::managed_worktree_root(&repo),
            Some(repo.join(".git/orno-worktrees"))
        );
    }

    fn agent(tools: &[&str], policy_patch: &Value) -> Value {
        let mut policy = json!({
            "max_iterations": 3, "max_total_tokens": 1000, "max_tool_calls": 5,
            "max_subagent_depth": 0, "allow_mutations": true, "allow_network": true,
            "max_parse_retries": 0
        });
        for (key, value) in policy_patch.as_object().expect("patch is an object") {
            policy[key] = value.clone();
        }
        json!({ "model": "m", "provider": "openai", "allowed_tools": tools, "policy": policy })
    }

    fn pipeline(child_tools: &[&str], child_patch: &Value) -> Value {
        let parent = agent(
            &["subagent.child"],
            &json!({
                "max_subagent_depth": 1,
                "roots": ro_vendor_roots(),
            }),
        );
        json!({
            "budget": { "max_agent_calls": 2, "timeout_secs": 60 },
            "agents": { "parent": parent, "child": agent(child_tools, child_patch) },
        })
    }

    fn sandbox() -> Value {
        json!({ "rw": ["/w/src"], "network": false })
    }

    #[rstest::rstest]
    #[case::bash_with_no_roots(&["Bash"], json!({ "unconfined_shell": true }), Some("declares no `roots`"))]
    #[case::bash_with_no_sandbox(
        &["Bash"],
        json!({ "roots": ["/w/src"], "unconfined_shell": true }),
        Some("has no `sandbox`")
    )]
    #[case::bash_with_unconfined_shell(
        &["Bash"],
        json!({ "roots": ["/w/src"], "sandbox": sandbox(), "unconfined_shell": true }),
        Some("sets `unconfined_shell`")
    )]
    #[case::bash_sandboxed_in_its_roots(
        &["Bash"],
        json!({ "roots": ["/w/src"], "sandbox": sandbox() }),
        None
    )]
    #[case::read_only_with_no_roots(&[], json!({}), None)]
    fn checks_bash_child_of_a_parent_with_an_ro_root(
        #[case] child_tools: &[&str],
        #[case] child_patch: Value,
        #[case] rejected_for: Option<&str>,
    ) {
        let got = PipelineSpec::from_plan_value(pipeline(child_tools, &child_patch), &[]);

        match (got, rejected_for) {
            (Ok(_), None) => {},
            (Err(err), Some(gap)) => {
                let err = err.to_string();
                assert!(
                    err.contains("agent `parent` cannot delegate to `child`")
                        && err.contains(gap)
                        && err.contains("`/w/vendor`"),
                    "{err}"
                );
            },
            (got, want) => panic!("expected rejection for {want:?}, got {got:?}"),
        }
    }

    fn ro_vendor_roots() -> Value {
        json!(["/w", { "path": "/w/vendor", "mode": "ro" }])
    }

    // `parent` -> `mid` (with `mid_roots`) -> `leaf`.
    fn chain(
        parent_roots: &Value,
        mid_roots: &Value,
        leaf_tools: &[&str],
        leaf_patch: &Value,
    ) -> Value {
        json!({
            "budget": { "max_agent_calls": 3, "timeout_secs": 60 },
            "agents": {
                "parent": agent(
                    &["subagent.mid"],
                    &json!({ "max_subagent_depth": 2, "roots": parent_roots }),
                ),
                "mid": agent(
                    &["subagent.leaf"],
                    &json!({ "max_subagent_depth": 1, "roots": mid_roots }),
                ),
                "leaf": agent(leaf_tools, leaf_patch),
            },
        })
    }

    fn assert_rejected_naming(
        got: Result<PipelineSpec, crate::error::PipelineError>,
        needles: Option<&[&str]>,
    ) {
        match (got, needles) {
            (Ok(_), None) => {},
            (Err(err), Some(needles)) => {
                let err = err.to_string();
                assert!(
                    needles.iter().all(|needle| err.contains(needle)),
                    "{needles:?} in {err}"
                );
            },
            (got, needles) => panic!("expected rejection naming {needles:?}, got {got:?}"),
        }
    }

    const PARENT_LEAF_VENDOR: Option<&[&str]> = Some(&["`parent`", "`leaf`", "/w/vendor"]);

    // `mid` declares no roots, so `leaf` answers to `parent`, its nearest jailing ancestor.
    #[rstest::rstest]
    #[case::rw_leaf_root_on_the_ro_root(
        ro_vendor_roots(),
        &["Write"],
        json!({ "roots": ["/w/vendor"] }),
        PARENT_LEAF_VENDOR
    )]
    #[case::unconfined_bash_leaf_without_roots(
        ro_vendor_roots(),
        &["Bash"],
        json!({ "unconfined_shell": true }),
        PARENT_LEAF_VENDOR
    )]
    #[case::web_only_leaf_without_roots(ro_vendor_roots(), &["WebFetch"], json!({}), None)]
    #[case::rw_leaf_root_in_an_all_rw_chain(
        json!(["/w"]),
        &["Write"],
        json!({ "roots": ["/w/src"] }),
        None
    )]
    #[case::unconfined_bash_leaf_in_an_all_rw_chain(
        json!(["/w"]),
        &["Bash"],
        json!({ "unconfined_shell": true }),
        None
    )]
    fn checks_a_grandchild_against_its_nearest_jailing_ancestor(
        #[case] parent_roots: Value,
        #[case] leaf_tools: &[&str],
        #[case] leaf_patch: Value,
        #[case] rejected_naming: Option<&[&str]>,
    ) {
        let plan = chain(&parent_roots, &json!([]), leaf_tools, &leaf_patch);

        assert_rejected_naming(PipelineSpec::from_plan_value(plan, &[]), rejected_naming);
    }

    // `mid` has its own rw-only root `/w/src`; `leaf` must satisfy both `mid` and `parent`.
    #[rstest::rstest]
    #[case::rw_leaf_root_inside_the_mid_root(&["Write"], json!({ "roots": ["/w/src/x"] }), None)]
    #[case::rw_leaf_root_outside_the_mid_root(
        &["Write"],
        json!({ "roots": ["/w/other"] }),
        Some(&["`mid`", "`leaf`", "/w/other"][..])
    )]
    #[case::unconfined_bash_leaf_without_roots(
        &["Bash"],
        json!({ "unconfined_shell": true }),
        PARENT_LEAF_VENDOR
    )]
    fn checks_a_grandchild_against_every_jailing_ancestor(
        #[case] leaf_tools: &[&str],
        #[case] leaf_patch: Value,
        #[case] rejected_naming: Option<&[&str]>,
    ) {
        let plan = chain(
            &ro_vendor_roots(),
            &json!(["/w/src"]),
            leaf_tools,
            &leaf_patch,
        );

        assert_rejected_naming(PipelineSpec::from_plan_value(plan, &[]), rejected_naming);
    }

    // Depth strictly decreases along every edge, so the depth rule rejects any
    // cycle; validation must still return rather than walk the cycle forever.
    #[test]
    fn checks_cyclic_delegation_below_an_ro_root_is_rejected_by_the_depth_rule() {
        let plan = json!({
            "budget": { "max_agent_calls": 3, "timeout_secs": 60 },
            "agents": {
                "parent": agent(
                    &["subagent.a"],
                    &json!({ "max_subagent_depth": 2, "roots": ro_vendor_roots() }),
                ),
                "a": agent(&["subagent.b"], &json!({ "max_subagent_depth": 1 })),
                "b": agent(&["subagent.a"], &json!({})),
            },
        });

        let err = PipelineSpec::from_plan_value(plan, &[])
            .expect_err("a cycle cannot pass the depth rule")
            .to_string();

        assert!(
            err.contains(
                "agent `b` (max_subagent_depth=0) cannot delegate to `a` (max_subagent_depth=1); \
                 child must be at most parent - 1"
            ),
            "{err}"
        );
    }
}
