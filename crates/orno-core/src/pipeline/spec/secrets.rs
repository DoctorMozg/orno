//! Secret traversal, resolution, sandbox collection, and runtime spec helpers.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::error::PipelineError;
use crate::middleware::ResolvedMiddleware;
use crate::sandbox::SandboxSite;

use super::super::schema::{AgentConfig, McpAuthConfig, McpServerConfig, RetryPolicy};
use super::super::secret::{SecretString, credential_env_key, opaque_env_value};
use super::PipelineSpec;

#[derive(Clone, Copy)]
pub(crate) enum SecretSite<'a> {
    Header,
    Auth,
    Env(&'a str),
}

impl SecretSite<'_> {
    pub(in crate::pipeline) fn is_credential(self, text: &str, declared: &[String]) -> bool {
        match self {
            Self::Header | Self::Auth => true,
            Self::Env(key) => {
                credential_env_key(key)
                    || opaque_env_value(text)
                    || declared.iter().any(|name| name == key)
            },
        }
    }
}

// Shared by the read and mutable visitors so each secret site is declared once.
macro_rules! visit_secret_sites {
    ($spec:ident, $visit:ident, $iter:ident, $($borrow:tt)+) => {{
        for (name, agent) in $spec.agents.$iter() {
            for (key, text) in agent.headers.$iter() {
                $visit(format!("agents.{name}.headers.{key}"), SecretSite::Header, text);
            }
            for (key, text) in agent.policy.bash_env.set.$iter() {
                $visit(format!("agents.{name}.policy.bash_env.set.{key}"), SecretSite::Env(key), text);
            }
        }
        for (name, server) in $spec.mcp_servers.$iter() {
            match server {
                McpServerConfig::Stdio(stdio) => {
                    for (key, text) in stdio.env.$iter() {
                        $visit(format!("mcp_servers.{name}.env.{key}"), SecretSite::Env(key), text);
                    }
                },
                McpServerConfig::Http(http) => {
                    for (key, text) in http.headers.$iter() {
                        $visit(format!("mcp_servers.{name}.headers.{key}"), SecretSite::Header, text);
                    }
                    let (field, text) = match $($borrow)+ http.auth {
                        Some(McpAuthConfig::Bearer { token }) => ("token", token),
                        Some(McpAuthConfig::Basic { password, .. }) => ("password", password),
                        Some(McpAuthConfig::OauthClientSecret { client_secret, .. }) => ("client_secret", client_secret),
                        Some(McpAuthConfig::OauthPrivateKeyJwt { private_key, .. }) => ("private_key", private_key),
                        None | Some(McpAuthConfig::None) => continue,
                    };
                    $visit(format!("mcp_servers.{name}.auth.{field}"), SecretSite::Auth, text);
                },
            }
        }
        for (name, command) in $spec.commands.$iter() {
            for (key, text) in command.env.$iter() {
                $visit(format!("commands.{name}.env.{key}"), SecretSite::Env(key), text);
            }
        }
    }};
}

impl PipelineSpec {
    /// Every sandbox the spec declares, for [`crate::sandbox::prepare`] at
    /// run start.
    pub fn sandbox_sites(&mut self) -> impl Iterator<Item = SandboxSite<'_>> {
        let commands = self
            .commands
            .values_mut()
            .filter_map(|cmd| cmd.sandbox.as_mut())
            .map(|spec| SandboxSite { spec, roots: None });
        commands.chain(agent_sandbox_sites(&mut self.agents, true))
    }

    /// Effective middleware for a declared agent, including a child agent.
    /// Every agent starts from the same pipeline defaults.
    #[must_use]
    pub fn resolved_middleware(&self, agent_name: &str) -> Option<ResolvedMiddleware> {
        self.agents
            .get(agent_name)
            .map(|agent| self.middleware.resolve(Some(&agent.middleware)))
    }

    /// Effective retry policy for an agent: its own `retry`, else the plan's,
    /// else [`RetryPolicy::default`]. An undeclared agent skips the first step.
    #[must_use]
    pub fn resolved_retry(&self, agent_name: &str) -> RetryPolicy {
        self.agents
            .get(agent_name)
            .and_then(|agent| agent.retry)
            .or(self.retry)
            .unwrap_or_default()
    }

    /// A copy with every secret reference replaced by its value, for use at
    /// run time.
    ///
    /// Errors: `PipelineError::Validation` naming each referenced secret
    /// that has no value.
    pub fn resolve_secrets(
        &self,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Self, PipelineError> {
        let mut resolved = self.clone();
        let mut missing = Vec::new();
        resolved.visit_secret_strings_mut(|_, _, text| {
            if text.secret_name().is_some() {
                match text.resolved(secrets) {
                    Some(value) => *text = value,
                    None => missing.extend(text.secret_name().map(str::to_string)),
                }
            }
        });
        missing.sort();
        missing.dedup();
        collect_errors(
            missing
                .into_iter()
                .map(|name| {
                    format!(
                        "secret `{name}` has no value; set it in the process environment \
                         or pass it with `--secrets-file`"
                    )
                })
                .collect(),
        )?;
        Ok(resolved)
    }

    /// Canonical declaration JSON for internal use. Unresolved handles remain
    /// handles, and literal declarations are retained for identity checks.
    pub fn to_plan_value(&self) -> Result<Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    /// Render a masked plan with the same credential sources used at runtime.
    ///
    /// # Errors
    /// Returns a serialization error if a plan setting cannot be encoded.
    pub fn to_plan_display_value_with_env(
        &self,
        secrets: &BTreeMap<String, String>,
        declared: &[String],
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Value, serde_json::Error> {
        let known = crate::events::Redactor::pipeline_values(self, secrets, lookup)
            .into_iter()
            .enumerate()
            .map(|(index, value)| (index.to_string(), value))
            .collect();
        self.to_plan_display_value_with(&known, declared)
    }

    /// Run-level middleware without agent overrides.
    #[must_use]
    pub fn default_middleware(&self) -> ResolvedMiddleware {
        self.middleware.resolve(None)
    }

    /// Whether the run or any agent has an effective PII policy.
    #[must_use]
    pub fn has_any_pii(&self) -> bool {
        self.default_middleware().pii.is_some()
            || self.agents.keys().any(|name| {
                self.resolved_middleware(name)
                    .is_some_and(|policy| policy.pii.is_some())
            })
    }

    pub(crate) fn visit_secret_strings<'a>(
        &'a self,
        mut visit: impl FnMut(String, SecretSite<'a>, &'a SecretString),
    ) {
        visit_secret_sites!(self, visit, iter, &);
    }

    pub(in crate::pipeline) fn visit_secret_strings_mut(
        &mut self,
        mut visit: impl FnMut(String, SecretSite<'_>, &mut SecretString),
    ) {
        visit_secret_sites!(self, visit, iter_mut, &mut);
    }

    /// Distinct secret handle names referenced across every secret-bearing site in this plan.
    #[must_use]
    pub fn referenced_secret_names(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        self.visit_secret_strings(|_, _, text| {
            if let Some(name) = text.secret_name() {
                names.insert(name.to_owned());
            }
        });
        names
    }

    /// Literal credential text keyed by path, for the run's `Redactor`: headers, MCP auth (Basic
    /// as `user:password`), and env or `bash_env.set` values named or shaped like a credential.
    #[must_use]
    pub fn literal_credentials(&self) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        self.visit_secret_strings(|path, site, value| {
            if let Some(text) = value.literal().filter(|text| site.is_credential(text, &[])) {
                out.insert(path, text.to_owned());
            }
        });
        for (name, server) in &self.mcp_servers {
            if let McpServerConfig::Http(http) = server
                && let Some(McpAuthConfig::Basic { user, password }) = &http.auth
                && let Some(password) = password.literal()
            {
                out.insert(
                    format!("mcp_servers.{name}.auth.basic"),
                    format!("{user}:{password}"),
                );
            }
        }
        out
    }

    /// Declared MCP servers that some agent, subagents included, lists as
    /// `mcp.<server>.<tool>` or `mcp.<server>.*`.
    #[must_use]
    pub fn referenced_mcp_servers(&self) -> BTreeSet<&str> {
        self.agents
            .values()
            .flat_map(|agent| &agent.allowed_tools)
            .filter_map(|tool| crate::util::mcp_tool_parts(tool))
            .map(|(server, _)| server)
            .filter(|server| self.mcp_servers.contains_key(*server))
            .collect()
    }
}

/// The sandboxes of `agents`. With `bind_rw_to_roots`, an agent that
/// confines its file tools to `roots` and relies on its sandbox for `Bash`
/// has its `rw` paths held inside those roots.
pub fn agent_sandbox_sites(
    agents: &mut BTreeMap<String, AgentConfig>,
    bind_rw_to_roots: bool,
) -> impl Iterator<Item = SandboxSite<'_>> {
    agents.values_mut().filter_map(move |cfg| {
        let AgentConfig {
            policy,
            allowed_tools,
            ..
        } = cfg;
        let confined = bind_rw_to_roots
            && !policy.unconfined_shell
            && !policy.roots.is_empty()
            && allowed_tools.iter().any(|t| t == "Bash");
        let roots = confined.then_some(policy.roots.as_slice());
        policy
            .sandbox
            .as_mut()
            .map(|spec| SandboxSite { spec, roots })
    })
}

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

/// Names the environment can carry and `secret("NAME")` can refer to.
pub fn is_secret_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}
