//! Reference-aware and credential-aware plan inspection.

mod keywords;
mod plan;
mod pointer;
mod schema;
mod scope_index;

use std::borrow::Cow;
use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::events::Redactor;
use crate::middleware::{MiddlewareConfig, STAGE_ORDER};

use super::spec::SecretSite;
use super::{McpAuthConfig, McpServerConfig, PipelineSpec, SecretString};
use keywords::standard_schema_keyword;
use plan::mask_plan_values;

impl PipelineSpec {
    /// The plan for CLI inspection, with headers, MCP credentials and raw
    /// privacy rules masked. The CLI also masks known credentials in free text.
    ///
    /// Errors: a settings value cannot be serialized as JSON.
    pub fn to_plan_display_value(&self) -> Result<Value, serde_json::Error> {
        self.to_plan_display_value_with(&BTreeMap::new(), &[])
    }

    /// Render a masked plan using extra known values and the declared secret names.
    ///
    /// Errors: a settings value cannot be serialized as JSON.
    pub fn to_plan_display_value_with(
        &self,
        known: &BTreeMap<String, String>,
        declared: &[String],
    ) -> Result<Value, serde_json::Error> {
        let (redactor, reference_redactor) = self.plan_display_redactors(known, declared);
        let mut visible = self.clone();
        visible.middleware = MiddlewareConfig::default();
        for agent in visible.agents.values_mut() {
            agent.middleware = MiddlewareConfig::default();
        }
        visible.visit_secret_strings_mut(|_, site, credential| match credential {
            SecretString::Literal(text) if site.is_credential(text, declared) => {
                *text = "***".into();
            },
            SecretString::Secret(handle) if matches!(site, SecretSite::Auth) => {
                if let Some(prefix) = &mut handle.prefix {
                    *prefix = "***".into();
                }
            },
            _ => {},
        });
        let mut value = visible.to_plan_value()?;
        let defaults = self.default_middleware();
        if !defaults.is_empty()
            || self
                .agents
                .values()
                .any(|agent| !agent.middleware.resolve(None).is_empty())
        {
            for (name, agent) in &self.agents {
                let effective = self.resolved_middleware(name).expect("agent is declared");
                value["agents"][name]["middleware"] = effective.summary(Some(&agent.allowed_tools));
            }
            value["middleware"] = json!({
                "defaults": defaults.summary(None),
                "stage_order": STAGE_ORDER,
            });
        }
        let configured = value.get("middleware").is_some();
        mask_plan_values(
            &redactor,
            reference_redactor.as_ref().unwrap_or(&redactor),
            &mut value,
            configured,
        );
        value.sort_all_objects();
        Ok(value)
    }

    /// Redact known values, credential literals and authentication metadata in diagnostics.
    #[must_use]
    pub fn inspection_redactor(
        &self,
        known: &BTreeMap<String, String>,
        declared: &[String],
    ) -> Redactor {
        let credentials = self.inspection_credentials(known, declared);
        Redactor::from_secret_values(
            credentials
                .iter()
                .map(Cow::as_ref)
                .chain(self.inspection_metadata()),
        )
    }

    fn plan_display_redactors(
        &self,
        known: &BTreeMap<String, String>,
        declared: &[String],
    ) -> (Redactor, Option<Redactor>) {
        let credentials = self.inspection_credentials(known, declared);
        let metadata = self.inspection_metadata();
        let redactor = Redactor::from_secret_values(
            credentials
                .iter()
                .map(Cow::as_ref)
                .chain(metadata.iter().copied()),
        );
        let reference_redactor = metadata
            .iter()
            .any(|text| standard_schema_keyword(text))
            .then(|| {
                Redactor::from_secret_values(
                    credentials.iter().map(Cow::as_ref).chain(
                        metadata
                            .into_iter()
                            .filter(|text| !standard_schema_keyword(text)),
                    ),
                )
            });
        (redactor, reference_redactor)
    }

    fn inspection_credentials<'a>(
        &'a self,
        known: &'a BTreeMap<String, String>,
        declared: &[String],
    ) -> Vec<Cow<'a, str>> {
        let mut patterns: Vec<_> = known
            .values()
            .map(|value| Cow::Borrowed(value.as_str()))
            .collect();
        patterns.extend(self.literal_credentials().into_values().map(Cow::Owned));
        self.visit_secret_strings(|_, site, value| {
            match value {
                SecretString::Literal(text) if matches!(site, SecretSite::Env(key) if declared.iter().any(|name| name == key)) => {
                    patterns.push(Cow::Borrowed(text));
                },
                SecretString::Secret(handle) if matches!(site, SecretSite::Auth) => {
                    patterns.extend(handle.prefix.as_deref().map(Cow::Borrowed));
                },
                _ => {},
            }
        });
        patterns
    }

    fn inspection_metadata(&self) -> Vec<&str> {
        let mut patterns = Vec::new();
        for server in self.mcp_servers.values() {
            let McpServerConfig::Http(http) = server else {
                continue;
            };
            match &http.auth {
                Some(McpAuthConfig::Basic { user, .. }) => patterns.push(user.as_str()),
                Some(McpAuthConfig::OauthClientSecret {
                    client_id,
                    scopes,
                    resource,
                    ..
                }) => {
                    patterns.push(client_id.as_str());
                    patterns.extend(scopes.iter().map(String::as_str));
                    patterns.extend(resource.as_deref());
                },
                Some(McpAuthConfig::OauthPrivateKeyJwt {
                    client_id,
                    scopes,
                    resource,
                    audience,
                    ..
                }) => {
                    patterns.push(client_id.as_str());
                    patterns.extend(scopes.iter().map(String::as_str));
                    patterns.extend(resource.as_deref());
                    patterns.extend(audience.as_deref());
                },
                _ => {},
            }
        }
        patterns
    }
}

#[cfg(test)]
mod tests;
