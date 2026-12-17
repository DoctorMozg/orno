//! Built-in middleware declarations and their effective policy.

pub mod budget;
pub mod cache;
pub mod command;
pub mod compress;
pub(crate) mod pipeline;
pub mod privacy;

pub use pipeline::{MiddlewareStage, StageOutcome, StageRequest, StageResponse};

use std::borrow::Cow;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use budget::ContextBudgetSettings;
use cache::{CacheTelemetrySettings, PromptCacheSettings};
use command::CommandFilterSettings;
use compress::CompressionSettings;
use privacy::PiiSettings;

/// Processing order across tool handling, model requests and responses. Registered
/// [`MiddlewareStage`]s run after `request_privacy`, and on replies before final egress.
pub const STAGE_ORDER: [&str; 9] = [
    "tool_privacy",
    "command_filter",
    "tool_selection",
    "compression",
    "request_privacy",
    "context_budget",
    "final_egress",
    "prompt_cache",
    "cache_telemetry",
];

/// A plugin declaration. Absence is represented by the registry's optional fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
#[schemars(rename = "{T}Declaration")]
#[non_exhaustive]
pub enum Plugin<T> {
    Enabled(T),
    Disabled(Disabled),
}

/// The only boolean allowed as a plugin declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "bool", into = "bool")]
pub struct Disabled;

impl TryFrom<bool> for Disabled {
    type Error = &'static str;

    fn try_from(value: bool) -> Result<Self, Self::Error> {
        if value {
            Err("use a settings object to enable middleware")
        } else {
            Ok(Self)
        }
    }
}

impl From<Disabled> for bool {
    fn from(_: Disabled) -> Self {
        false
    }
}

impl JsonSchema for Disabled {
    fn schema_name() -> Cow<'static, str> {
        "DisabledMiddleware".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({ "const": false })
    }
}

/// Optional fields accept omission but reject an explicit null.
pub(super) fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Registry of the built-in plugins accepted by pipeline and agent declarations.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MiddlewareConfig {
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<CommandFilterSettings>")]
    pub command_filter: Option<Plugin<CommandFilterSettings>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<CompressionSettings>")]
    pub compression: Option<Plugin<CompressionSettings>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<ContextBudgetSettings>")]
    pub context_budget: Option<Plugin<ContextBudgetSettings>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<PiiSettings>")]
    pub pii: Option<Plugin<PiiSettings>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<CacheTelemetrySettings>")]
    pub cache_telemetry: Option<Plugin<CacheTelemetrySettings>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Plugin<PromptCacheSettings>")]
    pub prompt_cache: Option<Plugin<PromptCacheSettings>>,
}

impl MiddlewareConfig {
    /// Whether this scope declares any plugin settings or disables.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.command_filter.is_none()
            && self.compression.is_none()
            && self.context_budget.is_none()
            && self.pii.is_none()
            && self.cache_telemetry.is_none()
            && self.prompt_cache.is_none()
    }

    /// Resolve pipeline defaults with an optional override for one agent.
    #[must_use]
    pub fn resolve(&self, agent: Option<&Self>) -> ResolvedMiddleware {
        fn resolve_plugin<T: Clone>(
            default: Option<&Plugin<T>>,
            override_: Option<&Plugin<T>>,
        ) -> Option<T> {
            match override_.or(default) {
                Some(Plugin::Enabled(config)) => Some(config.clone()),
                Some(Plugin::Disabled(_)) | None => None,
            }
        }

        let resolved = ResolvedMiddleware {
            command_filter: resolve_plugin(
                self.command_filter.as_ref(),
                agent.and_then(|a| a.command_filter.as_ref()),
            ),
            compression: resolve_plugin(
                self.compression.as_ref(),
                agent.and_then(|a| a.compression.as_ref()),
            ),
            context_budget: resolve_plugin(
                self.context_budget.as_ref(),
                agent.and_then(|a| a.context_budget.as_ref()),
            ),
            pii: resolve_plugin(self.pii.as_ref(), agent.and_then(|a| a.pii.as_ref())),
            cache_telemetry: resolve_plugin(
                self.cache_telemetry.as_ref(),
                agent.and_then(|a| a.cache_telemetry.as_ref()),
            ),
            prompt_cache: resolve_plugin(
                self.prompt_cache.as_ref(),
                agent.and_then(|a| a.prompt_cache.as_ref()),
            ),
        };
        if let Some(pii) = &resolved.pii {
            pii.precompile();
        }
        resolved
    }

    pub(crate) fn validate<'a>(
        &self,
        path: &str,
        tools: &(impl Iterator<Item = &'a str> + Clone),
        errors: &mut Vec<String>,
    ) {
        if let Some(Plugin::Enabled(settings)) = &self.context_budget {
            settings.validate(&format!("{path}.context_budget"), tools, errors);
        }
        if let Some(Plugin::Enabled(settings)) = &self.pii {
            settings.validate(&format!("{path}.pii"), errors);
        }
    }
}

/// Enabled settings after replacing each plugin as a whole at the agent scope.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct ResolvedMiddleware {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_filter: Option<CommandFilterSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression: Option<CompressionSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_budget: Option<ContextBudgetSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pii: Option<PiiSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_telemetry: Option<CacheTelemetrySettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache: Option<PromptCacheSettings>,
}

impl ResolvedMiddleware {
    /// Whether all plugins are off.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.command_filter.is_none()
            && self.compression.is_none()
            && self.context_budget.is_none()
            && self.pii.is_none()
            && self.cache_telemetry.is_none()
            && self.prompt_cache.is_none()
    }

    /// Effective settings safe for plan inspection. Keep raw rules out of the display.
    pub(crate) fn summary(&self, allowed_tools: Option<&[String]>) -> Value {
        let mut value = json!({});
        for (key, enabled) in [
            ("command_filter", self.command_filter.is_some()),
            ("compression", self.compression.is_some()),
            ("cache_telemetry", self.cache_telemetry.is_some()),
        ] {
            if enabled {
                value[key] = json!({});
            }
        }
        if let Some(settings) = &self.context_budget {
            let mut budget = json!(settings);
            if let Some(allowed_tools) = allowed_tools {
                let tools = settings.selected_declarations(allowed_tools);
                if tools.iter().any(|name| name.starts_with("mcp.")) {
                    budget["mcp_expansion_pending"] = json!(true);
                }
                budget["tools"] = json!(tools);
            }
            value["context_budget"] = budget;
        }
        if let Some(settings) = &self.prompt_cache {
            value["prompt_cache"] = json!(settings);
        }
        if let Some(settings) = &self.pii {
            value["pii"] = json!({
                "field_count": settings.fields.len(),
                "recognizer_count": settings.recognizers.len(),
            });
        }
        value
    }
}
