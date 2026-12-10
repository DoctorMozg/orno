use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use genai::chat::{ChatOptions, ReasoningEffort};
use genai::resolver::AuthData;
use genai::{Client, ServiceTarget};
use reqwest::{RequestBuilder, Url};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::llm::{Effort, EffortResolution, EndpointOverride, LlmRequest};

const ISSUE_URL: &str = "https://github.com/DoctorMozg/orno/issues/new";
const METADATA_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;
/// `anthropic-version` for the models probe, which reads the capability fields this version returns.
pub(super) const ANTHROPIC_MODELS_API_VERSION: &str = "2026-10-21";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Level {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

const LEVELS: [(&str, Level); 7] = [
    ("none", Level::Off),
    ("minimal", Level::Minimal),
    ("low", Level::Low),
    ("medium", Level::Medium),
    ("high", Level::High),
    ("xhigh", Level::XHigh),
    ("max", Level::Max),
];

impl Level {
    fn keyword(self) -> &'static str {
        LEVELS[self as usize].0
    }
}

impl From<Effort> for Level {
    fn from(effort: Effort) -> Self {
        match effort {
            Effort::None => Self::Off,
            Effort::Low => Self::Low,
            Effort::Medium => Self::Medium,
            Effort::High => Self::High,
            Effort::XHigh => Self::XHigh,
            Effort::Max => Self::Max,
        }
    }
}

#[derive(Clone, Copy)]
enum RequestFormat {
    Completions,
    AnthropicEffort { adaptive: bool },
    AnthropicBudget,
    OllamaLevel,
    OllamaSwitch,
}

pub(super) struct Capabilities {
    levels: Vec<Level>,
    format: RequestFormat,
}

impl Capabilities {
    fn new(format: RequestFormat, levels: &[Level]) -> Self {
        Self {
            format,
            levels: levels.to_vec(),
        }
    }

    fn select(&self, effort: Effort) -> Option<Level> {
        let requested = Level::from(effort);
        let available = self.levels.iter().copied().filter(|&level| {
            // An enabled effort should never silently turn thinking off.
            level != Level::Off || requested == Level::Off
        });
        available
            .clone()
            .filter(|&level| level <= requested)
            .max()
            .or_else(|| available.min())
    }

    /// The level actually sent for `effort`; `None` leaves the endpoint default.
    fn resolve(&self, effort: Effort, max_tokens: Option<u32>) -> Option<Level> {
        let level = self.select(effort)?;
        let budget_unfit = matches!(self.format, RequestFormat::AnthropicBudget)
            && level != Level::Off
            && max_tokens.is_some_and(|cap| cap <= 1024);
        (!budget_unfit).then_some(level)
    }

    fn apply(&self, level: Level, options: ChatOptions, max_tokens: Option<u32>) -> ChatOptions {
        match self.format {
            RequestFormat::Completions => {
                options.with_extra_body(json!({"reasoning_effort": level.keyword()}))
            },
            RequestFormat::AnthropicBudget | RequestFormat::AnthropicEffort { .. }
                if level == Level::Off =>
            {
                options.with_extra_body(json!({"thinking": {"type": "disabled"}}))
            },
            RequestFormat::AnthropicEffort { adaptive } => {
                let mut body = json!({"output_config": {"effort": level.keyword()}});
                if adaptive {
                    body["thinking"] = json!({"type": "adaptive"});
                }
                options.with_extra_body(body)
            },
            RequestFormat::AnthropicBudget => {
                if max_tokens.is_some_and(|cap| cap <= 1024) {
                    tracing::warn!(
                        ?max_tokens,
                        "Completion cap cannot fit Anthropic's minimum thinking budget. Using the endpoint default.",
                    );
                    return options;
                }
                let budget = match level {
                    Level::Low => 1024,
                    Level::Medium => 8_000,
                    _ => 24_000,
                };
                // Extended thinking must fit inside the completion cap.
                let budget = max_tokens.map_or(budget, |cap| budget.min(cap.saturating_sub(1)));
                options.with_extra_body(json!({
                    "thinking": {"type": "enabled", "budget_tokens": budget}
                }))
            },
            RequestFormat::OllamaSwitch => options.with_reasoning_effort(if level == Level::Off {
                ReasoningEffort::Zero
            } else {
                ReasoningEffort::Budget(0) // The Ollama adapter renders a budget as `true`.
            }),
            RequestFormat::OllamaLevel => options.with_reasoning_effort(match level {
                Level::Off => ReasoningEffort::Zero,
                Level::Minimal | Level::Low => ReasoningEffort::Low,
                Level::Medium => ReasoningEffort::Medium,
                Level::High => ReasoningEffort::High,
                Level::XHigh | Level::Max => ReasoningEffort::Max,
            }),
        }
    }
}

/// Include the request's endpoint and credentials in the cache scope, so two
/// tenants reaching the same server cannot read one another's capability data.
type CacheKey = (Arc<str>, Arc<str>, Option<Arc<EndpointOverride>>);
type CachedCapabilities = Arc<OnceCell<Option<Capabilities>>>;

fn cache_key(req: &LlmRequest) -> CacheKey {
    (
        req.provider.clone(),
        req.model.clone(),
        req.endpoint.clone(),
    )
}

#[derive(Default)]
pub(super) struct EffortResolver {
    cache: Mutex<HashMap<CacheKey, CachedCapabilities>>,
}

impl EffortResolver {
    pub(super) fn plan_probe(
        &self,
        req: &LlmRequest,
        target: &ServiceTarget,
    ) -> Result<Option<MetadataProbe>, ()> {
        if self
            .cache
            .lock()
            .expect("effort capability cache lock poisoned")
            .get(&cache_key(req))
            .is_some_and(|probe| probe.initialized())
        {
            return Ok(None);
        }
        MetadataProbe::plan(req, target)
    }

    /// Capabilities for `req`'s model, discovered once per cache key; `discover`
    /// only runs on a miss.
    async fn capabilities(
        &self,
        req: &LlmRequest,
        discover: impl Future<Output = Option<Capabilities>>,
    ) -> CachedCapabilities {
        let cached = self
            .cache
            .lock()
            .expect("effort capability cache lock poisoned")
            .entry(cache_key(req))
            .or_default()
            .clone();
        cached
            .get_or_init(|| async {
                discover
                    .await
                    .or_else(|| documented(&req.provider, &req.model))
            })
            .await;
        cached
    }

    /// The effort `req` asks for and the provider keyword [`Self::apply`] sends
    /// for it, sharing the capability cache; `None` without a requested effort.
    pub(super) async fn resolve(
        &self,
        req: &LlmRequest,
        discover: impl Future<Output = Option<Capabilities>>,
    ) -> Option<EffortResolution> {
        let requested = req.effort?;
        let cached = self.capabilities(req, discover).await;
        let level = cached
            .get()
            .and_then(Option::as_ref)
            .and_then(|capabilities| capabilities.resolve(requested, req.max_tokens));
        Some(EffortResolution {
            requested,
            resolved: level.map(|level| level.keyword().to_owned()),
        })
    }

    pub(super) async fn apply(
        &self,
        req: &LlmRequest,
        options: ChatOptions,
        discover: impl Future<Output = Option<Capabilities>>,
    ) -> ChatOptions {
        let Some(requested) = req.effort else {
            return options;
        };
        let cached = self.capabilities(req, discover).await;
        if let Some(capabilities) = cached.get().and_then(Option::as_ref)
            && let Some(level) = capabilities.select(requested)
        {
            tracing::debug!(?requested, ?level, "resolved model reasoning effort");
            return capabilities.apply(level, options, req.max_tokens);
        }

        tracing::warn!(
            ?requested,
            provider = %req.provider,
            model = %req.model,
            issue_url = ISSUE_URL,
            "Reasoning effort is unknown or unsupported. Using the endpoint default. Open an Orno issue to request support.",
        );
        options
    }
}

pub(super) async fn discover(client: &Client, req: &LlmRequest) -> Option<Capabilities> {
    if !MetadataProbe::supported(req) {
        return None;
    }
    let target = client
        .resolve_service_target(req.model.as_ref())
        .await
        .ok()?;
    MetadataProbe::plan(req, &target).ok()??.discover(req).await
}

pub(super) struct MetadataProbe {
    pub(super) url: Url,
    model: String,
    auth: AuthData,
}

impl MetadataProbe {
    fn supported(req: &LlmRequest) -> bool {
        matches!(req.provider.as_ref(), "anthropic" | "openrouter" | "ollama")
    }

    pub(super) fn plan(req: &LlmRequest, target: &ServiceTarget) -> Result<Option<Self>, ()> {
        if req.effort.is_none() || !Self::supported(req) {
            return Ok(None);
        }
        let (_, model) = target.model.model_name.namespace_and_name();
        let base = Url::parse(target.endpoint.base_url()).map_err(|_| ())?;
        let url = match req.provider.as_ref() {
            "anthropic" => {
                let mut url = base.join("models/").map_err(|_| ())?;
                url.path_segments_mut()?.pop_if_empty().push(model);
                url
            },
            "openrouter" => base.join("models").map_err(|_| ())?,
            "ollama" => base.join("api/show").map_err(|_| ())?,
            _ => return Ok(None),
        };
        Ok(Some(Self {
            url,
            model: model.to_owned(),
            auth: target.auth.clone(),
        }))
    }

    pub(super) async fn discover(&self, req: &LlmRequest) -> Option<Capabilities> {
        let http = reqwest::Client::builder()
            .timeout(METADATA_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .ok()?;

        let request = if req.provider.as_ref() == "ollama" {
            http.post(self.url.clone())
                .json(&json!({"model": self.model}))
        } else {
            http.get(self.url.clone())
        };
        let mut response = metadata_auth(request, &self.auth, req)
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        // Providers may return a catalog, but bound the body even for custom
        // gateways that omit Content-Length.
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len() + chunk.len() > MAX_METADATA_BYTES {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        let data: Value = serde_json::from_slice(&bytes).ok()?;
        match req.provider.as_ref() {
            "anthropic" => anthropic_metadata(&data, &self.model),
            "openrouter" => router_metadata(&data, &self.model),
            "ollama" => ollama_metadata(&data),
            _ => None,
        }
    }
}

fn metadata_auth(mut request: RequestBuilder, auth: &AuthData, req: &LlmRequest) -> RequestBuilder {
    let headers = req.endpoint.as_ref().map(|endpoint| &endpoint.headers);
    let auth_header = match req.provider.as_ref() {
        "anthropic" => Some("x-api-key"),
        "openrouter" => Some("authorization"),
        _ => None,
    };
    if let Some(name) = auth_header
        && !headers.is_some_and(|headers| headers.keys().any(|key| key.eq_ignore_ascii_case(name)))
        && let Ok(key) = auth.single_key_value()
        && !key.is_empty()
    {
        request = if name == "authorization" {
            request.bearer_auth(key)
        } else {
            request.header(name, key)
        };
    }
    if req.provider.as_ref() == "anthropic"
        && !headers.is_some_and(|headers| {
            headers
                .keys()
                .any(|key| key.eq_ignore_ascii_case("anthropic-version"))
        })
    {
        request = request.header("anthropic-version", ANTHROPIC_MODELS_API_VERSION);
    }
    if let Some(headers) = headers {
        for (name, value) in headers {
            request = request.header(name, value);
        }
    }
    request
}

fn named_levels(values: &[Value]) -> impl Iterator<Item = Level> {
    values.iter().filter_map(|value| {
        LEVELS
            .iter()
            .find(|(keyword, _)| value.as_str() == Some(keyword))
            .map(|(_, level)| *level)
    })
}

fn router_metadata(data: &Value, model: &str) -> Option<Capabilities> {
    let model = data["data"]
        .as_array()?
        .iter()
        .find(|entry| entry["id"].as_str() == Some(model))?;
    let reasoning = model["reasoning"].as_object()?;
    let mandatory = reasoning
        .get("mandatory")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut levels = match reasoning.get("supported_efforts") {
        Some(Value::Null) => LEVELS.iter().map(|(_, level)| *level).collect(),
        Some(values) => named_levels(values.as_array()?).collect::<Vec<_>>(),
        None => Vec::new(),
    };
    if mandatory {
        levels.retain(|&level| level != Level::Off);
    }
    Some(Capabilities {
        levels,
        format: RequestFormat::Completions,
    })
}

fn ollama_metadata(data: &Value) -> Option<Capabilities> {
    let values = data["thinking"]["values"].as_array()?;
    let mut levels: Vec<_> = named_levels(values)
        .filter(|level| matches!(level, Level::Low | Level::Medium | Level::High | Level::Max))
        .collect();
    let format = if levels.is_empty() && values.contains(&Value::Bool(true)) {
        levels.push(Level::High);
        RequestFormat::OllamaSwitch
    } else {
        RequestFormat::OllamaLevel
    };
    if !levels.is_empty() && values.contains(&Value::Bool(false)) {
        levels.push(Level::Off);
    }
    Some(Capabilities { levels, format })
}

fn anthropic_metadata(data: &Value, model: &str) -> Option<Capabilities> {
    let capabilities = data["capabilities"].as_object()?;
    let effort = capabilities.get("effort")?;
    let thinking = &capabilities.get("thinking")?["types"];
    let resolved_model = data["id"].as_str().unwrap_or(model);
    let mut levels: Vec<_> = LEVELS
        .iter()
        .filter_map(|(name, level)| {
            effort[*name]["supported"]
                .as_bool()
                .unwrap_or(false)
                .then_some(*level)
        })
        .collect();
    let format = if levels.is_empty() && thinking["enabled"]["supported"] == true {
        levels.extend([Level::Low, Level::Medium, Level::High]);
        RequestFormat::AnthropicBudget
    } else {
        RequestFormat::AnthropicEffort {
            adaptive: thinking["adaptive"]["supported"] == true,
        }
    };
    // The metadata schema can advertise the disabled type even for models
    // that reject it. Use the documented restriction for always-on families.
    if thinking["disabled"]["supported"] == true && !anthropic_always_thinks(resolved_model) {
        levels.push(Level::Off);
    }
    Some(Capabilities { levels, format })
}

fn is_family(model: &str, family: &str) -> bool {
    model == family
        || model
            .strip_prefix(family)
            .and_then(|suffix| suffix.strip_prefix('-'))
            .is_some_and(|date| match date.as_bytes() {
                [y @ .., b'-', m1, m2, b'-', d1, d2] if y.len() == 4 => {
                    y.iter().chain([m1, m2, d1, d2]).all(u8::is_ascii_digit)
                },
                digits if digits.len() == 8 => digits.iter().all(u8::is_ascii_digit),
                _ => false,
            })
}

fn documented(provider: &str, model: &str) -> Option<Capabilities> {
    use Level::{High, Low, Max, Medium, Minimal, Off, XHigh};
    let model = if provider == "openrouter" {
        let (vendor, model) = model.split_once('/')?;
        return match vendor {
            "openai" => documented("openai", model),
            // A gateway's Claude controls can differ from the Messages API.
            _ => None,
        };
    } else {
        model
    };
    let family = |families: &[&str]| families.iter().any(|name| is_family(model, name));
    let levels: &[Level] = match provider {
        "openai" if family(&["gpt-6.2-astra", "gpt-6.2-sol", "gpt-6-astra", "gpt-6.1-sol"]) => {
            &[Low, Medium, High, XHigh, Max]
        },
        "openai" if family(&["gpt-6-sol", "gpt-6-luna", "gpt-6.1-terra"]) => {
            &[Off, Low, Medium, High, XHigh, Max]
        },
        "openai"
            if family(&[
                "gpt-5.2",
                "gpt-5.4",
                "gpt-5.4-mini",
                "gpt-5.4-nano",
                "gpt-5.5",
            ]) =>
        {
            &[Off, Low, Medium, High, XHigh]
        },
        "openai" if family(&["gpt-5.1"]) => &[Off, Low, Medium, High],
        "openai" if family(&["gpt-5", "gpt-5-mini", "gpt-5-nano"]) => &[Minimal, Low, Medium, High],
        "openai" if family(&["o1", "o3", "o3-mini", "o4-mini"]) => &[Low, Medium, High],
        "anthropic" => return anthropic_documented(model),
        "ollama" if matches!(model.split(':').next(), Some("gpt-oss")) => {
            return Some(Capabilities::new(
                RequestFormat::OllamaLevel,
                &[Low, Medium, High],
            ));
        },
        _ => return None,
    };
    Some(Capabilities::new(RequestFormat::Completions, levels))
}

fn anthropic_always_thinks(model: &str) -> bool {
    model.starts_with("claude-fable-")
        || model.starts_with("claude-mythos-")
        || is_family(model, "claude-opus-5-5")
        || is_family(model, "claude-sonnet-5-5")
}

fn anthropic_documented(model: &str) -> Option<Capabilities> {
    use Level::{High, Low, Max, Medium, Off, XHigh};
    let family = |families: &[&str]| families.iter().any(|name| is_family(model, name));
    let (format, levels): (_, &[Level]) = if anthropic_always_thinks(model) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Low, Medium, High, XHigh, Max],
        )
    } else if family(&[
        "claude-opus-4-7",
        "claude-opus-4-8",
        "claude-opus-5",
        "claude-haiku-5-5",
        "claude-sonnet-5",
    ]) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Off, Low, Medium, High, XHigh, Max],
        )
    } else if family(&["claude-opus-4-6", "claude-sonnet-4-6"]) {
        (
            RequestFormat::AnthropicEffort { adaptive: true },
            &[Off, Low, Medium, High, Max],
        )
    } else if family(&["claude-opus-4-5"]) {
        (
            RequestFormat::AnthropicEffort { adaptive: false },
            &[Off, Low, Medium, High],
        )
    } else if family(&[
        "claude-haiku-4-5",
        "claude-sonnet-4-5",
        "claude-opus-4-1",
        "claude-opus-4",
        "claude-sonnet-4",
        "claude-3-7-sonnet",
    ]) {
        (RequestFormat::AnthropicBudget, &[Off, Low, Medium, High])
    } else {
        return None;
    };
    Some(Capabilities::new(format, levels))
}
