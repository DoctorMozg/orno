//! Provider registry: every decision orno makes per built-in provider (wire
//! dialect, key variable, auth header, routes, effort probe, prompt-cache
//! markers, tool-result images, legacy model suffixes) lives in one table, so
//! the transport reads a descriptor instead of matching provider names.

use std::borrow::Cow;

/// Wire dialect a built-in provider speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProviderProtocol {
    /// `OpenAI` chat completions (`openai`, `openrouter`).
    OpenAi,
    /// Anthropic Messages.
    Anthropic,
    /// Ollama's native `api/chat`.
    Ollama,
}

/// Header that carries a built-in provider's API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuthHeader {
    /// `Authorization: Bearer <key>`.
    Bearer,
    /// `x-api-key: <key>`.
    ApiKey,
}

impl AuthHeader {
    /// The header name in the casing genai's adapters use.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Bearer => "Authorization",
            Self::ApiKey => "x-api-key",
        }
    }
}

/// The metadata route an effort probe reads capabilities from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataRoute {
    /// `GET models/{model}` (Anthropic).
    Model,
    /// `GET models`, a catalog searched by model id (`OpenRouter`).
    Catalog,
    /// `POST api/show` (Ollama).
    Show,
}

/// Where a provider needs explicit prompt-cache markers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheMarkers {
    /// The provider caches prefixes on its own.
    Automatic,
    /// Top-level marker plus breakpoints on the tools and system prompt.
    Explicit,
    /// Only the top-level marker, and only for models under this vendor prefix.
    TopLevelFor(&'static str),
}

/// Model-name effort suffixes kept with their pre-`effort` meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegacySuffixes {
    None,
    /// `-max` means `xhigh`.
    Max,
    /// `-None`, and `-max` / `-xhigh` on Opus and Sonnet 4.6.
    Anthropic,
}

/// The decisions a built-in provider carries; a custom descriptor has none.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Builtin {
    protocol: ProviderProtocol,
    key_env: Option<&'static str>,
    auth_header: Option<AuthHeader>,
    /// `None` means the `OLLAMA_HOST` normalization.
    default_base_url: Option<&'static str>,
    probe: Option<MetadataRoute>,
    cache: CacheMarkers,
    tool_result_images: bool,
    legacy: LegacySuffixes,
    /// Model ids name their vendor (`openai/gpt-5`).
    gateway: bool,
    /// Accepts `reasoning_details` blocks on its default endpoint.
    reasoning_details: bool,
}

/// One provider orno knows how to address. Built-ins come from a static
/// registry; `custom` describes a provider an embedder's own `LlmTransport` serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderDescriptor {
    name: Cow<'static, str>,
    builtin: Option<Builtin>,
}

const OPENAI: &str = "openai";
const ANTHROPIC: &str = "anthropic";
const OLLAMA: &str = "ollama";
const OPENROUTER: &str = "openrouter";

/// Every `provider` value an agent may name without registering a custom one.
pub const KNOWN_PROVIDERS: &[&str] = &[OPENAI, ANTHROPIC, OLLAMA, OPENROUTER];

static BUILTINS: [ProviderDescriptor; 4] = [
    ProviderDescriptor::from_builtin(
        OPENAI,
        Builtin {
            protocol: ProviderProtocol::OpenAi,
            key_env: Some("OPENAI_API_KEY"),
            auth_header: Some(AuthHeader::Bearer),
            default_base_url: Some("https://api.openai.com/v1/"),
            probe: None,
            cache: CacheMarkers::Automatic,
            tool_result_images: false,
            legacy: LegacySuffixes::Max,
            gateway: false,
            reasoning_details: false,
        },
    ),
    ProviderDescriptor::from_builtin(
        ANTHROPIC,
        Builtin {
            protocol: ProviderProtocol::Anthropic,
            key_env: Some("ANTHROPIC_API_KEY"),
            auth_header: Some(AuthHeader::ApiKey),
            default_base_url: Some("https://api.anthropic.com/v1/"),
            probe: Some(MetadataRoute::Model),
            cache: CacheMarkers::Explicit,
            tool_result_images: true,
            legacy: LegacySuffixes::Anthropic,
            gateway: false,
            reasoning_details: false,
        },
    ),
    ProviderDescriptor::from_builtin(
        OLLAMA,
        Builtin {
            protocol: ProviderProtocol::Ollama,
            key_env: None,
            auth_header: None,
            default_base_url: None,
            probe: Some(MetadataRoute::Show),
            cache: CacheMarkers::Automatic,
            tool_result_images: false,
            legacy: LegacySuffixes::None,
            gateway: false,
            reasoning_details: false,
        },
    ),
    ProviderDescriptor::from_builtin(
        OPENROUTER,
        Builtin {
            protocol: ProviderProtocol::OpenAi,
            key_env: Some("OPENROUTER_API_KEY"),
            auth_header: Some(AuthHeader::Bearer),
            default_base_url: Some("https://openrouter.ai/api/v1/"),
            probe: Some(MetadataRoute::Catalog),
            cache: CacheMarkers::TopLevelFor("anthropic/"),
            tool_result_images: false,
            legacy: LegacySuffixes::Max,
            gateway: true,
            reasoning_details: true,
        },
    ),
];

impl ProviderDescriptor {
    const fn from_builtin(name: &'static str, builtin: Builtin) -> Self {
        Self {
            name: Cow::Borrowed(name),
            builtin: Some(builtin),
        }
    }

    /// The built-in provider named exactly `name` (case-sensitive), if any.
    #[must_use]
    pub fn builtin(name: &str) -> Option<&'static Self> {
        BUILTINS.iter().find(|descriptor| descriptor.name() == name)
    }

    /// Every built-in provider, in [`KNOWN_PROVIDERS`] order.
    #[must_use]
    pub fn builtins() -> &'static [Self] {
        &BUILTINS
    }

    /// A provider served by an embedder's own transport: no protocol, key
    /// variable, probe, cache markers or legacy suffixes.
    #[must_use]
    pub fn custom(name: impl Into<String>) -> Self {
        Self {
            name: Cow::Owned(name.into()),
            builtin: None,
        }
    }

    /// The `provider` value agents name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The wire dialect; `None` for a custom provider.
    #[must_use]
    pub fn protocol(&self) -> Option<ProviderProtocol> {
        self.builtin.as_ref().map(|builtin| builtin.protocol)
    }

    /// The environment variable the API key is read from; `None` for keyless and custom providers.
    #[must_use]
    pub fn key_env(&self) -> Option<&str> {
        self.builtin.as_ref().and_then(|builtin| builtin.key_env)
    }

    /// Whether this is one of the built-in providers.
    #[must_use]
    pub fn is_builtin(&self) -> bool {
        self.builtin.is_some()
    }

    pub(crate) fn auth_header(&self) -> Option<AuthHeader> {
        self.builtin
            .as_ref()
            .and_then(|builtin| builtin.auth_header)
    }

    pub(crate) fn default_base_url(&self) -> Option<&'static str> {
        self.builtin
            .as_ref()
            .and_then(|builtin| builtin.default_base_url)
    }

    pub(crate) fn metadata_route(&self) -> Option<MetadataRoute> {
        self.builtin.as_ref().and_then(|builtin| builtin.probe)
    }

    pub(crate) fn cache_markers(&self) -> CacheMarkers {
        self.builtin
            .as_ref()
            .map_or(CacheMarkers::Automatic, |builtin| builtin.cache)
    }

    pub(crate) fn tool_result_images(&self) -> bool {
        self.builtin
            .as_ref()
            .is_some_and(|builtin| builtin.tool_result_images)
    }

    pub(crate) fn legacy_suffixes(&self) -> LegacySuffixes {
        self.builtin
            .as_ref()
            .map_or(LegacySuffixes::None, |builtin| builtin.legacy)
    }

    pub(crate) fn is_gateway(&self) -> bool {
        self.builtin.as_ref().is_some_and(|builtin| builtin.gateway)
    }

    pub(crate) fn accepts_reasoning_details(&self) -> bool {
        self.builtin
            .as_ref()
            .is_some_and(|builtin| builtin.reasoning_details)
    }
}

/// Env var a provider's API key is resolved from, or `None` for keyless
/// providers (and unknown names). The CLI uses it to redact keys that
/// were never declared under `secrets:`.
#[must_use]
pub fn provider_api_key_env(provider: &str) -> Option<&'static str> {
    ProviderDescriptor::builtin(provider).and_then(ProviderDescriptor::key_env)
}

/// Headers that carry a credential for any provider or gateway, in any case:
/// the PII pass leaves their values alone and redaction covers them.
pub(crate) fn is_credential_header(name: &str) -> bool {
    [
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "api-key",
    ]
    .iter()
    .any(|credential| name.eq_ignore_ascii_case(credential))
}

/// The credentials `headers` carries: each credential header's value, and the
/// token after an authorization scheme such as `Bearer`.
pub(crate) fn header_credentials<'a>(
    headers: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> Vec<&'a str> {
    let mut values = Vec::new();
    for (name, value) in headers {
        if !is_credential_header(name) {
            continue;
        }
        values.push(value.as_str());
        if (name.eq_ignore_ascii_case("authorization")
            || name.eq_ignore_ascii_case("proxy-authorization"))
            && let Some((_, credential)) = value.split_once(|c: char| c.is_ascii_whitespace())
        {
            values.push(credential.trim_ascii());
        }
    }
    values
}
