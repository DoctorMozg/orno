//! Production `LlmTransport` wrapping the `genai` crate. Every `genai::*`
//! import lives in this module tree; the public surface returns only
//! `LlmResponse` / `LlmError`.
//!
//! Each provider key is pinned to one `AdapterKind`, so `model: "gpt-5"`
//! with `provider: anthropic` fails at the API instead of silently routing
//! to `OpenAI` on the model prefix.

mod convert;
mod effort;
#[cfg(test)]
mod effort_tests;
mod options;
mod request;
mod retry;
mod routes;
mod stream;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::time::Duration;

use async_trait::async_trait;
use genai::Client;
use tracing::instrument;

use crate::error::{AgentError, LlmError};
use crate::llm::size::wire_input_bytes;
use crate::llm::{
    DestinationPolicy, KNOWN_PROVIDERS, ProviderProtocol, header_credentials, provider_api_key_env,
};
#[cfg(test)]
use crate::vocab::RetryPolicy;

use super::{LlmRequest, LlmResponse, LlmTransport, PreparedCompletion, StreamObserver};
use convert::{
    anthropic_input_bytes, build_client, build_override_client, check_tool_result_images,
    protocol_of,
};
use effort::{Discovery, EffortResolver};
pub use options::GenAiTransportOptions;
pub(crate) use request::has_legacy_effort_suffix;
use request::{chat_model, send_chat};
#[cfg(test)]
use retry::{jittered_delay_ms, within};
use routes::query_route;

/// `(provider, base_url)` of an overridden endpoint.
type ClientKey = (String, String);

/// Environment lookup injected at transport construction so Ollama host
/// normalization and protected-route secret checks avoid reading `std::env` directly.
type EnvLookup = Box<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Production transport: one pinned `genai` client per provider in use,
/// plus one per `(provider, base_url)` an agent overrides.
pub struct GenAiTransport {
    clients: HashMap<String, Arc<Client>>,
    protected_client: Client,
    /// The secrets map plus the env keys resolved at construction, kept to build
    /// override clients on first use; holds credentials, so `Debug` never prints it.
    secrets: BTreeMap<String, String>,
    /// Scrubs `secrets` from provider error text, which may echo a key or header.
    redactor: crate::events::Redactor,
    options: GenAiTransportOptions,
    overridden: Mutex<HashMap<ClientKey, Arc<Client>>>,
    effort: EffortResolver,
    env_lookup: EnvLookup,
}

impl fmt::Debug for GenAiTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GenAiTransport")
            .field("providers", &self.clients.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl GenAiTransport {
    /// Build the default client for each selected provider, with
    /// [`GenAiTransportOptions::default`].
    ///
    /// `secrets` is the resolved secret map: a provider key present there is
    /// sent as literal auth data. When it is absent, the client falls back to
    /// the provider's environment variable. API-key presence is not checked
    /// here; a request without any key fails with `LlmError::ConfigError`.
    ///
    /// # Errors
    ///
    /// Returns an error if a provider is unknown or its client cannot be configured.
    pub fn from_providers<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
    ) -> Result<Self, LlmError> {
        Self::from_providers_with_options(providers, secrets, GenAiTransportOptions::default())
    }

    /// Build the default client for each selected provider under the
    /// embedder's `options`. Without the env-key fallback a provider whose key
    /// is missing from `secrets` still builds, since its agents may all use a
    /// `base_url`; its default-endpoint requests then fail with `ConfigError`.
    ///
    /// # Errors
    ///
    /// Returns an error if a provider is unknown or its client cannot be configured.
    pub fn from_providers_with_options<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
        options: GenAiTransportOptions,
    ) -> Result<Self, LlmError> {
        Self::from_providers_with_env(providers, secrets, options, |name| std::env::var(name).ok())
    }

    /// [`Self::from_providers_with_options`] with `lookup` as the environment,
    /// so the keys the fallback would send can join the redactor.
    fn from_providers_with_env<'a>(
        providers: impl IntoIterator<Item = &'a str>,
        secrets: &BTreeMap<String, String>,
        options: GenAiTransportOptions,
        lookup: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Result<Self, LlmError> {
        let mut names: Vec<&str> = Vec::new();
        for provider in providers {
            if !names.contains(&provider) {
                names.push(provider);
            }
        }
        // Env keys are read once here so the key a client sends is always one the redactor holds.
        let mut keys = secrets.clone();
        if options.env_key_fallback {
            let mut env_keys = 0_usize;
            for provider in &names {
                let Some(env) = provider_api_key_env(provider) else {
                    continue;
                };
                if keys.contains_key(env) {
                    continue;
                }
                if let Some(value) = lookup(env).filter(|value| !value.is_empty()) {
                    keys.insert(env.to_owned(), value);
                    env_keys += 1;
                }
            }
            tracing::debug!(
                env_keys,
                "resolved provider keys from the environment for clients and redaction"
            );
        } else {
            tracing::debug!("LLM provider keys come from the secrets map only");
        }
        let mut clients: HashMap<String, Arc<Client>> = HashMap::new();
        for provider in names {
            let ollama_host = if protocol_of(provider) == Some(ProviderProtocol::Ollama) {
                lookup("OLLAMA_HOST")
            } else {
                None
            };
            let client = build_client(
                provider,
                &keys,
                options.env_key_fallback,
                ollama_host.as_deref(),
            )?;
            clients.insert(provider.to_owned(), Arc::new(client));
        }
        let redactor = crate::events::Redactor::new(&keys);
        Ok(Self {
            clients,
            protected_client: routes::redirect_free_client()?,
            secrets: keys,
            redactor,
            options,
            overridden: Mutex::new(HashMap::new()),
            effort: EffortResolver::new()?,
            env_lookup: Box::new(lookup),
        })
    }

    /// The client that serves `req`: the provider's default one, or the one
    /// for the agent's `base_url`, built on first use.
    fn client_for(&self, req: &LlmRequest) -> Result<Arc<Client>, LlmError> {
        let base_url = req.endpoint.as_deref().and_then(|e| e.base_url.as_deref());
        let Some(base_url) = base_url else {
            self.require_mapped_key(&req.provider)?;
            return self
                .clients
                .get(&*req.provider)
                .cloned()
                .ok_or_else(|| unregistered_provider(&req.provider));
        };
        // Only a registered provider had its env key resolved and handed to the redactor.
        if !self.clients.contains_key(&*req.provider) {
            return Err(unregistered_provider(&req.provider));
        }
        let mut cache = self
            .overridden
            .lock()
            .map_err(|_| LlmError::ConfigError("endpoint client cache lock poisoned".into()))?;
        let key = (req.provider.to_string(), base_url.to_string());
        if let Some(client) = cache.get(&key) {
            return Ok(Arc::clone(client));
        }
        let client = Arc::new(build_override_client(
            &req.provider,
            base_url,
            &self.secrets,
        )?);
        tracing::debug!(
            llm.provider = %req.provider,
            "built client for overridden endpoint",
        );
        cache.insert(key, Arc::clone(&client));
        Ok(client)
    }

    /// Without the env fallback, a keyed provider's default endpoint can only
    /// use a key from the secrets map, so a missing one fails before any request.
    fn require_mapped_key(&self, provider: &str) -> Result<(), LlmError> {
        if self.options.env_key_fallback {
            return Ok(());
        }
        match provider_api_key_env(provider) {
            Some(env) if !self.secrets.contains_key(env) => {
                tracing::debug!(llm.provider = %provider, "provider key missing from the secrets map");
                Err(LlmError::ConfigError(format!(
                    "no API key for provider `{provider}`: `{env}` is not in the secrets map, \
                     and this transport does not read keys from the environment"
                )))
            },
            _ => Ok(()),
        }
    }

    /// The redactor for `req`'s errors: the transport's own, plus the credentials
    /// its endpoint headers carry, which a gateway may echo back. `None` keeps the own one.
    fn request_redactor(&self, req: &LlmRequest) -> Option<crate::events::Redactor> {
        let endpoint = req.endpoint.as_deref()?;
        let credentials = header_credentials(&endpoint.headers);
        if credentials.is_empty() {
            return None;
        }
        let mut secrets = self.secrets.clone();
        for (index, credential) in credentials.into_iter().enumerate() {
            secrets.insert(format!(" endpoint header {index}"), credential.to_owned());
        }
        Some(crate::events::Redactor::new(&secrets))
    }
}

fn unregistered_provider(provider: &str) -> LlmError {
    tracing::debug!(llm.provider = %provider, "provider not registered at transport construction");
    LlmError::ConfigError(format!(
        "provider `{provider}` was not registered at transport construction — known: {}",
        KNOWN_PROVIDERS.join(", "),
    ))
}

#[async_trait]
impl LlmTransport for GenAiTransport {
    #[instrument(
        skip(self, req),
        fields(
            llm.provider = %req.provider,
            llm.model = %req.model,
        ),
    )]
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        check_tool_result_images(&req)?;
        let client = self.client_for(&req)?;
        let target = query_route(&client, &req).await?;
        let options = self.chat_options(&client, &req, None).await;
        let redactor = self.request_redactor(&req);
        let redactor = redactor.as_ref().unwrap_or(&self.redactor);
        send_chat(&client, req, options, target, redactor).await
    }

    // Privacy-protected calls go through `prepare_protected` and never stream.
    #[instrument(
        skip(self, req, observer),
        fields(
            llm.provider = %req.provider,
            llm.model = %req.model,
        ),
    )]
    async fn stream(
        &self,
        req: LlmRequest,
        observer: &dyn StreamObserver,
    ) -> Result<LlmResponse, LlmError> {
        check_tool_result_images(&req)?;
        let client = self.client_for(&req)?;
        let options = self.chat_options(&client, &req, None).await;
        let redactor = self.request_redactor(&req);
        let redactor = redactor.as_ref().unwrap_or(&self.redactor);
        stream::exec_chat_stream_with_retry(&client, &req, options, observer, redactor).await
    }

    async fn prepare_protected(
        &self,
        req: LlmRequest,
        policy: &DestinationPolicy,
    ) -> Result<PreparedCompletion<'_>, AgentError> {
        check_tool_result_images(&req)?;
        let prepared = self.prepare_routes(&req, policy).await?;
        // Effort discovery runs now, through the checked probe route, so a later
        // `resolve_effort` reads the cache instead of probing on its own.
        let options = self
            .chat_options(&self.protected_client, &req, Some(&prepared))
            .await;
        let redactor = self.request_redactor(&req);
        Ok(Box::pin(async move {
            let redactor = redactor.as_ref().unwrap_or(&self.redactor);
            send_chat(
                &self.protected_client,
                req,
                options,
                Some(prepared.completion),
                redactor,
            )
            .await
        }))
    }

    async fn resolve_effort(
        &self,
        req: &LlmRequest,
        policy: &DestinationPolicy,
    ) -> Option<super::EffortResolution> {
        req.effort?;
        // A protected call's discovery already ran in `prepare_protected`; an
        // unprepared probe here could reach a destination privacy never checked.
        let client = if policy.allows_unprepared_probe() {
            self.client_for(req).ok()
        } else {
            None
        };
        self.effort
            .resolve(req, async {
                match &client {
                    Some(client) => self.effort.discover(client, req).await,
                    None => Discovery::Unknown,
                }
            })
            .await
    }

    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        if protocol_of(&req.provider) == Some(ProviderProtocol::Anthropic) {
            anthropic_input_bytes(req)
        } else {
            wire_input_bytes(req)
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cache_usage_tests;

#[cfg(test)]
mod prompt_cache_tests;

#[cfg(test)]
mod env_key_fallback_option_tests;

#[cfg(test)]
mod reasoning_tests;

#[cfg(test)]
pub(super) mod test_support;

#[cfg(test)]
mod retry_tests;

#[cfg(test)]
mod route_query_tests;

#[cfg(test)]
mod effort_probe_cache_tests;

#[cfg(test)]
mod complete_status_tests;

#[cfg(test)]
mod history_wire_tests;

#[cfg(test)]
mod protocol_estimate_tests;
