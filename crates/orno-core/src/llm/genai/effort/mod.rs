//! Reasoning-effort capability caching and resolution for `GenAiTransport`.

mod capabilities;
mod documented;
mod metadata;
mod probe;

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use genai::chat::ChatOptions;
use genai::{Client, ServiceTarget};
use tokio::sync::OnceCell;

use crate::error::LlmError;
use crate::llm::{EffortResolution, EndpointOverride, LlmRequest};

pub(super) use capabilities::Capabilities;
use documented::documented;
use probe::METADATA_TIMEOUT;
pub(super) use probe::MetadataProbe;

const ISSUE_URL: &str = "https://github.com/DoctorMozg/orno/issues/new";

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

/// What one discovery attempt established about a model's effort controls.
pub(super) enum Discovery {
    /// The endpoint advertised these capabilities.
    Found(Capabilities),
    /// A definitive answer without usable capabilities: the documented ones apply from now on.
    Miss,
    /// Nothing established this time (no probe allowed, or a transient failure);
    /// the documented capabilities apply to this call only and the next one probes again.
    Unknown,
}

pub(super) struct EffortResolver {
    cache: Mutex<HashMap<CacheKey, CachedCapabilities>>,
    /// Every probe goes through this client: bounded in time and never following a
    /// redirect, so a checked probe cannot be moved to an unchecked host.
    http: reqwest::Client,
}

impl EffortResolver {
    pub(super) fn new() -> Result<Self, LlmError> {
        let http = reqwest::Client::builder()
            .timeout(METADATA_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| LlmError::ConfigError("could not build metadata probe client".into()))?;
        Ok(Self {
            cache: Mutex::new(HashMap::new()),
            http,
        })
    }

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

    /// Discover capabilities through `client`'s endpoint, for a call nobody prepared.
    pub(super) async fn discover(&self, client: &Client, req: &LlmRequest) -> Discovery {
        if !MetadataProbe::supported(req) {
            return Discovery::Miss;
        }
        let Ok(target) = client.resolve_service_target(req.model.as_ref()).await else {
            return Discovery::Unknown;
        };
        match MetadataProbe::plan(req, &target) {
            Ok(Some(probe)) => self.probe(&probe, req).await,
            Ok(None) => Discovery::Miss,
            Err(()) => Discovery::Unknown,
        }
    }

    /// Run a planned probe.
    pub(super) async fn probe(&self, probe: &MetadataProbe, req: &LlmRequest) -> Discovery {
        probe.discover(&self.http, req).await
    }

    /// Capabilities for `req`'s model. Discovery runs once per cache key, and
    /// concurrent callers share it; only a definitive outcome is cached.
    async fn capabilities(
        &self,
        req: &LlmRequest,
        discover: impl Future<Output = Discovery>,
    ) -> Option<Capabilities> {
        let cell = self
            .cache
            .lock()
            .expect("effort capability cache lock poisoned")
            .entry(cache_key(req))
            .or_default()
            .clone();
        let cached = cell
            .get_or_try_init(|| async {
                match discover.await {
                    Discovery::Found(capabilities) => Ok(Some(capabilities)),
                    Discovery::Miss => Ok(documented(&req.provider, &req.model)),
                    Discovery::Unknown => Err(()),
                }
            })
            .await;
        if let Ok(capabilities) = cached {
            return capabilities.clone();
        }
        tracing::debug!(
            llm.provider = %req.provider,
            "effort capabilities unknown for now; using the documented ones for this call",
        );
        documented(&req.provider, &req.model)
    }

    /// The effort `req` asks for and the provider keyword [`Self::apply`] sends
    /// for it, sharing the capability cache; `None` without a requested effort.
    pub(super) async fn resolve(
        &self,
        req: &LlmRequest,
        discover: impl Future<Output = Discovery>,
    ) -> Option<EffortResolution> {
        let requested = req.effort?;
        let level = self
            .capabilities(req, discover)
            .await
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
        discover: impl Future<Output = Discovery>,
    ) -> ChatOptions {
        let Some(requested) = req.effort else {
            return options;
        };
        if let Some(capabilities) = self.capabilities(req, discover).await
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

#[cfg(test)]
mod documented_tests;
