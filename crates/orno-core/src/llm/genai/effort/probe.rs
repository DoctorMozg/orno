//! HTTP metadata probing for model reasoning-effort capabilities.

use std::time::Duration;

use genai::ServiceTarget;
use genai::resolver::AuthData;
use reqwest::{RequestBuilder, Url};
use serde_json::{Value, json};

use crate::llm::providers::{AuthHeader, MetadataRoute};
use crate::llm::{LlmRequest, ProviderDescriptor, ProviderProtocol};

use super::super::convert::is_transient_status;
use super::Discovery;
use super::metadata::{anthropic_metadata, ollama_metadata, router_metadata};

pub(super) const METADATA_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;
/// `anthropic-version` for the models probe, which reads the capability fields this version returns.
const ANTHROPIC_MODELS_API_VERSION: &str = "2026-10-21";

pub(in crate::llm::genai) struct MetadataProbe {
    pub(in crate::llm::genai) url: Url,
    route: MetadataRoute,
    model: String,
    auth: AuthData,
}

impl MetadataProbe {
    fn route(req: &LlmRequest) -> Option<MetadataRoute> {
        ProviderDescriptor::builtin(&req.provider).and_then(ProviderDescriptor::metadata_route)
    }

    pub(super) fn supported(req: &LlmRequest) -> bool {
        Self::route(req).is_some()
    }

    pub(super) fn plan(req: &LlmRequest, target: &ServiceTarget) -> Result<Option<Self>, ()> {
        let Some(route) = Self::route(req).filter(|_| req.effort.is_some()) else {
            return Ok(None);
        };
        let (_, model) = target.model.model_name.namespace_and_name();
        let base = Url::parse(target.endpoint.base_url()).map_err(|_| ())?;
        let mut url = match route {
            MetadataRoute::Model => {
                let mut url = base.join("models/").map_err(|_| ())?;
                url.path_segments_mut()?.pop_if_empty().push(model);
                url
            },
            MetadataRoute::Catalog => base.join("models").map_err(|_| ())?,
            MetadataRoute::Show => base.join("api/show").map_err(|_| ())?,
        };
        // A gateway can need its query (an API version, a tenant) on every route.
        url.set_query(base.query());
        Ok(Some(Self {
            url,
            route,
            model: model.to_owned(),
            auth: target.auth.clone(),
        }))
    }

    pub(super) async fn discover(&self, http: &reqwest::Client, req: &LlmRequest) -> Discovery {
        let request = match self.route {
            MetadataRoute::Show => http
                .post(self.url.clone())
                .json(&json!({"model": self.model})),
            MetadataRoute::Model | MetadataRoute::Catalog => http.get(self.url.clone()),
        };
        let response = match metadata_auth(request, &self.auth, req).send().await {
            Ok(response) => response,
            Err(err) if err.is_builder() => return Discovery::Miss,
            Err(_) => {
                tracing::event!(
                    target: "orno_core::llm::genai::effort",
                    tracing::Level::DEBUG,
                    llm.provider = %req.provider,
                    "metadata probe failed to connect"
                );
                return Discovery::Unknown;
            },
        };
        let status = response.status().as_u16();
        if !response.status().is_success() {
            tracing::event!(
                target: "orno_core::llm::genai::effort",
                tracing::Level::DEBUG,
                llm.provider = %req.provider,
                http.status_code = status,
                "metadata probe refused"
            );
            return if is_transient_status(status) {
                Discovery::Unknown
            } else {
                Discovery::Miss
            };
        }
        let Some(bytes) = read_bounded(response).await else {
            return Discovery::Unknown;
        };
        let Ok(bytes) = bytes else {
            tracing::event!(
                target: "orno_core::llm::genai::effort",
                tracing::Level::DEBUG,
                llm.provider = %req.provider,
                "metadata probe answer is too large"
            );
            return Discovery::Miss;
        };
        let Ok(data) = serde_json::from_slice::<Value>(&bytes) else {
            return Discovery::Miss;
        };
        let capabilities = match self.route {
            MetadataRoute::Model => anthropic_metadata(&data, &self.model),
            MetadataRoute::Catalog => router_metadata(&data, &self.model),
            MetadataRoute::Show => ollama_metadata(&data),
        };
        capabilities.map_or(Discovery::Miss, Discovery::Found)
    }
}

/// The body up to [`MAX_METADATA_BYTES`]: `None` when reading it failed,
/// `Some(Err(()))` when it is larger. Providers may return a catalog, and a
/// custom gateway may omit Content-Length.
async fn read_bounded(mut response: reqwest::Response) -> Option<Result<Vec<u8>, ()>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if bytes.len() + chunk.len() > MAX_METADATA_BYTES {
            return Some(Err(()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Some(Ok(bytes))
}

fn metadata_auth(mut request: RequestBuilder, auth: &AuthData, req: &LlmRequest) -> RequestBuilder {
    let headers = req.endpoint.as_ref().map(|endpoint| &endpoint.headers);
    let descriptor = ProviderDescriptor::builtin(&req.provider);
    let auth_header = descriptor.and_then(ProviderDescriptor::auth_header);
    if let Some(auth_header) = auth_header
        && !headers.is_some_and(|headers| {
            headers
                .keys()
                .any(|key| key.eq_ignore_ascii_case(auth_header.name()))
        })
        && let Ok(key) = auth.single_key_value()
        && !key.is_empty()
    {
        request = match auth_header {
            AuthHeader::Bearer => request.bearer_auth(key),
            AuthHeader::ApiKey => request.header(auth_header.name(), key),
        };
    }
    if descriptor.and_then(ProviderDescriptor::protocol) == Some(ProviderProtocol::Anthropic)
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
