use genai::adapter::AdapterKind;
use genai::resolver::AuthData;
use genai::{Client, Headers, ServiceTarget, WebConfig};
use reqwest::Url;
use serde_json::json;

use crate::error::{AgentError, LlmError};
use crate::events::Redactor;
use crate::llm::{
    DestinationPolicy, LlmRequest, check_url_shape, header_credentials, malformed_destination,
    provider_api_key_env,
};
use crate::middleware::privacy::Payload;

use super::convert::{map_genai_error, request_headers};
use super::effort::MetadataProbe;
use super::{GenAiTransport, chat_model};

/// `anthropic-version` for completions; 2026-10-21 rejects `temperature`, `top_p` and `top_k`.
pub(super) const ANTHROPIC_API_VERSION: &str = "2023-06-01";

pub(super) struct PreparedRoutes {
    pub(super) completion: ServiceTarget,
    pub(super) probe: Option<MetadataProbe>,
}

pub(super) fn redirect_free_client() -> Result<Client, LlmError> {
    let builder = WebConfig::default().apply_to_builder(reqwest::Client::builder());
    let http = builder
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| {
            LlmError::ConfigError("could not build private provider HTTP client".into())
        })?;
    Client::builder()
        .with_reqwest(http)
        .build()
        .map_err(|_| LlmError::ConfigError("could not build private provider client".into()))
}

impl GenAiTransport {
    pub(super) async fn prepare_routes(
        &self,
        req: &LlmRequest,
        policy: &DestinationPolicy,
    ) -> Result<PreparedRoutes, AgentError> {
        // A malformed `base_url` is refused before a client is built for it.
        if let Some(declared) = req.endpoint.as_ref().and_then(|e| e.base_url.as_deref()) {
            check_url_shape(&Url::parse(declared).map_err(|_| malformed_destination())?)?;
        }
        let client = self.client_for(req)?;
        let (model, _) = chat_model(req);
        let mut target = client
            .resolve_service_target(model)
            .await
            .map_err(|_| malformed_destination())?;
        let key = if target.model.adapter_kind == AdapterKind::Ollama {
            Ok(String::new())
        } else {
            target.auth.single_key_value()
        };
        // Read even with `env_key_fallback` off: these keys only feed the destination
        // check below, so a URL cannot carry one; they never authenticate a request.
        let environment_keys = self
            .clients
            .keys()
            .filter_map(|provider| provider_api_key_env(provider))
            .filter(|env| !self.secrets.contains_key(*env))
            .filter_map(|env| std::env::var(env).ok())
            .collect::<Vec<_>>();
        let secrets = destination_secrets(
            req,
            self.secrets
                .values()
                .chain(&environment_keys)
                .map(String::as_str),
            key.as_deref().ok(),
        );
        let completion = check_completion_destination(req, &target, policy, &secrets)?;

        // Materialize the same key for both sends, even when `env_key_fallback` took it from the environment.
        if let Ok(key) = &key
            && target.model.adapter_kind != AdapterKind::Ollama
        {
            target.auth = AuthData::from_single(key.clone());
        }
        let probe = self
            .effort
            .plan_probe(req, &target)
            .map_err(|()| malformed_destination())?;
        if let Some(probe) = &probe {
            policy.check_url(&probe.url, Some(&secrets))?;
        }

        let key =
            key.map_err(|resolver_error| resolver_failure(req, model, &target, resolver_error))?;
        let headers = completion_headers(req, target.model.adapter_kind, &key)
            .ok_or_else(malformed_destination)?;
        // GenAI replaces both adapter-generated fields with these values.
        // Its private dispatcher still builds the body and decodes the reply.
        target.auth = AuthData::RequestOverride {
            url: completion.into(),
            headers,
        };
        Ok(PreparedRoutes {
            completion: target,
            probe,
        })
    }
}

/// The target for a `base_url` with a query on an adapter that concatenates its
/// route onto the base, which would mangle the query; `None` when genai's own
/// URL is right. The override carries the full URL and the full header set.
pub(super) async fn query_route(
    client: &Client,
    req: &LlmRequest,
) -> Result<Option<ServiceTarget>, LlmError> {
    let has_query = req
        .endpoint
        .as_ref()
        .and_then(|endpoint| endpoint.base_url.as_deref())
        .is_some_and(|base_url| base_url.contains('?'));
    if !has_query {
        return Ok(None);
    }
    let (model, _) = chat_model(req);
    let mut target = client
        .resolve_service_target(model)
        .await
        .map_err(|err| map_genai_error(&req.provider, model, err))?;
    let adapter = target.model.adapter_kind;
    // The OpenAI adapter joins its route and keeps the query itself.
    if adapter == AdapterKind::OpenAI {
        return Ok(None);
    }
    let unroutable = || LlmError::ConfigError("agent `base_url` cannot be routed".into());
    let base = Url::parse(target.endpoint.base_url()).map_err(|_| unroutable())?;
    let url = completion_url(adapter, &base).ok_or_else(unroutable)?;
    let key = if adapter == AdapterKind::Ollama {
        String::new()
    } else {
        target
            .auth
            .single_key_value()
            .map_err(|resolver_error| resolver_failure(req, model, &target, resolver_error))?
    };
    let headers = completion_headers(req, adapter, &key).ok_or_else(unroutable)?;
    tracing::debug!(llm.provider = %req.provider, "completion route keeps the base_url query");
    target.auth = AuthData::RequestOverride {
        url: url.into(),
        headers,
    };
    Ok(Some(target))
}

fn resolver_failure(
    req: &LlmRequest,
    model: &str,
    target: &ServiceTarget,
    resolver_error: genai::resolver::Error,
) -> LlmError {
    map_genai_error(
        &req.provider,
        model,
        genai::Error::Resolver {
            model_iden: target.model.clone(),
            resolver_error,
        },
    )
}

fn check_completion_destination(
    req: &LlmRequest,
    target: &ServiceTarget,
    policy: &DestinationPolicy,
    secrets: &Redactor,
) -> Result<Url, AgentError> {
    let base = target.endpoint.base_url();
    let base_url = Url::parse(base).map_err(|_| malformed_destination())?;
    if let Some(endpoint) = &req.endpoint {
        if let Some(declared) = &endpoint.base_url {
            policy.check(
                Payload::Json(&mut json!({"base_url": declared})),
                Some(secrets),
            )?;
        }
        for (name, value) in &endpoint.headers {
            if name.eq_ignore_ascii_case("host") {
                policy.check(Payload::Text(&mut value.clone()), Some(secrets))?;
            }
        }
    }
    policy.check(Payload::Json(&mut json!({"base_url": base})), Some(secrets))?;
    policy.check_url(&base_url, Some(secrets))?;
    let completion =
        completion_url(target.model.adapter_kind, &base_url).ok_or_else(malformed_destination)?;
    policy.check_url(&completion, Some(secrets))?;
    Ok(completion)
}

/// The completion route joined onto `base`, keeping its query.
fn completion_url(adapter: AdapterKind, base: &Url) -> Option<Url> {
    let route = match adapter {
        AdapterKind::OpenAI => "chat/completions",
        AdapterKind::Anthropic => "messages",
        AdapterKind::Ollama => "api/chat",
        _ => return None,
    };
    let mut url = base.join(route).ok()?;
    url.set_query(base.query());
    Some(url)
}

fn completion_headers(req: &LlmRequest, adapter: AdapterKind, key: &str) -> Option<Headers> {
    // RequestOverride owns the complete header set. Match the locked adapters'
    // defaults and use their own case-sensitive overlay after auth normalization.
    let mut headers = match adapter {
        AdapterKind::OpenAI => Headers::from(("Authorization", format!("Bearer {key}"))),
        AdapterKind::Anthropic => Headers::from([
            ("x-api-key", key),
            ("anthropic-version", ANTHROPIC_API_VERSION),
        ]),
        AdapterKind::Ollama => Headers::default(),
        _ => return None,
    };
    if let Some(endpoint) = &req.endpoint {
        headers.merge(request_headers(&req.provider, &endpoint.headers));
    }
    Some(headers)
}

fn destination_secrets<'a>(
    req: &'a LlmRequest,
    secrets: impl Iterator<Item = &'a str>,
    key: Option<&'a str>,
) -> Redactor {
    let mut values: Vec<&str> = secrets.collect();
    values.extend(key);
    if let Some(endpoint) = &req.endpoint {
        values.extend(header_credentials(&endpoint.headers));
    }
    let values = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| (index.to_string(), value.to_owned()))
        .collect();
    Redactor::new(&values)
}
