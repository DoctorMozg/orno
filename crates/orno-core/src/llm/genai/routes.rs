use genai::adapter::AdapterKind;
use genai::resolver::AuthData;
use genai::{Client, Headers, ServiceTarget, WebConfig};
use reqwest::Url;
use serde_json::json;

use crate::error::{AgentError, LlmError};
use crate::events::Redactor;
use crate::llm::{LlmRequest, is_provider_auth_header};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, BlockReason, Boundary, Decision, Disposition, Payload};

use super::convert::{map_genai_error, provider_api_key_env, request_headers};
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
        middleware: &ResolvedMiddleware,
    ) -> Result<PreparedRoutes, AgentError> {
        let client = self.client_for(req)?;
        let (model, _) = chat_model(req);
        let mut target = client
            .resolve_service_target(model)
            .await
            .map_err(|_| unresolved_destination())?;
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
        let completion = check_completion_destination(req, &target, middleware, &secrets)?;

        // Materialize the same key for both sends, even when `env_key_fallback` took it from the environment.
        if let Ok(key) = &key
            && target.model.adapter_kind != AdapterKind::Ollama
        {
            target.auth = AuthData::from_single(key.clone());
        }
        let probe = self
            .effort
            .plan_probe(req, &target)
            .map_err(|()| unresolved_destination())?;
        if let Some(probe) = &probe {
            check_url(&probe.url, middleware, &secrets)?;
        }

        let key = key.map_err(|resolver_error| {
            map_genai_error(
                &req.provider,
                model,
                genai::Error::Resolver {
                    model_iden: target.model.clone(),
                    resolver_error,
                },
            )
        })?;
        let headers = completion_headers(req, target.model.adapter_kind, &key)?;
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

fn check_completion_destination(
    req: &LlmRequest,
    target: &ServiceTarget,
    middleware: &ResolvedMiddleware,
    secrets: &Redactor,
) -> Result<Url, AgentError> {
    let base = target.endpoint.base_url();
    let base_url = Url::parse(base).map_err(|_| unresolved_destination())?;
    if let Some(endpoint) = &req.endpoint {
        if let Some(declared) = &endpoint.base_url {
            check(
                Payload::Json(&mut json!({"base_url": declared})),
                middleware,
                secrets,
            )?;
        }
        for (name, value) in &endpoint.headers {
            if name.eq_ignore_ascii_case("host") {
                check(Payload::Text(&mut value.clone()), middleware, secrets)?;
            }
        }
    }
    check(
        Payload::Json(&mut json!({"base_url": base})),
        middleware,
        secrets,
    )?;
    check_url(&base_url, middleware, secrets)?;
    let completion = completion_url(target, &base_url)?;
    check_url(&completion, middleware, secrets)?;
    Ok(completion)
}

fn completion_url(target: &ServiceTarget, base: &Url) -> Result<Url, AgentError> {
    match target.model.adapter_kind {
        AdapterKind::OpenAI => {
            let mut url = base
                .join("chat/completions")
                .map_err(|_| unresolved_destination())?;
            url.set_query(base.query());
            Ok(url)
        },
        AdapterKind::Anthropic | AdapterKind::Ollama => {
            let suffix = if target.model.adapter_kind == AdapterKind::Anthropic {
                "messages"
            } else {
                "api/chat"
            };
            Url::parse(&format!("{}{suffix}", target.endpoint.base_url()))
                .map_err(|_| unresolved_destination())
        },
        _ => Err(unresolved_destination()),
    }
}

fn completion_headers(
    req: &LlmRequest,
    adapter: AdapterKind,
    key: &str,
) -> Result<Headers, AgentError> {
    // RequestOverride owns the complete header set. Match the locked adapters'
    // defaults and use their own case-sensitive overlay after auth normalization.
    let mut headers = match adapter {
        AdapterKind::OpenAI => Headers::from(("Authorization", format!("Bearer {key}"))),
        AdapterKind::Anthropic => Headers::from([
            ("x-api-key", key),
            ("anthropic-version", ANTHROPIC_API_VERSION),
        ]),
        AdapterKind::Ollama => Headers::default(),
        _ => return Err(unresolved_destination()),
    };
    if let Some(endpoint) = &req.endpoint {
        headers.merge(request_headers(&req.provider, &endpoint.headers));
    }
    Ok(headers)
}

fn destination_secrets<'a>(
    req: &LlmRequest,
    secrets: impl Iterator<Item = &'a str>,
    key: Option<&'a str>,
) -> Redactor {
    let mut values: Vec<&str> = secrets.collect();
    values.extend(key);
    if let Some(endpoint) = &req.endpoint {
        for (name, value) in &endpoint.headers {
            if is_provider_auth_header(&req.provider, name) {
                values.push(value);
                if (name.eq_ignore_ascii_case("authorization")
                    || name.eq_ignore_ascii_case("proxy-authorization"))
                    && let Some((_, credential)) =
                        value.split_once(|c: char| c.is_ascii_whitespace())
                {
                    values.push(credential.trim_ascii());
                }
            }
        }
    }
    let values = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| (index.to_string(), value.to_owned()))
        .collect();
    Redactor::new(&values)
}

fn check_url(
    url: &Url,
    middleware: &ResolvedMiddleware,
    secrets: &Redactor,
) -> Result<(), AgentError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(unresolved_destination());
    }
    let host = url.host_str().ok_or_else(unresolved_destination)?;
    check(Payload::Text(&mut url.to_string()), middleware, secrets)?;
    check(Payload::Text(&mut host.to_owned()), middleware, secrets)
}

fn check(
    payload: Payload<'_>,
    middleware: &ResolvedMiddleware,
    secrets: &Redactor,
) -> Result<(), AgentError> {
    let decision = privacy::apply(payload, Boundary::Identity, middleware, Some(secrets));
    if let Disposition::Blocked(reason) = decision.disposition {
        tracing::warn!(privacy.reason = ?reason, privacy.rules = ?decision.rules, "privacy policy blocked provider destination");
        return Err(AgentError::PrivacyBlocked { decision });
    }
    Ok(())
}

fn unresolved_destination() -> AgentError {
    tracing::warn!("provider destination could not be safely prepared");
    AgentError::PrivacyBlocked {
        decision: Decision {
            disposition: Disposition::Blocked(BlockReason::Malformed),
            rules: Vec::new(),
        },
    }
}
