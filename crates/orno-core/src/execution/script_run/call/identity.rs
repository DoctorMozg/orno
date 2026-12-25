//! Call admission, metadata scrubbing, and deterministic request hashing.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};

use crate::events::redactor::RedactionSnapshot;
use crate::events::{CallMetadata, NodeFailure};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::script::{HostCall, HostKind};
use crate::util::{canonical_json, mcp_tool_parts};

use super::{AdmittedInput, CallAdmission, CallEnv};

impl CallEnv {
    pub(in crate::execution::script_run) fn admission(
        &self,
        call: &HostCall,
        requested: &str,
        recorded_refusal: bool,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> CallAdmission {
        let policy = self.policy(call);
        let identity_blocked =
            recorded_refusal || Self::identity_blocked_in_view(call, requested, &policy, secrets);
        let node_id = if identity_blocked {
            call.identity_refusal_id()
        } else {
            requested.to_owned()
        };
        CallAdmission {
            policy,
            node_id,
            identity_blocked,
        }
    }

    pub(in crate::execution::script_run) fn identity_blocked(
        &self,
        call: &HostCall,
        requested: &str,
        policy: &ResolvedMiddleware,
    ) -> bool {
        if self.redactor.is_noop() {
            return Self::identity_blocked_in_view(call, requested, policy, None);
        }
        self.redactor.with_snapshot(|secrets| {
            Self::identity_blocked_in_view(call, requested, policy, Some(secrets))
        })
    }

    pub(in crate::execution::script_run) fn identity_blocked_in_view(
        call: &HostCall,
        requested: &str,
        policy: &ResolvedMiddleware,
        secrets: Option<&RedactionSnapshot<'_>>,
    ) -> bool {
        let blocked = |value: &str| {
            if secrets.is_some_and(|secrets| {
                !secrets.protect_json(&mut Value::String(value.to_owned()), Boundary::Identity)
            }) {
                return true;
            }
            if policy.pii.is_none() {
                return false;
            }
            let decision = privacy::apply(
                Payload::Text(&mut value.to_owned()),
                Boundary::Identity,
                policy,
                None,
            );
            matches!(decision.disposition, Disposition::Blocked(_))
        };
        [call.name.as_str(), requested].into_iter().any(blocked)
            || (call.kind == HostKind::Custom && blocked(&call.node_kind(false)))
    }

    pub(in crate::execution::script_run) fn policy(&self, call: &HostCall) -> ResolvedMiddleware {
        if call.kind == HostKind::Agent
            && let Some(policy) = self.spec.resolved_middleware(&call.name)
        {
            return policy;
        }
        self.spec.default_middleware()
    }

    pub(in crate::execution::script_run) fn scrub_metadata(
        &self,
        metadata: &CallMetadata,
        policy: &ResolvedMiddleware,
    ) -> CallMetadata {
        if policy.pii.is_none() {
            let redact = |text: &str| self.redactor.redact_capped(text, self.max_output_bytes);
            return CallMetadata {
                phase: metadata.phase.as_deref().map(redact),
                label: metadata.label.as_deref().map(redact),
            };
        }
        let mut value = json!(metadata);
        if !self
            .redactor
            .protect_json(&mut value, policy, Boundary::Content)
        {
            return CallMetadata::default();
        }
        let bounded = |key: &str| {
            value[key]
                .as_str()
                .map(|value| value[..value.floor_char_boundary(self.max_output_bytes)].to_string())
        };
        CallMetadata {
            phase: bounded("phase"),
            label: bounded("label"),
        }
    }

    /// Hash of what the script asked for and of the declared config it asks
    /// under. With the node id it identifies a call across runs.
    pub(in crate::execution::script_run) fn request_hash(
        &self,
        call: &HostCall,
        prepared_input: Option<&Result<AdmittedInput, NodeFailure>>,
    ) -> String {
        if call.kind == HostKind::Custom {
            // The custom domain and kind name keep embedder payloads out of built-in normalization.
            let mut payload = call.payload.clone();
            payload.sort_all_objects();
            let mut hasher = blake3::Hasher::new_derive_key("orno Rust custom request v1");
            serde_json::to_writer(&mut hasher, &(&call.name, payload, call.custom_timeout()))
                .expect("JSON request serialization is infallible");
            return hasher.finalize().to_hex().to_string();
        }
        // A worktree call is bound to the repository, not to a budget the
        // user may raise to resume a run that ran out of worktrees.
        let config = match call.kind {
            HostKind::Agent => self.agent_request_config(&call.name),
            HostKind::Cmd => self.plan_value["commands"][&call.name].clone(),
            HostKind::Worktree => self.plan_value["git"]["repo"].clone(),
            // What may move, where, and under which check.
            HostKind::Merge => json!([
                self.plan_value["git"]["repo"],
                self.plan_value["git"]["merge_into"],
                call.payload["verify"]
                    .as_str()
                    .map(|name| &self.plan_value["commands"][name]),
            ]),
            HostKind::Custom => unreachable!("custom requests have their own tape key"),
        };
        let mut payload = portable_payload(&call.payload);
        agent_payload_identity(&mut payload, call, prepared_input);
        let request = json!([call.kind.as_str(), call.name, payload, config]);
        blake3::hash(canonical_json(&request).as_bytes())
            .to_hex()
            .to_string()
    }

    pub(in crate::execution::script_run) fn identity_refusal_hash(
        &self,
        call: &HostCall,
    ) -> String {
        // A refusal must never match an older recording of a live dispatch.
        blake3::Hasher::new_derive_key("orno host identity refusal v1")
            .update(self.request_hash(call, None).as_bytes())
            .finalize()
            .to_hex()
            .to_string()
    }

    fn agent_request_config(&self, root: &str) -> Value {
        let plan = &self.plan_value;
        let root_config = &plan["agents"][root];
        let mut dependencies = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut pending = vec![root];
        while let Some(name) = pending.pop() {
            if !seen.insert(name) {
                continue;
            }
            let Some(config) = plan["agents"].get(name) else {
                continue;
            };
            if name != root {
                dependencies.insert(format!("subagent.{name}"), config);
            }
            if config["retry"].is_null() && !plan["retry"].is_null() {
                dependencies.insert("retry".to_owned(), &plan["retry"]);
            }
            let tools = config["allowed_tools"].as_array().into_iter().flatten();
            for tool in tools.filter_map(Value::as_str) {
                if let Some(child) = tool.strip_prefix("subagent.") {
                    pending.push(child);
                } else if let Some(command) = tool.strip_prefix("cmd.") {
                    dependencies.insert(tool.to_owned(), &plan["commands"][command]);
                } else if let Some(callback) = tool.strip_prefix("callback.") {
                    dependencies.insert(tool.to_owned(), &plan["callback_tools"][callback]);
                } else if let Some((server, _)) = mcp_tool_parts(tool) {
                    let mcp = &plan["mcp_servers"][server];
                    dependencies.insert(format!("mcp.{server}"), mcp);
                    if mcp["call_timeout_secs"].is_null() && !plan["mcp_defaults"].is_null() {
                        dependencies.insert("mcp_defaults".to_owned(), &plan["mcp_defaults"]);
                    }
                }
            }
        }
        // Calls without external declarations retain their existing tape keys.
        if dependencies.is_empty() {
            root_config.clone()
        } else {
            json!([root_config, dependencies])
        }
    }
}

/// The payload with its workspace and merge branches reduced to names: the
/// path differs between machines, and a recording must match across them.
fn portable_payload(payload: &Value) -> Value {
    let mut payload = payload.clone();
    if let Some(workspace) = payload.get_mut("workspace")
        && let Some(name) = workspace.get("name").cloned()
    {
        *workspace = name;
    }
    if let Some(branches) = payload.get_mut("branches").and_then(Value::as_array_mut) {
        for branch in branches {
            if let Some(name) = branch.get("name").cloned() {
                *branch = name;
            }
        }
    }
    payload
}

/// Structured input hashes by value, so the random fence tag never enters identity.
fn agent_payload_identity(
    payload: &mut Value,
    call: &HostCall,
    prepared_input: Option<&Result<AdmittedInput, NodeFailure>>,
) {
    match (call.agent_input.as_deref(), prepared_input) {
        (
            _,
            Some(Ok(AdmittedInput {
                identity: Some((prompt, input)),
                prompt: effective,
                render_redacted,
                ..
            })),
        ) => {
            let mut input = input.clone();
            normalize_numbers(&mut input);
            payload["prompt"] = json!(prompt);
            payload["input"] = input;
            // Only a changed render enters identity, normalizing intact fence delimiters.
            if *render_redacted {
                let normalized = call.agent_input.as_deref().map_or_else(
                    || effective.clone(),
                    |input| normalize_fence_tag(effective, input.tag()),
                );
                payload["rendered_prompt"] = json!(normalized);
            }
        },
        (_, Some(Ok(input))) => payload["prompt"] = json!(input.prompt),
        // A refusal cannot reuse a recording made before structured admission.
        (Some(input), Some(Err(_))) => {
            payload["prompt"] = json!(input.prompt);
            payload["input_refused"] = json!(true);
        },
        (None, Some(Err(_))) => payload["input_refused"] = json!(true),
        (Some(input), None) if input.inspectable => {
            payload["prompt"] = json!(input.prompt);
            match serde_json::from_str::<Value>(&input.json) {
                Ok(mut value) => {
                    normalize_numbers(&mut value);
                    payload["input"] = value;
                },
                Err(_) => payload["input_text"] = json!(input.json),
            }
        },
        // No structured input, or opaque input without privacy, keeps the rendered prompt.
        (_, None) => {},
    }
}

/// Replaces intact `<tag>` / `</tag>` fence delimiters with fixed markers so
/// non-tag rendered-pass redactions stay independent of random fence nonces.
fn normalize_fence_tag(effective: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    effective
        .replace(&open, "<untrusted-fence>")
        .replace(&close, "</untrusted-fence>")
}

/// Whole floats up to 2^53 become integers, so `1.0` from one host matches `1` from another.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the value is whole and within 2^53, so the cast is exact"
)]
fn normalize_numbers(value: &mut Value) {
    const EXACT_LIMIT: f64 = 9_007_199_254_740_992.0;
    match value {
        Value::Number(number) if number.is_f64() => {
            if let Some(float) = number.as_f64()
                && float.fract() == 0.0
                && float.abs() <= EXACT_LIMIT
            {
                *value = Value::from(float as i64);
            }
        },
        Value::Array(items) => items.iter_mut().for_each(normalize_numbers),
        Value::Object(map) => map.values_mut().for_each(normalize_numbers),
        _ => {},
    }
}
