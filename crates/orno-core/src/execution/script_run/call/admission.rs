//! Call admission, identity checks, metadata scrubbing, and agent input admission.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::events::redactor::RedactionSnapshot;
use crate::events::{CallMetadata, NodeFailure, Redactor};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::pipeline::PipelineSpec;
use crate::script::{HostCall, HostKind};

use super::super::DriverObserver;
use super::messages::{MessageGuard, check_history_shape, take_array};
use super::protect::ResultGuard;
use super::{AdmittedInput, CallAdmission};

impl ResultGuard {
    pub(in crate::execution::script_run) fn redactor(&self) -> &Arc<Redactor> {
        &self.redactor
    }

    pub(super) fn spec(&self) -> &PipelineSpec {
        &self.spec
    }

    pub(in crate::execution::script_run) fn has_builtin_kind(&self, kind: &str) -> bool {
        self.spec.agents.contains_key(kind) || self.spec.commands.contains_key(kind)
    }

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

    /// Admit active, structured input before a tape hit can settle the call.
    pub(in crate::execution::script_run) fn prepare_agent_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        observer: &dyn DriverObserver,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        let input = call.agent_input.as_ref()?;
        policy.pii.as_ref()?;
        let prepared = (|| {
            check_history_shape(call)?;
            if !input.inspectable {
                return Err(NodeFailure::PrivacyBlocked);
            }
            let original: Value =
                serde_json::from_str(&input.json).map_err(|_| NodeFailure::PrivacyBlocked)?;
            let mut payload = call.payload.clone();
            payload["prompt"] = json!(input.prompt);
            payload["input"] = original.clone();
            self.admit_agent_payload(call, &mut payload, policy)?;
            let identity = (
                payload["prompt"].as_str().unwrap_or_default().to_string(),
                payload["input"].clone(),
            );

            // Keep the JS serializer's exact JSON bytes whenever policy left them alone.
            let mut allowed = std::borrow::Cow::Borrowed(input.json.as_str());
            if payload["input"] != original {
                allowed = std::borrow::Cow::Owned(payload["input"].to_string());
            }
            let prompt = input.fence(payload["prompt"].as_str().unwrap_or_default(), &allowed);
            // A rule on the legacy /prompt field still covers the whole rendered prompt.
            let mut rendered = json!({ "prompt": &prompt });
            self.admit_agent_payload(call, &mut rendered, policy)?;
            let effective = rendered["prompt"].as_str().unwrap_or_default().to_string();
            Ok(AdmittedInput {
                render_redacted: effective != prompt,
                prompt: effective,
                history: payload["history"].take(),
                identity: Some(identity),
            })
        })();
        observer.input_prepared();
        Some(prepared)
    }

    pub(in crate::execution::script_run) fn prepare_strict_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
        observer: &dyn DriverObserver,
    ) -> Option<Result<AdmittedInput, NodeFailure>> {
        // Speculative history checks can trace the raw call identity.
        tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
            self.prepare_agent_input(call, policy, observer)
        })
    }

    pub(super) fn admit_input(
        &self,
        call: &HostCall,
        policy: &ResolvedMiddleware,
    ) -> Result<AdmittedInput, NodeFailure> {
        check_history_shape(call)?;
        let mut payload = call.payload.clone();
        self.admit_agent_payload(call, &mut payload, policy)?;
        Ok(AdmittedInput {
            prompt: payload["prompt"].as_str().unwrap_or_default().to_string(),
            history: payload["history"].take(),
            identity: None,
            render_redacted: false,
        })
    }

    /// Callers run `check_history_shape` first, so a malformed history never
    /// reaches the privacy steps here.
    fn admit_agent_payload(
        &self,
        call: &HostCall,
        payload: &mut Value,
        policy: &ResolvedMiddleware,
    ) -> Result<(), NodeFailure> {
        // History is protected per message below, so the size cap applies to each message.
        let history = take_array(payload, "history");
        let boundary = Boundary::Structured {
            protected: &["/workspace", "/timeout_secs"],
            is_valid: &|value| value["prompt"].is_string(),
        };
        if !self.redactor.protect_json(payload, policy, boundary) {
            return Err(NodeFailure::PrivacyBlocked);
        }
        if let Some(messages) = history {
            let guard = MessageGuard {
                redactor: &self.redactor,
                policy,
                call,
            };
            let messages = guard
                .protect("history", messages)
                .ok_or(NodeFailure::PrivacyBlocked)?;
            payload["history"] = Value::Array(messages);
        }
        Ok(())
    }
}
