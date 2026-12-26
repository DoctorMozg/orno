use rstest::rstest;
use serde_json::json;

use super::super::tests::{CONTACT_CANARY, budget, email_pii, fixture_id, spec_json};
use super::*;
use crate::events::CallMetadata;
use crate::script::CallRequest;

const SECRET: &str = "kestrel-4417-token";

fn agent_call(name: &str) -> HostCall {
    let (replies, _) = tokio::sync::mpsc::unbounded_channel();
    let request = CallRequest {
        kind: HostKind::Agent,
        name: name.into(),
        seq: 1,
        payload: json!({ "prompt": "hi" }),
        metadata: CallMetadata::default(),
    };
    HostCall::external(fixture_id(1), request, replies).expect("agent call")
}

/// Builds a standalone [`ResultGuard`] without a driver, registry, or sink.
fn guard_with(pii: bool, secret: bool) -> ResultGuard {
    let mut plan = spec_json(&budget(1, 30));
    if pii {
        plan["middleware"]["pii"] = email_pii("redact");
    }
    let redactor = Redactor::default();
    if secret {
        redactor.register(SECRET);
    }
    let config = RunnerConfig::default();
    ResultGuard::new(
        Arc::new(redactor),
        Arc::new(PipelineSpec::from_plan_value(plan, &[]).expect("plan")),
        config.max_output_bytes,
        config.max_node_output_bytes,
    )
}

/// A node id reaches events and recordings, so it must hold neither secrets nor personal data.
#[rstest]
fn an_identity_is_refused_only_by_a_protection_that_matches_it(
    #[values(false, true)] pii: bool,
    #[values(false, true)] secret: bool,
    #[values("lens", SECRET, CONTACT_CANARY)] value: &str,
    #[values(false, true)] in_name: bool,
) {
    let refused = (secret && value == SECRET) || (pii && value == CONTACT_CANARY);
    let requested = format!("{value}#1");
    let (call, requested) = if in_name {
        (agent_call(value), "lens#1")
    } else {
        (agent_call("lens"), requested.as_str())
    };

    let guard = guard_with(pii, secret);
    let blocked = guard.identity_blocked(&call, requested, &guard.policy(&call));
    // The driver passes no snapshot when there are no secrets to look for.
    let admission = if guard.redactor().is_noop() {
        guard.admission(&call, requested, false, None)
    } else {
        guard
            .redactor()
            .with_snapshot(|secrets| guard.admission(&call, requested, false, Some(secrets)))
    };

    assert_eq!(blocked, refused);
    assert_eq!(admission.identity_blocked, refused);
    let published = if refused {
        "privacy-refusal:1"
    } else {
        requested
    };
    assert_eq!(admission.node_id, published);
}

#[test]
fn a_recorded_refusal_is_repeated_without_a_match() {
    let call = agent_call("lens");
    let guard = guard_with(false, false);

    let admission = guard.admission(&call, "lens#1", true, None);

    assert!(admission.identity_blocked);
    assert_eq!(admission.node_id, "privacy-refusal:1");
}

#[test]
fn request_identity_hashes_without_registry_or_sink() {
    let plan = spec_json(&budget(1, 30));
    let identity = RequestIdentity::new(plan.clone());
    let call = agent_call("lens");

    let ordinary = identity.request_hash(&call, None);
    let refusal = identity.identity_refusal_hash(&call);

    assert_ne!(ordinary, refusal);
    assert_eq!(ordinary.len(), 64);
    assert_eq!(refusal.len(), 64);

    // Changing the declared agent config must change the request hash.
    let mut updated = plan;
    updated["agents"]["lens"]["model"] = json!("gpt-4o");
    assert_ne!(
        RequestIdentity::new(updated).request_hash(&call, None),
        ordinary
    );
}
