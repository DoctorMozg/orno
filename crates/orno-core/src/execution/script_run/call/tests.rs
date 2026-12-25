use std::collections::BTreeMap;

use rstest::rstest;
use serde_json::json;
use tokio::time::Instant;

use super::super::driver::Driver;
use super::super::tests::{CONTACT_CANARY, budget, email_pii, fixture_id, spec_json};
use super::super::{RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape};
use super::*;
use crate::events::{CallMetadata, InMemorySink};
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

/// Runs `check` in the environment of a run with these protections.
fn with_env<T>(pii: bool, secret: bool, check: impl FnOnce(&CallEnv) -> T) -> T {
    let mut plan = spec_json(&budget(1, 30));
    if pii {
        plan["middleware"]["pii"] = email_pii("redact");
    }
    let redactor = Redactor::default();
    if secret {
        redactor.register(SECRET);
    }
    let runner = ScriptRunner::new(
        Arc::new(InMemorySink::new()),
        Arc::new(NodeRegistry::new()),
        Arc::new(redactor),
        RunnerConfig::default(),
    );
    let inputs = ScriptRunInputs {
        run_id: "run_identity".into(),
        spec: Arc::new(PipelineSpec::from_plan_value(plan.clone(), &[]).expect("plan")),
        env: BTreeMap::new(),
        clock_ms: 0.0,
        plan_value: plan,
        tape: ScriptTape::default(),
        started_at: Instant::now(),
    };
    check(&Driver::new(&runner, &inputs).env)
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

    let (blocked, admission) = with_env(pii, secret, |env| {
        let blocked = env.identity_blocked(&call, requested, &env.policy(&call));
        // The driver passes no snapshot when there are no secrets to look for.
        let admission = if env.redactor.is_noop() {
            env.admission(&call, requested, false, None)
        } else {
            env.redactor
                .with_snapshot(|secrets| env.admission(&call, requested, false, Some(secrets)))
        };
        (blocked, admission)
    });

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

    let admission = with_env(false, false, |env| {
        env.admission(&call, "lens#1", true, None)
    });

    assert!(admission.identity_blocked);
    assert_eq!(admission.node_id, "privacy-refusal:1");
}
