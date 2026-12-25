//! `plan()` evaluation, input digest tracking, and recovery replay history.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use rquickjs::{Ctx, Object, Value};
use serde_json::Value as Json;

use crate::error::ScriptError;

use super::guards::{Phase, SavedFailure};
use super::realm::{Loaded, Realm, retire_phase, snapshot_error};

const PLAN_RUN_ID: &str = "plan";
const MAX_REPLAY_PLANS: usize = 64;
const MAX_REPLAY_ENV_BYTES: usize = 1024 * 1024;

struct AcceptedPlan {
    env: BTreeMap<String, String>,
    inputs: blake3::Hash,
    spec: blake3::Hash,
}

#[derive(Default)]
pub(super) struct PlanHistory {
    accepted: Vec<AcceptedPlan>,
    retained_bytes: usize,
    pub(super) unrecorded_work: bool,
    pub(super) unavailable: bool,
}

impl PlanHistory {
    pub(super) fn record(
        &mut self,
        env: BTreeMap<String, String>,
        inputs: blake3::Hash,
        spec: &Json,
    ) {
        if self.unavailable {
            return;
        }
        let bytes = env.iter().fold(self.retained_bytes, |bytes, (key, value)| {
            bytes
                .saturating_add(size_of::<(String, String)>())
                .saturating_add(key.capacity())
                .saturating_add(value.capacity())
        });
        if self.unrecorded_work
            || self.accepted.len() >= MAX_REPLAY_PLANS
            || bytes > MAX_REPLAY_ENV_BYTES
        {
            self.unavailable = true;
            self.accepted.clear();
            return;
        }
        self.retained_bytes = bytes;
        self.accepted.push(AcceptedPlan {
            env,
            inputs,
            spec: spec_digest(spec),
        });
    }

    pub(super) fn restore(&self, realm: &Realm) -> Result<(), ScriptError> {
        let start = Instant::now();
        for accepted in &self.accepted {
            let limit = realm
                .guards
                .limits
                .plan_deadline
                .saturating_sub(start.elapsed());
            let observation = observe_plan(realm, &accepted.env, limit);
            match observation.result {
                Ok(spec)
                    if observation.inputs == accepted.inputs
                        && spec_digest(&spec) == accepted.spec => {},
                Err(ScriptError::Cancelled) => return Err(ScriptError::Cancelled),
                _ => {
                    return Err(snapshot_error(
                        "could not reproduce the accepted plan setup",
                    ));
                },
            }
        }
        Ok(())
    }
}

fn spec_digest(spec: &Json) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, spec).expect("JSON value serialization cannot fail here");
    hasher.finalize()
}

enum PlanTurn {
    Ok(Json),
    Invalid(ScriptError),
    Failure(SavedFailure),
}

pub(super) struct PlanObservation {
    pub(super) result: Result<Json, ScriptError>,
    pub(super) inputs: blake3::Hash,
    pub(super) clean: bool,
}

pub(super) fn observe_plan(
    realm: &Realm,
    env: &BTreeMap<String, String>,
    limit: Duration,
) -> PlanObservation {
    let loaded = realm.loaded.as_ref().expect("planning with a loaded realm");
    let startup = &loaded.host_state.startup;
    startup.begin_plan();
    let (result, clean) = run_plan(realm, loaded, env, limit);
    PlanObservation {
        result,
        inputs: startup.end_plan(),
        clean,
    }
}

fn run_plan(
    realm: &Realm,
    loaded: &Loaded,
    env: &BTreeMap<String, String>,
    limit: Duration,
) -> (Result<Json, ScriptError>, bool) {
    if realm.guards.watchdog.cancelled() {
        return (Err(ScriptError::Cancelled), true);
    }
    realm.guards.watchdog.arm(limit);
    let turn = realm
        .context()
        .with(|ctx| match call_plan(&ctx, loaded, env) {
            Ok(Ok(spec)) => {
                if let Err(job) = ctx.drain_jobs() {
                    PlanTurn::Failure(SavedFailure::from_job(&ctx, &job))
                } else if realm.guards.watchdog.cancelled() {
                    PlanTurn::Invalid(ScriptError::Cancelled)
                } else if realm.guards.watchdog.timed_out() || realm.guards.watchdog.expired() {
                    PlanTurn::Invalid(ScriptError::Timeout {
                        phase: "plan()",
                        limit,
                    })
                } else {
                    PlanTurn::Ok(spec)
                }
            },
            Ok(Err(err)) => {
                if realm.guards.watchdog.cancelled() {
                    PlanTurn::Invalid(ScriptError::Cancelled)
                } else if realm.guards.watchdog.expired() {
                    PlanTurn::Invalid(ScriptError::Timeout {
                        phase: "plan()",
                        limit,
                    })
                } else {
                    PlanTurn::Invalid(err)
                }
            },
            Err(e) => PlanTurn::Failure(SavedFailure::from_error(&ctx, e)),
        });
    let result = match turn {
        PlanTurn::Ok(spec) => Ok(spec),
        PlanTurn::Invalid(err) => Err(err),
        PlanTurn::Failure(failure) => {
            Err(realm.guards.classify(realm.context(), failure, Phase::Plan))
        },
    };
    realm.guards.watchdog.disarm();
    let clean = match &result {
        Err(ScriptError::MemoryLimit { .. }) if realm.guards.heap_requires_rebuild() => false,
        Err(_) => retire_phase(realm, loaded),
        Ok(_) => true,
    };
    (result, clean)
}

/// The outer `Result` is the engine's (a throw or a limit), the inner one is
/// about the shape of what `plan()` returned.
fn call_plan(
    ctx: &Ctx<'_>,
    loaded: &Loaded,
    env: &BTreeMap<String, String>,
) -> rquickjs::Result<Result<Json, ScriptError>> {
    let env_object = Object::new(ctx.clone())?;
    for (key, value) in env {
        env_object.set(key.as_str(), value.as_str())?;
    }
    let make_ctx = loaded.prelude.make_ctx.clone().restore(ctx)?;
    let plan_fn = loaded.plan.clone().restore(ctx)?;
    let plan_ctx: Object = make_ctx.call((env_object, PLAN_RUN_ID))?;
    let result: Value = plan_fn.call((plan_ctx,))?;

    let unusable = |reason: &str| {
        Ok(Err(ScriptError::PlanResult {
            reason: reason.to_string(),
        }))
    };
    if result.is_promise() {
        return unusable("plan() must be synchronous but returned a promise");
    }
    let Some(json) = ctx.json_stringify(result)? else {
        return unusable("plan() returned undefined; return the spec object");
    };
    let json = json.to_string()?;
    Ok(
        serde_json::from_str(&json).map_err(|e| ScriptError::PlanResult {
            reason: e.to_string(),
        }),
    )
}
