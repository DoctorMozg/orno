//! Offline replay admission, bridge handoff slots, and SDK replay execution.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use orno_core::error::ScriptError;
use orno_core::events::Redactor;
use orno_core::execution::sdk_protocol::{RefusalKind, StartRequest};
use orno_core::execution::{
    ReplayHooks, ReplayTape, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape,
    TapeHeader, TapeHost, masked_secrets,
};
use orno_core::node::NodeRegistry;
use orno_core::pipeline::{PipelineSpec, ValidationOptions};
use orno_core::script::ScriptRun;
use serde_json::Value;

use super::super::sdk_out::SdkOut;
use super::super::shared::sdk_refusal;
use super::super::{RunFlags, runner_config, sdk, secrets};
use super::check_run_outcome;
use super::tape::check_sdk_playback;
use crate::commands::ShutdownRequest;

pub(super) struct PreparedSdkReplay {
    session: sdk::Session,
    tape: ReplayTape,
    plan: PipelineSpec,
    spec: PipelineSpec,
    plan_value: Value,
    pub(super) redactor: Arc<Redactor>,
    flags: RunFlags,
}

fn check_replay_admission(
    tape: &ReplayTape,
    host: TapeHost,
    plan: &PipelineSpec,
    env: &BTreeMap<String, String>,
) -> Result<()> {
    check_sdk_playback(tape, host, plan.workflow.as_deref())?;
    if tape.header().policy_digest != TapeHeader::policy_digest(plan) {
        return Err(sdk_refusal(
            RefusalKind::TapeIdentity,
            "recording middleware policy does not match the pipeline",
        ));
    }
    if env != &tape.header().env {
        return Err(sdk_refusal(
            RefusalKind::TapeIdentity,
            "recording environment does not match the start request",
        ));
    }
    if let Some(refusal) = tape.header().refused.as_ref() {
        return Err(sdk_refusal(refusal.kind, refusal.message.clone()));
    }
    Ok(())
}

pub(super) fn validate_sdk_plan(
    plan_json: Value,
    declared: &[String],
    preliminary: &Redactor,
    options: &ValidationOptions,
) -> Result<PipelineSpec> {
    PipelineSpec::from_plan_value_with(plan_json, declared, options)
        .context("validating the SDK pipeline plan")
        .map_err(|err| {
            secrets::redacted_error(
                preliminary,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })
}

pub(super) fn prepare_sdk_replay(
    session: sdk::Session,
    request: StartRequest,
    tape: ReplayTape,
    host: TapeHost,
) -> Result<PreparedSdkReplay> {
    let provided_secrets: Vec<String> = request.secrets.keys().cloned().collect();
    let preliminary =
        secrets::preliminary_redactor(&request.plan, &request.secrets, &provided_secrets);
    let flags = sdk::run_flags(&request).map_err(|err| {
        secrets::redacted_error(
            &preliminary,
            sdk_refusal(RefusalKind::InvalidOptions, format!("{err:#}")),
        )
    })?;
    let options = ValidationOptions::default()
        .with_git_only_workspaces()
        .with_masked_schema_errors()
        .with_allow_undeclared_secrets();
    let plan = validate_sdk_plan(request.plan, &provided_secrets, &preliminary, &options)?;
    let mut declared_set = plan.referenced_secret_names();
    declared_set.extend(request.secrets.keys().cloned());
    let declared: Vec<String> = declared_set.into_iter().collect();
    check_replay_admission(&tape, host, &plan, &request.env)?;
    let plan_value = plan
        .to_plan_value()
        .context("serializing the SDK plan for request hashes")
        .map_err(|err| {
            secrets::redacted_error(
                &preliminary,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })?;
    // Build from unresolved `plan` + `&request.secrets` (never `&masked`) so `"***"` stays intact.
    let redactor = Arc::new(preliminary.combined_with(&Redactor::for_pipeline(
        &plan,
        &request.secrets,
        secrets::host_env,
    )));
    let masked = masked_secrets(&declared);
    let spec = plan
        .resolve_secrets(&masked)
        .context("resolving masked secrets for SDK replay")
        .map_err(|err| {
            secrets::redacted_error(
                &redactor,
                sdk_refusal(RefusalKind::PlanInvalid, format!("{err:#}")),
            )
        })?;
    Ok(PreparedSdkReplay {
        session,
        tape,
        plan,
        spec,
        plan_value,
        redactor,
        flags,
    })
}

pub(super) async fn finish_sdk_outcome(
    out: &SdkOut,
    sdk_sink: &sdk::SdkEventSink,
    mut outcome: ScriptRunOutcome,
) -> Result<()> {
    outcome.failed_nodes = sdk_sink.failed_nodes();
    let result = check_run_outcome(&outcome);
    if out.is_broken() {
        return result;
    }
    let finished = sdk::send_finished(out, &outcome).await;
    result.and(finished)
}

pub(super) async fn run_sdk_replay(
    prepared: PreparedSdkReplay,
    shutdown: &ShutdownRequest,
) -> Result<()> {
    let PreparedSdkReplay {
        mut session,
        tape,
        plan,
        spec,
        plan_value,
        redactor,
        flags,
    } = prepared;
    session.set_structured_replies(&plan, flags.max_output_bytes);
    session.set_offline_replay();
    session.hooks = None;
    let started_at = tokio::time::Instant::now();
    let out = session.out.clone();
    out.set_deadline(started_at + Duration::from_secs(spec.budget.timeout_secs));
    let tape_had_startup_failure = tape.startup_failure().is_some();
    let header = tape.header().clone();
    let sdk_sink = sdk::SdkEventSink::new(out.clone(), Some(Arc::clone(&redactor)));
    let runner = ScriptRunner::new(
        sdk_sink.clone(),
        Arc::new(NodeRegistry::new()),
        Arc::clone(&redactor),
        runner_config(&flags),
    );
    let inputs = ScriptRunInputs {
        run_id: header.run_id,
        spec: Arc::new(spec),
        env: header.env,
        clock_ms: header.clock_ms,
        plan_value,
        tape: ScriptTape {
            recorder: None,
            replay: Some(tape),
        },
        started_at,
    };
    let (outcome, cancelled) = drive_sdk_replay(
        runner,
        inputs,
        SdkReplayBridge {
            session,
            sdk_sink: Arc::clone(&sdk_sink),
            redactor: Arc::clone(&redactor),
        },
        shutdown,
    )
    .await;
    if cancelled {
        return Err(shutdown
            .signal()
            .expect("replay cancel implies shutdown")
            .into());
    }
    if tape_had_startup_failure {
        return check_run_outcome(&outcome);
    }
    finish_sdk_outcome(&out, &sdk_sink, outcome).await
}

struct SdkReplayBridge {
    session: sdk::Session,
    sdk_sink: Arc<sdk::SdkEventSink>,
    redactor: Arc<Redactor>,
}

#[derive(Default)]
struct ManagedBridgePair {
    script: Option<ScriptRun>,
    bridge: Option<sdk::BridgeHandle>,
}

/// Shared handoff slots bridging `before_run_started` -> `start` -> `before_terminal`.
#[derive(Clone, Default)]
pub(super) struct ManagedBridgeSlots(Arc<std::sync::Mutex<ManagedBridgePair>>);

impl ManagedBridgeSlots {
    pub(super) fn start(
        &self,
        session: sdk::Session,
        redactor: Arc<Redactor>,
        sdk_sink: Arc<sdk::SdkEventSink>,
    ) -> std::result::Result<(), ScriptError> {
        let (script, bridge) = session
            .start_managed(redactor, sdk_sink)
            .map_err(|err| ScriptError::Engine(err.to_string()))?;
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.script = Some(script);
        guard.bridge = Some(bridge);
        Ok(())
    }

    pub(super) fn take_script(&self) -> std::result::Result<ScriptRun, ScriptError> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .script
            .take()
            .ok_or_else(|| ScriptError::Engine("SDK script was not started".to_owned()))
    }

    pub(super) async fn drain(&self) {
        let bridge = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bridge
            .take();
        if let Some(bridge) = bridge {
            bridge.drain().await;
        }
    }
}

async fn drive_sdk_replay(
    runner: ScriptRunner,
    inputs: ScriptRunInputs,
    bridge_ctx: SdkReplayBridge,
    shutdown: &ShutdownRequest,
) -> (ScriptRunOutcome, bool) {
    let SdkReplayBridge {
        session,
        sdk_sink,
        redactor,
    } = bridge_ctx;
    let slots = ManagedBridgeSlots::default();
    let (in_slots, start_slots, drain_slots) = (slots.clone(), slots.clone(), slots);
    let hooks = ReplayHooks {
        before_run_started: move || in_slots.start(session, redactor, sdk_sink),
        start: move |_| start_slots.take_script(),
        before_terminal: move || async move { drain_slots.drain().await },
    };
    runner
        .run_replay_with(inputs, &shutdown.signal, hooks)
        .await
}
