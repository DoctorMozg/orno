//! Direct `orno-core` unit tests for `execution::sdk_host` policy functions.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use serde_json::{Value, json};

use super::*;
use crate::error::{TapeError, TimelineFault};
use crate::events::{InMemorySink, Redactor};
use crate::execution::config::RunnerConfig;
use crate::execution::script_run::{
    OnMiss, ReplayTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapeRecorder,
};
use crate::execution::sdk_protocol::{PreStartRefusal, RefusalKind, StartRequest};
use crate::middleware::ResolvedMiddleware;
use crate::pipeline::PipelineSpec;
use crate::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::script::ExternalReply;

fn start_request(extra: &Value) -> StartRequest {
    let mut obj = json!({
        "plan": {},
        "env": {},
        "secrets": {},
    });
    if let Some(map) = extra.as_object() {
        for (k, v) in map {
            obj[k] = v.clone();
        }
    }
    serde_json::from_value(obj).expect("valid StartRequest")
}

#[test]
fn runner_config_from_start_applies_defaults_overrides_and_refuses_invalid_bounds() {
    let defaults = RunnerConfig::default();
    let cfg = runner_config_from_start(&start_request(&json!({}))).expect("defaults");
    assert_eq!(cfg.max_output_bytes, defaults.max_output_bytes);
    assert_eq!(cfg.max_node_output_bytes, defaults.max_node_output_bytes);
    assert_eq!(cfg.max_parallel_calls, defaults.max_parallel_calls);

    let custom = runner_config_from_start(&start_request(&json!({
        "max_parallel": 4,
        "excerpt_bytes": 1024,
        "max_node_output_bytes": 2048,
    })))
    .expect("overrides");
    assert_eq!(custom.max_parallel_calls, 4);
    assert_eq!(custom.max_output_bytes, 1024);
    assert_eq!(custom.max_node_output_bytes, 2048);

    let zero = runner_config_from_start(&start_request(&json!({"max_parallel": 0})))
        .expect_err("zero max_parallel refused");
    assert!(zero.contains("must be from 1 to"), "{zero}");

    let too_big = runner_config_from_start(&start_request(
        &json!({"max_parallel": u64::from(u32::MAX) + 1}),
    ))
    .expect_err("u32::MAX + 1 refused");
    assert!(too_big.contains("must be from 1 to"), "{too_big}");

    let neg = runner_config_from_start(&start_request(&json!({"excerpt_bytes": -1})))
        .expect_err("negative excerpt_bytes refused");
    assert!(neg.contains("non-negative integer"), "{neg}");

    let float = runner_config_from_start(&start_request(&json!({"max_node_output_bytes": 1.5})))
        .expect_err("float refused");
    assert!(float.contains("non-negative integer"), "{float}");
}

#[test]
fn map_stage1_tape_error_classifies_every_variant() {
    let path = "tape.ndjson".to_owned();
    assert_eq!(
        map_stage1_tape_error(&TapeError::Io {
            path: path.clone(),
            source: std::io::Error::other("disk"),
        }),
        (
            RefusalKind::TapeIo,
            "failed to read recording file".to_owned()
        )
    );
    assert_eq!(
        map_stage1_tape_error(&TapeError::CorruptBody {
            path: path.clone(),
            line: 2,
        }),
        (
            RefusalKind::TapeFormat,
            "recording body is malformed".to_owned()
        )
    );
    assert_eq!(
        map_stage1_tape_error(&TapeError::DuplicateCall {
            path: path.clone(),
            node_id: "a#1".to_owned(),
        }),
        (
            RefusalKind::TapeFormat,
            "recording contains a duplicate call entry".to_owned()
        )
    );
    assert_eq!(
        map_stage1_tape_error(&TapeError::Header {
            path: path.clone(),
            expected: TAPE_FORMAT_VERSION,
            reason: "unsupported version".to_owned(),
        }),
        (RefusalKind::TapeFormat, "unsupported version".to_owned())
    );
    assert_eq!(
        map_stage1_tape_error(&TapeError::Timeline {
            path: path.clone(),
            fault: TimelineFault::Unpositioned,
        })
        .0,
        RefusalKind::TapeFormat
    );
    assert_eq!(
        map_stage1_tape_error(&TapeError::Identity {
            path,
            reason: "wrong workflow",
        }),
        (RefusalKind::TapeIdentity, "wrong workflow".to_owned())
    );
}

#[test]
fn check_tape_env_and_admit_workflow_reject_secrets_and_blocked_pii() {
    let redactor = Redactor::new(&BTreeMap::from([(
        "API_KEY".to_owned(),
        "super-secret-value".to_owned(),
    )]));
    let pii_policy = ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".to_owned(),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let safe_env = BTreeMap::from([("MODE".to_owned(), "ci".to_owned())]);
    assert!(check_tape_env(&safe_env, &pii_policy, &redactor).is_ok());

    let secret_val = BTreeMap::from([("MODE".to_owned(), "tok=super-secret-value".to_owned())]);
    let err = check_tape_env(&secret_val, &pii_policy, &redactor).unwrap_err();
    assert!(err.contains("`MODE`"), "{err}");

    let pii_val = BTreeMap::from([("OWNER".to_owned(), "alice@example.com".to_owned())]);
    let err = check_tape_env(&pii_val, &pii_policy, &redactor).unwrap_err();
    assert!(err.contains("`OWNER`"), "{err}");

    assert_eq!(
        admit_workflow(Some("deploy"), &pii_policy, &redactor),
        Ok(Some("deploy".to_owned()))
    );
    assert!(admit_workflow(Some("super-secret-value"), &pii_policy, &redactor).is_err());
    assert!(admit_workflow(Some("alice@example.com"), &pii_policy, &redactor).is_err());
}

#[test]
fn scrub_preflight_message_redacts_secrets_and_falls_back_on_pii_block() {
    let redactor = Redactor::new(&BTreeMap::from([(
        "TOKEN".to_owned(),
        "secret-xyz".to_owned(),
    )]));
    let block_email = ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers: vec![Recognizer::Email {
                id: "email".to_owned(),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    assert_eq!(
        scrub_preflight_message(
            "bad key secret-xyz",
            &redactor,
            &ResolvedMiddleware::default(),
            false
        ),
        "bad key ***"
    );
    // Agent-level PII with no default middleware falls back rather than leaking unscanned text.
    assert_eq!(
        scrub_preflight_message(
            "raw detail",
            &redactor,
            &ResolvedMiddleware::default(),
            true
        ),
        "preflight failed"
    );
    // Blocked PII falls back cleanly.
    assert_eq!(
        scrub_preflight_message("contact alice@example.com", &redactor, &block_email, true),
        "preflight failed"
    );
    assert_eq!(
        scrub_preflight_message("   ", &redactor, &ResolvedMiddleware::default(), false),
        "preflight failed"
    );
}

async fn write_tape(header: TapeHeader) -> ReplayTape {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("admission.ndjson");
    let recorder = TapeRecorder::create(&path, header, Arc::new(InMemorySink::new()))
        .await
        .expect("create tape");
    recorder.finish().await.expect("finish tape");
    ReplayTape::load(&path, OnMiss::Fail).expect("load tape")
}

fn admission_plan() -> (PipelineSpec, Option<String>, BTreeMap<String, String>) {
    let plan = PipelineSpec::from_plan_value(
        json!({
            "workflow": "wf-a",
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "commands": {"ok": {"argv": ["true"]}}
        }),
        &[],
    )
    .expect("plan");
    let digest = TapeHeader::policy_digest(&plan);
    let env = BTreeMap::from([("ENV".to_owned(), "prod".to_owned())]);
    (plan, digest, env)
}

fn admission_header(
    host: TapeHost,
    env: &BTreeMap<String, String>,
    policy_digest: Option<String>,
) -> TapeHeader {
    TapeHeader {
        format_version: TAPE_FORMAT_VERSION,
        host,
        workflow: Some("wf-a".to_owned()),
        script: None,
        run_id: "run_tbl".to_owned(),
        clock_ms: 1.0,
        env: env.clone(),
        policy_digest,
        refused: None,
    }
}

#[tokio::test]
async fn tape_admission_table_matches_cli_and_sdk_verdicts() {
    let (plan, digest, env) = admission_plan();

    // Matching workflow, policy digest, and env passes both checks.
    let tape = write_tape(admission_header(TapeHost::Python, &env, digest.clone())).await;
    assert!(tape.check_playback(TapeHost::Cli, Some("wf-a")).is_ok());
    assert!(check_policy_digest(&tape, digest.as_deref()).is_ok());
    assert!(check_replay_admission(&tape, TapeHost::Python, &plan, &env).is_ok());

    // Policy digest mismatch yields the exact same message on CLI and SDK.
    let mut bad_policy = admission_header(TapeHost::Python, &env, digest.clone());
    bad_policy.policy_digest = Some("different-digest".to_owned());
    let tape = write_tape(bad_policy).await;
    let cli_msg = check_policy_digest(&tape, digest.as_deref()).unwrap_err();
    let (kind, sdk_msg) = check_replay_admission(&tape, TapeHost::Python, &plan, &env).unwrap_err();
    assert_eq!(
        cli_msg,
        "recording middleware policy does not match the pipeline"
    );
    assert_eq!(kind, RefusalKind::TapeIdentity);
    assert_eq!(cli_msg, sdk_msg);

    // Workflow mismatch yields TapeIdentity on SDK and Identity error on CLI with matching reason.
    let mut bad_wf = admission_header(TapeHost::Python, &env, digest);
    bad_wf.workflow = Some("wf-b".to_owned());
    let tape = write_tape(bad_wf).await;
    let cli_err = tape
        .check_playback(TapeHost::Cli, Some("wf-a"))
        .unwrap_err();
    let (sdk_resume_kind, sdk_resume_msg) =
        check_playback_identity(&tape, TapeHost::Python, Some("wf-a")).unwrap_err();
    let (kind, sdk_msg) = check_replay_admission(&tape, TapeHost::Python, &plan, &env).unwrap_err();
    assert_eq!(kind, RefusalKind::TapeIdentity);
    assert_eq!(sdk_resume_kind, RefusalKind::TapeIdentity);
    assert_eq!(sdk_resume_msg, sdk_msg);
    assert!(matches!(cli_err, TapeError::Identity { reason, .. } if reason == sdk_msg));
}

#[tokio::test]
async fn sdk_replay_admission_rejects_env_mismatch_and_propagates_refusal() {
    let (plan, digest, env) = admission_plan();

    let tape = write_tape(admission_header(TapeHost::Python, &env, digest.clone())).await;
    let wrong_env = BTreeMap::from([("ENV".to_owned(), "staging".to_owned())]);
    assert_eq!(
        check_replay_admission(&tape, TapeHost::Python, &plan, &wrong_env),
        Err((
            RefusalKind::TapeIdentity,
            "recording environment does not match the start request".to_owned(),
        ))
    );

    let mut refused = admission_header(TapeHost::Python, &env, digest);
    refused.refused = Some(PreStartRefusal {
        kind: RefusalKind::PreflightFailed,
        message: "setup blocked".to_owned(),
    });
    let tape = write_tape(refused).await;
    assert_eq!(
        check_replay_admission(&tape, TapeHost::Python, &plan, &env),
        Err((RefusalKind::PreflightFailed, "setup blocked".to_owned()))
    );
}

#[test]
fn encode_reply_repairs_json_boundary_secret_and_rejects_fixed_metadata_collision() {
    // Secret spans the canonical JSON punctuation boundary `"a":1` (`a":1`),
    // which disappears once alternate JSON spacing inserts a space after `:`.
    let redactor = Redactor::new(&BTreeMap::from([(
        "BOUNDARY".to_owned(),
        "a\":1".to_owned(),
    )]));
    let reply = ExternalReply {
        id: NonZeroU64::MIN,
        ok: true,
        value: json!({"a": 1}),
    };
    let line = redactor
        .with_snapshot(|snapshot| wire_repair::encode_reply(snapshot, &reply))
        .expect("encode")
        .expect("repaired line");
    let text = String::from_utf8(line).expect("UTF-8");
    assert!(!text.contains("a\":1"), "{text}");
    let decoded: Value = serde_json::from_str(&text).expect("valid JSON");
    assert_eq!(decoded["value"], json!({"a": 1}));

    // A secret matching fixed wire metadata `"reply"` cannot be repaired and returns None.
    let meta_redactor = Redactor::new(&BTreeMap::from([("META".to_owned(), "reply".to_owned())]));
    let blocked = meta_redactor
        .with_snapshot(|snapshot| wire_repair::encode_reply(snapshot, &reply))
        .expect("encode");
    assert!(blocked.is_none());
}
