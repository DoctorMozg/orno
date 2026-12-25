//! Worktree and merge events under privacy rules.

use super::*;

fn sample_worktree(name: &str, path: &str, branch: &str, base: &str) -> Event {
    Event::WorktreeCreated {
        run_id: s("run_1"),
        node_id: s("worktree#1"),
        name: s(name),
        path: s(path),
        branch: s(branch),
        base: s(base),
        base_sha: s("abc123"),
    }
}

fn sample_interrupted_run_finished(kept_worktrees: &[&str]) -> Event {
    Event::RunFinished {
        run_id: s("run_1"),
        ok: false,
        failed_nodes: vec![],
        output: None,
        error: None,
        kept_worktrees: kept_worktrees.iter().copied().map(s).collect(),
        usage: RunUsage::default(),
    }
}

fn sample_merge_step(status: MergeStatus, sha: Option<&str>, stderr_tail: Option<&str>) -> Event {
    Event::MergeStep {
        run_id: s("run_1"),
        node_id: s("merge#1"),
        into: s("main"),
        branch: s("orno/run_1/fix"),
        status,
        sha: sha.map(s),
        stderr_tail: stderr_tail.map(s),
    }
}

fn email_redact_defaults() -> ResolvedMiddleware {
    ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("redact_email"),
                action: PrivacyAction::Redact,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    }
}

async fn record_with_git_sink(
    defaults: ResolvedMiddleware,
    redactor: Redactor,
    event: Event,
) -> Event {
    let inner = InMemorySink::new();
    let sink = GitEventSink::new(Arc::new(inner.clone()), defaults, Arc::new(redactor));
    sink.record(event).await;
    let mut recorded = inner.snapshot();
    assert_eq!(recorded.len(), 1);
    recorded.remove(0).event
}

#[tokio::test]
async fn git_event_sink_applies_pointer_field_redact_rules() {
    let defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![
                FieldRule {
                    id: s("redact_branch"),
                    pointer: s("/branch"),
                    action: PrivacyAction::Redact,
                },
                FieldRule {
                    id: s("redact_first_wt"),
                    pointer: s("/kept_worktrees/0"),
                    action: PrivacyAction::Redact,
                },
            ],
            recognizers: vec![],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let wt = record_with_git_sink(
        defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/secret-branch", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "/tmp/wt");
            assert_eq!(branch, "[REDACTED:FIELD]");
            assert_eq!(base, "HEAD");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/wt-0", "/tmp/wt-1"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["[REDACTED:FIELD]", "/tmp/wt-1"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_applies_pointer_field_block_rules() {
    let defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![
                FieldRule {
                    id: s("block_branch"),
                    pointer: s("/branch"),
                    action: PrivacyAction::Block,
                },
                FieldRule {
                    id: s("block_first_wt"),
                    pointer: s("/kept_worktrees/0"),
                    action: PrivacyAction::Block,
                },
            ],
            recognizers: vec![],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let wt = record_with_git_sink(
        defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/wt-0", "/tmp/wt-1"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_redacts_secrets_without_field_rules() {
    let policies = [
        ResolvedMiddleware::default(),
        ResolvedMiddleware {
            pii: Some(PiiSettings {
                fields: vec![],
                recognizers: vec![],
                ..PiiSettings::default()
            }),
            ..ResolvedMiddleware::default()
        },
    ];

    for defaults in policies {
        let wt = record_with_git_sink(
            defaults.clone(),
            secret_redactor("s3cr3t-tok"),
            sample_worktree(
                "wt-s3cr3t-tok",
                "/tmp/s3cr3t-tok/wt",
                "orno/run_1/s3cr3t-tok",
                "refs/s3cr3t-tok",
            ),
        )
        .await;
        match wt {
            Event::WorktreeCreated {
                name,
                path,
                branch,
                base,
                base_sha,
                ..
            } => {
                assert_eq!(name, "wt-***");
                assert_eq!(path, "/tmp/***/wt");
                assert_eq!(branch, "orno/run_1/***");
                assert_eq!(base, "refs/***");
                assert_eq!(base_sha, "abc123");
            },
            other => panic!("expected WorktreeCreated, got {other:?}"),
        }

        let finished = record_with_git_sink(
            defaults,
            secret_redactor("s3cr3t-tok"),
            sample_interrupted_run_finished(&["/tmp/s3cr3t-tok/wt", "/tmp/clean"]),
        )
        .await;
        match finished {
            Event::RunFinished { kept_worktrees, .. } => {
                assert_eq!(kept_worktrees, ["/tmp/***/wt", "/tmp/clean"]);
            },
            other => panic!("expected RunFinished, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn git_event_sink_redacts_pii_recognizers_without_field_rules() {
    let redact_defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        redact_defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "/tmp/[REDACTED:EMAIL]/wt");
            assert_eq!(branch, "orno/run_1/fix");
            assert_eq!(base, "HEAD");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        redact_defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/alice@example.com/wt"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["/tmp/[REDACTED:EMAIL]/wt"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_blocks_pii_recognizers_without_field_rules() {
    let block_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("block_email"),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let blocked_wt = record_with_git_sink(
        block_defaults.clone(),
        Redactor::default(),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match blocked_wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let blocked_finished = record_with_git_sink(
        block_defaults,
        Redactor::default(),
        sample_interrupted_run_finished(&["/tmp/clean", "/tmp/alice@example.com/wt"]),
    )
    .await;
    match blocked_finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_collapses_leaf_when_secret_and_redact_recognizer_cooccur() {
    let redact_defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        redact_defaults.clone(),
        secret_redactor("tok-999"),
        sample_worktree(
            "fix",
            "/tmp/tok-999/alice@example.com/wt",
            "orno/run_1/fix",
            "HEAD",
        ),
    )
    .await;
    match wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "fix");
            assert_eq!(path, "[REDACTED:EMAIL]");
            assert_eq!(branch, "orno/run_1/fix");
            assert_eq!(base, "HEAD");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let finished = record_with_git_sink(
        redact_defaults,
        secret_redactor("tok-999"),
        sample_interrupted_run_finished(&["/tmp/tok-999/alice@example.com/wt", "/tmp/clean"]),
    )
    .await;
    match finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert_eq!(kept_worktrees, ["[REDACTED:EMAIL]", "/tmp/clean"]);
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_blocks_when_secret_overlaps_block_recognizer() {
    let block_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings {
            fields: vec![],
            recognizers: vec![Recognizer::Email {
                id: s("block_email"),
                action: PrivacyAction::Block,
            }],
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    };

    let blocked_wt = record_with_git_sink(
        block_defaults.clone(),
        secret_redactor("example.com"),
        sample_worktree("fix", "/tmp/alice@example.com/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    match blocked_wt {
        Event::WorktreeCreated {
            name,
            path,
            branch,
            base,
            base_sha,
            ..
        } => {
            assert_eq!(name, "[omitted by privacy policy]");
            assert_eq!(path, "[omitted by privacy policy]");
            assert_eq!(branch, "[omitted by privacy policy]");
            assert_eq!(base, "[omitted by privacy policy]");
            assert_eq!(base_sha, "abc123");
        },
        other => panic!("expected WorktreeCreated, got {other:?}"),
    }

    let blocked_finished = record_with_git_sink(
        block_defaults,
        secret_redactor("example.com"),
        sample_interrupted_run_finished(&["/tmp/clean", "/tmp/alice@example.com/wt"]),
    )
    .await;
    match blocked_finished {
        Event::RunFinished { kept_worktrees, .. } => {
            assert!(kept_worktrees.is_empty(), "{kept_worktrees:?}");
        },
        other => panic!("expected RunFinished, got {other:?}"),
    }
}

#[tokio::test]
async fn git_event_sink_omits_merge_step_stderr_when_pii_is_enabled() {
    let pii_defaults = ResolvedMiddleware {
        pii: Some(PiiSettings::default()),
        ..ResolvedMiddleware::default()
    };

    let failed = record_with_git_sink(
        pii_defaults.clone(),
        Redactor::default(),
        sample_merge_step(
            MergeStatus::VerifyFailed,
            None,
            Some("fatal: tests failed for alice@example.com"),
        ),
    )
    .await;
    assert!(matches!(
        failed,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::VerifyFailed,
            sha: None,
            ref stderr_tail,
            ..
        } if into == "main"
            && branch == "orno/run_1/fix"
            && stderr_tail.as_deref() == Some("[output omitted: incomplete git diagnostic]")
    ));

    let merged = record_with_git_sink(
        pii_defaults,
        Redactor::default(),
        sample_merge_step(MergeStatus::Merged, Some("def456"), None),
    )
    .await;
    assert!(matches!(
        merged,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::Merged,
            ref sha,
            stderr_tail: None,
            ..
        } if into == "main" && branch == "orno/run_1/fix" && sha.as_deref() == Some("def456")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_merge_step_when_pii_is_disabled() {
    let failed = record_with_git_sink(
        ResolvedMiddleware::default(),
        secret_redactor("unrelated-secret"),
        sample_merge_step(
            MergeStatus::VerifyFailed,
            None,
            Some("fatal: tests failed for alice@example.com"),
        ),
    )
    .await;
    assert!(matches!(
        failed,
        Event::MergeStep {
            ref into,
            ref branch,
            status: MergeStatus::VerifyFailed,
            sha: None,
            ref stderr_tail,
            ..
        } if into == "main"
            && branch == "orno/run_1/fix"
            && stderr_tail.as_deref() == Some("fatal: tests failed for alice@example.com")
    ));

    let merged = record_with_git_sink(
        ResolvedMiddleware::default(),
        Redactor::default(),
        sample_merge_step(MergeStatus::Merged, Some("def456"), None),
    )
    .await;
    assert!(matches!(
        merged,
        Event::MergeStep {
            status: MergeStatus::Merged,
            ref sha,
            stderr_tail: None,
            ..
        } if sha.as_deref() == Some("def456")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_ordinary_worktree_and_non_git_events() {
    let defaults = email_redact_defaults();

    let wt = record_with_git_sink(
        defaults.clone(),
        secret_redactor("s3cr3t-tok"),
        sample_worktree("fix", "/tmp/wt", "orno/run_1/fix", "HEAD"),
    )
    .await;
    assert!(matches!(
        wt,
        Event::WorktreeCreated {
            ref name,
            ref path,
            ref branch,
            ref base,
            ref base_sha,
            ..
        } if name == "fix"
            && path == "/tmp/wt"
            && branch == "orno/run_1/fix"
            && base == "HEAD"
            && base_sha == "abc123"
    ));

    let node_started = record_with_git_sink(
        defaults,
        secret_redactor("s3cr3t-tok"),
        Event::NodeStarted {
            run_id: s("run_1"),
            node_id: s("a#1"),
            node_kind: s("agent"),
            metadata: metadata(),
        },
    )
    .await;
    assert!(matches!(
        node_started,
        Event::NodeStarted {
            ref run_id,
            ref node_id,
            ref node_kind,
            metadata: ref meta,
        } if run_id == "run_1"
            && node_id == "a#1"
            && node_kind == "agent"
            && meta.phase.as_deref() == Some("plan")
            && meta.label.as_deref() == Some("first")
    ));
}

#[tokio::test]
async fn git_event_sink_preserves_non_interrupted_run_finished_payloads() {
    let defaults = email_redact_defaults();

    let ok_finished = record_with_git_sink(
        defaults.clone(),
        secret_redactor("s3cr3t-tok"),
        Event::RunFinished {
            run_id: s("run_1"),
            ok: true,
            failed_nodes: vec![],
            output: Some(json!({"done": true})),
            error: None,
            kept_worktrees: vec![s("/tmp/wt-ok")],
            usage: RunUsage::default(),
        },
    )
    .await;
    assert!(matches!(
        ok_finished,
        Event::RunFinished {
            ok: true,
            ref output,
            error: None,
            ref kept_worktrees,
            ..
        } if *output == Some(json!({"done": true})) && kept_worktrees == &["/tmp/wt-ok"]
    ));

    let errored_finished = record_with_git_sink(
        defaults,
        secret_redactor("s3cr3t-tok"),
        Event::RunFinished {
            run_id: s("run_1"),
            ok: false,
            failed_nodes: vec![s("a#1")],
            output: None,
            error: Some(RunFailure::Internal {
                message: s("runner failed"),
            }),
            kept_worktrees: vec![s("/tmp/wt-err")],
            usage: RunUsage::default(),
        },
    )
    .await;
    assert!(matches!(
        errored_finished,
        Event::RunFinished {
            ok: false,
            error: Some(RunFailure::Internal { ref message }),
            ref kept_worktrees,
            ..
        } if message == "runner failed" && kept_worktrees == &["/tmp/wt-err"]
    ));
}
