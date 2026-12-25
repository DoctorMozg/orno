//! Paging through a file under a privacy policy.

use super::*;

// End file boundary regression tests

#[rstest::rstest]
#[case::line_limit(json!({ "path": "ordinary.txt", "limit": 2 }), None, false)]
#[case::next_page(json!({ "path": "ordinary.txt", "offset": 3, "limit": 1 }), None, true)]
#[case::byte_cap(json!({ "path": "ordinary.txt" }), Some(MARKER_RESERVE_BYTES + 37), false)]
#[tokio::test]
async fn protected_read_scans_across_page_boundaries(
    #[case] args: Value,
    #[case] output_cap: Option<usize>,
    #[case] continued: bool,
    #[values(false, true)] pii: bool,
) {
    const FIRST: &str = "badge";
    const SECOND: &str = "label";
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("ordinary.txt");
    let pattern = format!("{FIRST}\n{SECOND}");
    std::fs::write(
        &path,
        format!("before\npublic:{pattern} with ordinary text\nnext\n"),
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(&pattern);
    // Short fragments are matched together by the registered credential.
    let redactor = read_redactor_for(&pattern);
    assert_eq!(redactor.redact(FIRST), FIRST);
    assert_eq!(redactor.redact(SECOND), SECOND);
    assert_eq!(redactor.redact(&pattern), "***");
    let inv = ToolInvocation {
        middleware: pii.then_some(&middleware),
        redactor: (!pii).then_some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let page = ReadHandler
        .invoke(
            ToolInvocation {
                output_cap,
                ..inv.clone()
            },
            args,
        )
        .await
        .expect("the complete fixture can be protected before paging");
    let replacement = if pii { "[REDACTED:REGEX]" } else { "***" };
    let (sanitized, continuation) = if continued {
        (
            " with ordinary text".to_owned(),
            "[showing lines 3-3; the file continues, read on with offset=4]",
        )
    } else {
        (
            format!("before\npublic:{replacement}"),
            "[showing lines 1-2; the file continues, read on with offset=3]",
        )
    };
    let (body, marker) = page
        .rsplit_once('\n')
        .expect("a page and a continuation marker");
    assert_eq!(marker, continuation);
    assert_eq!(body, sanitized);
    if let Some(cap) = output_cap {
        assert!(page.len() <= cap, "got {page:?}");
    }

    let control = ReadHandler
        .invoke(inv, json!({ "path": "ordinary.txt", "offset": 4 }))
        .await
        .unwrap();
    assert_eq!(control, "next\n");
}

#[tokio::test]
async fn protected_read_omits_text_when_continuation_exceeds_scan_bound() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("ordinary.txt");
    let mut file = std::fs::File::create(&path).unwrap();
    std::io::Write::write_all(&mut file, b"badge\n").unwrap();
    file.set_len(MAX_FILE_BYTES + 1).unwrap();
    drop(file);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    std::io::Write::write_all(&mut file, b"label\n").unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(r"(?s)badge\n.*label");
    let output_cap = MARKER_RESERVE_BYTES + 24;
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        output_cap: Some(output_cap),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    match ReadHandler
        .invoke(inv, json!({ "path": "ordinary.txt", "limit": 1 }))
        .await
    {
        Ok(page) => {
            assert_eq!(
                page,
                "[line 1 exceeded the protection scan limit and was omitted; read on with offset=2]"
            );
            assert!(page.len() <= output_cap);
        },
        Err(ToolError::PrivacyBlocked { .. }) => {},
        Err(other) => panic!("expected a protected page or privacy block, got {other:?}"),
    }
}

#[tokio::test]
async fn u12_protected_read_combines_line_and_contiguous_recognizers() {
    let contents = concat!(
        "preface\nactivity-label\n",
        "sample entry for the fixture inventory\nrecord-label\n",
        "reference-card\nafterword\nreference-card\nappendix\n",
    );
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join("ordinary.txt"), contents).unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(
        r"^activity-label|sample entry for the fixture inventory\nrecord-label|reference-card",
    );
    let (decision, _) = privacy::evaluate_read_text(contents, &middleware, None);
    assert_eq!(decision.disposition, Disposition::Redacted);
    assert_eq!(
        decision.rules,
        [privacy::RuleCount {
            rule_id: "read_fixture".to_owned(),
            entity: privacy::EntityType::Regex,
            count: 4,
        }]
    );

    let inv = ToolInvocation {
        middleware: Some(&middleware),
        output_cap: Some(MARKER_RESERVE_BYTES + "[protected line omitted]\n".len()),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };
    let line_page = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
    assert_eq!(
        line_page,
        "[REDACTED:REGEX]\n[showing lines 2-2; the file continues, read on with offset=3]"
    );
    let contiguous_page = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
    let (body, marker) = contiguous_page.rsplit_once('\n').unwrap();
    assert_eq!(body, "[REDACTED:REGEX]");
    assert_eq!(
        marker,
        "[showing lines 3-3; the file continues, read on with offset=4]"
    );
    let shared_page = u12_protected_read_page(inv.clone(), 5, 1).await.unwrap();
    assert_eq!(
        shared_page,
        "[REDACTED:REGEX]\n[showing lines 5-5; the file continues, read on with offset=6]"
    );
    let repeated_page = u12_protected_read_page(inv, 7, 1).await.unwrap();
    assert_eq!(
        repeated_page,
        "[REDACTED:REGEX]\n[showing lines 7-7; the file continues, read on with offset=8]"
    );
}

#[test]
fn u12_protected_read_rejects_unsupported_credential_context() {
    let unsupported = usize::try_from(MAX_FILE_BYTES).unwrap() * 2 + 1;
    let err = credential_context(unsupported).unwrap_err();
    let ToolError::PrivacyBlocked { decision } = err else {
        panic!("expected a typed protection limit, got {err:?}");
    };
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
    assert!(credential_context("synthetic-label".len()).is_ok());
}

#[tokio::test]
async fn u12_protected_read_preserves_configured_block_rule() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        "preface\ncatalog-label\nafterword\n",
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [{
            "id": "catalog_rule",
            "kind": "regex",
            "pattern": "catalog-label",
            "action": "block"
        }]}
    }))
    .unwrap();
    let middleware = config.resolve(None);
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let err = u12_protected_read_page(inv, 2, 1).await.unwrap_err();
    let ToolError::PrivacyBlocked { decision } = err else {
        panic!("expected configured rule to block Read, got {err:?}");
    };
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Rule)
    );
    assert_eq!(
        decision.rules,
        [privacy::RuleCount {
            rule_id: "catalog_rule".to_owned(),
            entity: privacy::EntityType::Regex,
            count: 1,
        }]
    );
}

#[tokio::test]
async fn u12_protected_read_keeps_separately_paged_and_joined_source_lines() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        concat!(
            "first\nstamp-top\nstamp-bottom\nlabel index\n",
            "étiquette catalogue\nbadge-top\nbadge-bottom\nlast\n",
        ),
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(r"stamp-top\nstamp-bottom|badge-top\nbadge-bottom");
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let first = u12_protected_read_page(inv.clone(), 4, 1).await.unwrap();
    assert_eq!(
        first,
        "label index\n[showing lines 4-4; the file continues, read on with offset=5]"
    );
    let second = u12_protected_read_page(inv.clone(), 5, 1).await.unwrap();
    assert_eq!(
        second,
        "étiquette catalogue\n[showing lines 5-5; the file continues, read on with offset=6]"
    );
    let joined = u12_protected_read_page(inv.clone(), 4, 2).await.unwrap();
    assert_eq!(
        joined,
        "label index\nétiquette catalogue\n[showing lines 4-5; the file continues, read on with offset=6]"
    );
    for offset in [2, 6] {
        let affected = u12_protected_read_page(inv.clone(), offset, 1)
            .await
            .unwrap();
        let (body, _) = affected.rsplit_once('\n').unwrap();
        assert_eq!(body, "[REDACTED:REGEX]", "{offset}");
    }
}

#[tokio::test]
async fn u12_protected_read_composes_disjoint_policies_and_retains_safe_pages() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        "north gate\ntag:ticket-label\nmiddle note\nlabel:token-sample\nsouth gate\n",
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for("ticket-label");
    let redactor = read_redactor_for("token-sample");
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        redactor: Some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let middle = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
    assert_eq!(
        middle,
        "middle note\n[showing lines 3-3; the file continues, read on with offset=4]"
    );
    let joined = u12_protected_read_page(inv, 1, 5).await.unwrap();
    assert_eq!(
        joined,
        "north gate\ntag:[REDACTED:REGEX]\nmiddle note\nlabel:***\nsouth gate\n"
    );
}

#[tokio::test]
async fn u12_protected_read_retains_controls_around_overlapping_policies() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        "west gate\nleft-section shared-section right-section\neast gate\n",
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for("left-section shared-section");
    let redactor = read_redactor_for("shared-section right-section");
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        redactor: Some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let before = u12_protected_read_page(inv.clone(), 1, 1).await.unwrap();
    assert_eq!(
        before,
        "west gate\n[showing lines 1-1; the file continues, read on with offset=2]"
    );
    let after = u12_protected_read_page(inv.clone(), 3, 1).await.unwrap();
    assert_eq!(after, "east gate\n");
    let overlap = u12_protected_read_page(inv, 2, 1).await.unwrap();
    let (body, marker) = overlap.rsplit_once('\n').unwrap();
    assert_eq!(body, "[REDACTED:REGEX]");
    assert_eq!(
        marker,
        "[showing lines 2-2; the file continues, read on with offset=3]"
    );
}

#[rstest::rstest]
#[case::short(false)]
#[case::large(true)]
#[tokio::test]
async fn u12_protected_read_pages_ordinary_credential_only_files(#[case] large: bool) {
    use std::io::Write as _;

    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("ordinary.txt");
    let mut file = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    file.write_all("abcdefghijklmnXé\ndéjà\n".as_bytes())
        .unwrap();
    let filler_lines = if large {
        let filler = format!("{}\n", "a".repeat(8191));
        let lines = MAX_FILE_BYTES / u64::try_from(filler.len()).unwrap() + 1;
        for _ in 0..lines {
            file.write_all(filler.as_bytes()).unwrap();
        }
        lines
    } else {
        0
    };
    file.write_all("最後\n".as_bytes()).unwrap();
    drop(file.into_inner().unwrap());
    if large {
        assert!(std::fs::metadata(&path).unwrap().len() > MAX_FILE_BYTES);
    }

    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for("sample-label-unused");
    let cap = MARKER_RESERVE_BYTES + 16;
    let inv = ToolInvocation {
        output_cap: Some(cap),
        redactor: Some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let first = u12_protected_read_page(inv.clone(), 1, 1).await.unwrap();
    assert_eq!(
        first,
        "abcdefghijklmnX\n[line 1 truncated to its first 16 bytes; read on with offset=2]"
    );
    assert!(first.len() <= cap);
    let second = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
    assert_eq!(
        second,
        "déjà\n[showing lines 2-2; the file continues, read on with offset=3]"
    );
    let last = u12_protected_read_page(inv, filler_lines + 3, 1)
        .await
        .unwrap();
    assert_eq!(last, "最後\n");
}

#[tokio::test]
async fn u12_protected_read_refuses_unavailable_configured_context() {
    let tmp = tempfile::TempDir::new().unwrap();
    let line = "sample heading\n";
    let contents = line.repeat(privacy::MAX_PAYLOAD_BYTES / line.len() + 1);
    std::fs::write(tmp.path().join("ordinary.txt"), contents).unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(r"sample heading(?s:.*)end-of-handbook");
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        output_cap: Some(MARKER_RESERVE_BYTES + 24),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let err = u12_protected_read_page(inv, 1, 1).await.unwrap_err();
    let ToolError::PrivacyBlocked { decision } = err else {
        panic!("expected a typed protection limit, got {err:?}");
    };
    assert_eq!(
        decision.disposition,
        Disposition::Blocked(BlockReason::Limit)
    );
    assert!(decision.rules.is_empty());
}
