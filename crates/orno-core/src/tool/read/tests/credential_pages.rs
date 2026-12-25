//! Pages that end inside a credential.

use super::*;

#[rstest::rstest]
#[case::eof("")]
#[case::continuation("\nnext\n")]
#[tokio::test]
async fn review_0079_credential_page_keeps_the_safe_suffix(#[case] following: &str) {
    let tmp = tempfile::TempDir::new().unwrap();
    let label = "fixture-registration-label";
    let source = format!("before\n{} inventory café{following}", [label; 5].join(" "));
    std::fs::write(tmp.path().join("ordinary.txt"), source).unwrap();
    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for(label);
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        output_cap: Some(MARKER_RESERVE_BYTES + "*** *** *** *** *** inventory café\n".len()),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let out = u12_protected_read_page(inv.clone(), 2, 1).await.unwrap();
    if following.is_empty() {
        assert_eq!(out, "*** *** *** *** *** inventory café");
    } else {
        assert_eq!(
            out,
            "*** *** *** *** *** inventory café\n[showing lines 2-2; the file continues, read on with offset=3]"
        );
        assert_eq!(u12_protected_read_page(inv, 3, 1).await.unwrap(), "next\n");
    }
}

#[tokio::test]
async fn review_0079_credential_page_only_truncates_rendered_overflow() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        "tag fixture-registration-label catalog\nnext\n",
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for("fixture-registration-label");
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        output_cap: Some(MARKER_RESERVE_BYTES + 10),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    assert_eq!(
        u12_protected_read_page(inv.clone(), 1, 1).await.unwrap(),
        "tag *** ca\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
    );
    let plain = ToolInvocation {
        redactor: None,
        ..inv
    };
    assert_eq!(
        u12_protected_read_page(plain.clone(), 1, 1).await.unwrap(),
        "tag fixtur\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
    );
    assert_eq!(
        u12_protected_read_page(plain, 2, 1).await.unwrap(),
        "next\n"
    );
}

#[tokio::test]
async fn review_0079_credential_page_blocks_an_unsettled_line_at_the_scan_limit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("ordinary.txt");
    std::fs::write(&path, vec![b'a'; byte_budget(None) + 1]).unwrap();
    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for("aaaa");
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        output_cap: Some(MARKER_RESERVE_BYTES + 8),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let result = u12_protected_read_page(inv, 1, 1).await;
    assert_review_0079_protection_limit(&result);
}

#[rstest::rstest]
#[case::settled_prefix(
    "ready\n",
    "[showing lines 1-1; the file continues, read on with offset=2]"
)]
#[case::truncated_first("", "[line 1 truncated to its first 8 bytes; read on with offset=2]")]
#[tokio::test]
async fn credential_page_returns_settled_text_at_scan_limit(
    #[case] header: &str,
    #[case] marker: &str,
) {
    let tmp = tempfile::TempDir::new().unwrap();
    let mut source = Vec::from(header);
    source.resize(byte_budget(None) + 1, b'z');
    std::fs::write(tmp.path().join("ordinary.txt"), source).unwrap();
    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for("fixture-label");
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        output_cap: Some(MARKER_RESERVE_BYTES + 8),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let result = ReadHandler
        .invoke(inv, json!({ "path": "ordinary.txt" }))
        .await
        .unwrap();
    let body = if header.is_empty() {
        "zzzzzzzz\n"
    } else {
        header
    };
    assert_eq!(result, format!("{body}{marker}"));
}

#[tokio::test]
async fn credential_page_continues_at_default_scan_limit() {
    let tmp = tempfile::TempDir::new().unwrap();
    let line = "ordinary\n";
    let lines = byte_budget(None) / line.len();
    std::fs::write(tmp.path().join("ordinary.txt"), line.repeat(lines + 1)).unwrap();
    let roots = [Root::ro(tmp.path())];
    let redactor = read_redactor_for("fixture-label");
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let result = ReadHandler
        .invoke(inv.clone(), json!({ "path": "ordinary.txt" }))
        .await
        .unwrap();
    let next = u64::try_from(lines + 1).unwrap();
    let marker =
        format!("[showing lines 1-{lines}; the file continues, read on with offset={next}]");
    assert!(result.ends_with(&marker));
    assert_eq!(result.lines().count(), lines + 1);
    assert_eq!(u12_protected_read_page(inv, next, 1).await.unwrap(), line);
}

fn assert_review_0079_protection_limit(result: &Result<String, ToolError>) {
    assert!(
        matches!(
            result,
            Err(ToolError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Limit),
                    ..
                }
            })
        ),
        "expected a typed protection limit, got {result:?}"
    );
}

fn render_review_0079_credential_page(page: &CredentialPage) -> Result<String, ToolError> {
    let window = Window {
        first_line: 3,
        max_lines: Some(1),
        max_bytes: 80,
    };
    crate::events::Redactor::default()
        .with_snapshot(|secrets| render_credentials(page, window, secrets))
}

#[rstest::rstest]
#[case::valid("aé界z".as_bytes(), 1..6, "é界")]
#[case::lossy(b"a\xff\xc3\xa9\xf0\x9f!", 1..6, "\u{fffd}é\u{fffd}")]
fn review_0079_credential_page_decodes_complete_units(
    #[case] bytes: &[u8],
    #[case] selected: Range<usize>,
    #[case] expected: &str,
) {
    let page = CredentialPage {
        bytes: bytes.to_vec(),
        selected,
        start_of_file: true,
        end_of_file: true,
        end: WindowEnd::Eof,
    };
    assert_eq!(render_review_0079_credential_page(&page).unwrap(), expected);
}

#[rstest::rstest]
#[case::split_scalar_at_start("aéwxyz".as_bytes(), 2..3)]
#[case::split_scalar_at_end("abcézwx".as_bytes(), 0..4)]
#[case::split_malformed_unit(b"a\xf0\x9fxyz", 2..3)]
fn review_0079_credential_page_rejects_split_decoded_units(
    #[case] bytes: &[u8],
    #[case] selected: Range<usize>,
) {
    let page = CredentialPage {
        bytes: bytes.to_vec(),
        selected,
        start_of_file: true,
        end_of_file: true,
        end: WindowEnd::Eof,
    };
    assert_review_0079_protection_limit(&render_review_0079_credential_page(&page));
}

#[test]
fn review_0079_credential_page_handles_empty_eof() {
    let page = CredentialPage {
        bytes: b"before\n".to_vec(),
        selected: 7..7,
        start_of_file: true,
        end_of_file: true,
        end: WindowEnd::Eof,
    };
    assert_eq!(render_review_0079_credential_page(&page).unwrap(), "");
}

#[test]
fn review_0079_credential_page_rejects_empty_continuation() {
    let page = CredentialPage {
        bytes: b"next\n".to_vec(),
        selected: 0..0,
        start_of_file: true,
        end_of_file: false,
        end: WindowEnd::More,
    };
    assert_review_0079_protection_limit(&render_review_0079_credential_page(&page));
}

#[test]
fn review_0079_credential_page_keeps_a_progressing_continuation() {
    let page = CredentialPage {
        bytes: "café\nnext\n".as_bytes().to_vec(),
        selected: 0..6,
        start_of_file: true,
        end_of_file: false,
        end: WindowEnd::More,
    };
    assert_eq!(
        render_review_0079_credential_page(&page).unwrap(),
        "café\n[showing lines 3-3; the file continues, read on with offset=4]"
    );
}
