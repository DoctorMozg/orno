//! Reads that stay inside the roots, and what their errors reveal.

use super::*;

// File boundary regression tests
#[cfg(unix)]
#[rstest::rstest]
#[case::dangling("missing")]
#[case::cyclic("link")]
#[tokio::test]
async fn jailed_read_denies_static_symlinks(#[case] target: &str) {
    use crate::events::ToolDenialCode;
    use std::path::Path as LinkPath;

    let tmp = tempfile::TempDir::new().unwrap();
    let link = tmp.path().join("link");
    std::os::unix::fs::symlink(target, &link).unwrap();
    let roots = [Root::ro(tmp.path())];

    let err = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "link" }),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(
            err,
            ToolError::Denied {
                code: ToolDenialCode::Symlink,
                ..
            }
        ),
        "got {err:?}"
    );
    assert_eq!(std::fs::read_link(link).unwrap(), LinkPath::new(target));
}

#[tokio::test]
async fn jailed_read_rejects_regular_file_as_directory() {
    use crate::events::ToolDenialCode;

    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join("ordinary.txt"), "original").unwrap();
    let roots = [Root::ro(tmp.path())];

    let err = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "ordinary.txt/child.txt" }),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(
            err,
            ToolError::Denied {
                code: ToolDenialCode::InvalidPath,
                ..
            }
        ),
        "got {err:?}"
    );
}

fn read_with_worker_trace(
    inv: ToolInvocation<'_>,
    args: Value,
) -> (Result<String, ToolError>, String) {
    use std::cell::RefCell;
    use std::io::{Read as _, Seek as _};
    use tracing::dispatcher::DefaultGuard;

    thread_local! {
        static WORKER_TRACE: RefCell<Option<DefaultGuard>> = const { RefCell::new(None) };
    }

    let mut trace = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(trace.try_clone().unwrap())
        .finish();
    let dispatch = scoped_dispatch(subscriber);
    // Read and the jail both do filesystem work on Tokio's blocking threads.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .on_thread_start(move || {
            WORKER_TRACE.with(|guard| {
                *guard.borrow_mut() = Some(tracing::dispatcher::set_default(&dispatch));
            });
        })
        .on_thread_stop(|| WORKER_TRACE.with(|guard| drop(guard.borrow_mut().take())))
        .build()
        .unwrap();
    let result = runtime.block_on(ReadHandler.invoke(inv, args));
    drop(runtime);

    trace.rewind().unwrap();
    let mut logs = String::new();
    trace.read_to_string(&mut logs).unwrap();
    (result, logs)
}

#[rstest::rstest]
#[case::secret_only(false)]
#[case::pii(true)]
#[test]
fn jailed_read_protects_directory_diagnostic_and_trace(#[case] pii: bool) {
    const PRIVATE_DIRECTORY: &str = "synthetic-private-directory";
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join(PRIVATE_DIRECTORY)).unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for("never-matches-the-fixture");
    let redactor = read_redactor_for(PRIVATE_DIRECTORY);
    let mut inv = ToolInvocation::for_test_with_roots("call-1", &roots);
    inv.middleware = pii.then_some(&middleware);
    inv.redactor = (!pii).then_some(&redactor);

    let (result, logs) = read_with_worker_trace(inv, json!({ "path": PRIVATE_DIRECTORY }));
    let err = result.unwrap_err();

    assert!(
        matches!(
            err,
            ToolError::Recoverable {
                kind: RecoverableKind::InvalidData,
                ..
            }
        ),
        "got {err:?}"
    );
    assert!(logs.contains("read target is a directory"), "got {logs:?}");
    assert!(!logs.contains(PRIVATE_DIRECTORY));
    assert!(!err.to_string().contains(PRIVATE_DIRECTORY));
}

#[rstest::rstest]
#[case::unprotected(None)]
#[case::secret_only(Some(false))]
#[case::pii(Some(true))]
#[test]
fn jailed_read_offset_past_eof_traces_with_path_protection(#[case] pii: Option<bool>) {
    const FILE_NAME: &str = "synthetic-private-filename";
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join(FILE_NAME), "ordinary\n").unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for("never-matches-the-fixture");
    let redactor = read_redactor_for("another-synthetic-value");
    let inv = ToolInvocation {
        middleware: (pii == Some(true)).then_some(&middleware),
        redactor: (pii == Some(false)).then_some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let (result, logs) = read_with_worker_trace(inv, json!({ "path": FILE_NAME, "offset": 3 }));

    assert_eq!(
        result.unwrap(),
        "[offset 3 is past the end of the file, which has 1 lines]"
    );
    let offset_event = logs
        .lines()
        .find(|line| line.contains("offset past end of file"))
        .expect("missing worker event for offset past EOF");
    if pii.is_none() {
        assert!(offset_event.contains(FILE_NAME), "got {offset_event:?}");
    } else {
        assert!(!logs.contains(FILE_NAME), "got {logs:?}");
    }
}

#[cfg(unix)]
#[rstest::rstest]
#[case::secret_only(false)]
#[case::pii(true)]
#[tokio::test]
async fn jailed_read_checks_protected_canonical_filename(#[case] pii: bool) {
    const PRIVATE_NAME: &str = "synthetic-private-filename";
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join(PRIVATE_NAME), "ordinary text").unwrap();
    std::os::unix::fs::symlink(PRIVATE_NAME, tmp.path().join("ordinary.txt")).unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(PRIVATE_NAME);
    let redactor = read_redactor_for(PRIVATE_NAME);
    let inv = ToolInvocation {
        middleware: pii.then_some(&middleware),
        redactor: (!pii).then_some(&redactor),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let err = ReadHandler
        .invoke(inv, json!({ "path": "ordinary.txt" }))
        .await
        .expect_err("protected canonical identity must be refused");

    assert!(
        matches!(err, ToolError::PrivacyBlocked { .. }),
        "got {err:?}"
    );
    assert!(!err.to_string().contains(PRIVATE_NAME));
}

#[rstest::rstest]
#[case::secret_only(false)]
#[case::pii(true)]
#[tokio::test]
async fn jailed_read_protects_complete_line_before_truncating(#[case] pii: bool) {
    const PROTECTED: &str = "synthetic-private-content";
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        format!(
            "safe:{PROTECTED}{suffix}\nsafe:{benign}{suffix}\nnext\n",
            benign = "b".repeat(PROTECTED.len()),
            suffix = "x".repeat(30),
        ),
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for(PROTECTED);
    let redactor = read_redactor_for(PROTECTED);
    let cap = MARKER_RESERVE_BYTES + 15;
    let inv = ToolInvocation {
        middleware: pii.then_some(&middleware),
        redactor: (!pii).then_some(&redactor),
        output_cap: Some(cap),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let out = ReadHandler
        .invoke(inv.clone(), json!({ "path": "ordinary.txt", "limit": 1 }))
        .await
        .unwrap();
    let expected_line = if pii {
        "safe:[REDACTED:"
    } else {
        "safe:***xxxxxxx"
    };
    assert_eq!(
        out,
        format!("{expected_line}\n[line 1 truncated to its first 15 bytes; read on with offset=2]")
    );
    assert!(out.len() <= cap);

    let benign = ReadHandler
        .invoke(
            inv.clone(),
            json!({ "path": "ordinary.txt", "offset": 2, "limit": 1 }),
        )
        .await
        .unwrap();
    assert_eq!(benign.lines().next(), Some("safe:bbbbbbbbbb"));
    assert!(benign.contains("offset=3"), "got {benign:?}");
    assert!(benign.len() <= cap);

    let next = ReadHandler
        .invoke(
            inv,
            json!({ "path": "ordinary.txt", "offset": 3, "limit": 1 }),
        )
        .await
        .unwrap();
    assert_eq!(next, "next\n");
}

#[tokio::test]
async fn jailed_read_does_not_return_unscanned_oversized_line_prefix() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("ordinary.txt");
    let mut file = std::fs::File::create(path).unwrap();
    std::io::Write::write_all(&mut file, b"private-start").unwrap();
    file.set_len(MAX_FILE_BYTES).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(tmp.path().join("ordinary.txt"))
        .unwrap();
    std::io::Write::write_all(&mut file, b"private-end\nnext\n").unwrap();
    let roots = [Root::ro(tmp.path())];
    let middleware = read_privacy_for("private-start.*private-end");
    let inv = ToolInvocation {
        middleware: Some(&middleware),
        output_cap: Some(MARKER_RESERVE_BYTES + 20),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    for offset in [1, 2] {
        let result = ReadHandler
            .invoke(
                inv.clone(),
                json!({ "path": "ordinary.txt", "offset": offset, "limit": 1 }),
            )
            .await;
        match result {
            Ok(page) => {
                assert_eq!(
                    page,
                    format!(
                        "[line {offset} exceeded the protection scan limit and was omitted; read on with offset={}]",
                        offset + 1
                    )
                );
            },
            Err(ToolError::PrivacyBlocked { .. }) => {},
            Err(other) => panic!("expected an omitted page or privacy block, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn jailed_read_truncation_preserves_utf8_boundary() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join("ordinary.txt"), "abéc\nnext\n").unwrap();
    let roots = [Root::ro(tmp.path())];
    let inv = ToolInvocation {
        output_cap: Some(MARKER_RESERVE_BYTES + 3),
        ..ToolInvocation::for_test_with_roots("call-1", &roots)
    };

    let out = ReadHandler
        .invoke(inv, json!({ "path": "ordinary.txt" }))
        .await
        .unwrap();

    assert_eq!(out.lines().next(), Some("ab"));
    assert!(out.contains("offset=2"));
}

#[tokio::test]
async fn jailed_read_range_preserves_lossy_decoding_and_continuation() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(
        tmp.path().join("ordinary.txt"),
        b"first\nvalid\xffbytes\nthird\n",
    )
    .unwrap();
    let roots = [Root::ro(tmp.path())];
    let inv = ToolInvocation::for_test_with_roots("call-1", &roots);

    let out = ReadHandler
        .invoke(
            inv,
            json!({ "path": "ordinary.txt", "offset": 2, "limit": 1 }),
        )
        .await
        .unwrap();

    assert_eq!(
        out,
        "valid\u{fffd}bytes\n[showing lines 2-2; the file continues, read on with offset=3]"
    );
}

#[tokio::test]
async fn jailed_read_directory_stays_recoverable_without_protection() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::create_dir(tmp.path().join("ordinary-directory")).unwrap();
    let roots = [Root::ro(tmp.path())];

    let err = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "ordinary-directory" }),
        )
        .await
        .unwrap_err();

    assert!(
        matches!(
            err,
            ToolError::Recoverable {
                kind: RecoverableKind::InvalidData,
                ..
            }
        ),
        "got {err:?}"
    );
}
