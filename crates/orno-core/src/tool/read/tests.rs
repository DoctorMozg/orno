use super::*;
use crate::error::RecoverableKind;
use crate::pipeline::Root;
use serde_json::json;

#[tokio::test]
async fn reads_existing_file() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("file.txt");
    let contents = "line one\nline two\n";
    std::fs::write(&path, contents).unwrap();

    let roots = vec![Root::rw(tmp.path())];
    let handler = ReadHandler;
    let args = json!({ "path": path.to_str().unwrap() });
    let out = handler
        .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
        .await
        .unwrap();
    assert_eq!(out, contents);
}

#[tokio::test]
async fn missing_path_arg_returns_invalid_args() {
    let handler = ReadHandler;
    let err = handler
        .invoke(ToolInvocation::for_test("call-1"), json!({}))
        .await
        .unwrap_err();
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "Read");
            assert!(message.contains("path"), "unexpected message: {message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[test]
fn schema_contains_expected_fields() {
    let schema = ReadHandler.schema();

    assert_eq!(
        schema["type"].as_str(),
        Some("object"),
        "schema root must be an object: {schema}"
    );

    let properties = schema["properties"]
        .as_object()
        .expect("schema must expose a properties object");
    for field in ["path", "offset", "limit"] {
        assert!(
            properties.contains_key(field),
            "properties missing {field}: {schema}"
        );
    }

    let required: Vec<&str> = schema["required"]
        .as_array()
        .expect("schema must expose a required array")
        .iter()
        .map(|v| v.as_str().expect("required entries are strings"))
        .collect();
    assert!(
        required.contains(&"path"),
        "`path` must be required: {required:?}"
    );
}

#[tokio::test]
async fn nonexistent_file_returns_recoverable_not_found() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().join("does-not-exist.txt");
    let roots = vec![Root::rw(tmp.path())];
    let handler = ReadHandler;
    let args = json!({ "path": path.to_str().unwrap() });
    let err = handler
        .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
        .await
        .unwrap_err();
    match err {
        ToolError::Recoverable { name, kind, .. } => {
            assert_eq!(name, "Read");
            assert_eq!(kind, RecoverableKind::NotFound);
        },
        other => panic!("expected Recoverable, got {other:?}"),
    }
}

#[tokio::test]
async fn empty_roots_returns_denied() {
    let handler = ReadHandler;
    let args = json!({ "path": "/etc/passwd" });
    let err = handler
        .invoke(ToolInvocation::for_test("call-1"), args)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ToolError::Denied { .. }),
        "expected Denied when roots is empty, got {err:?}"
    );
}

#[tokio::test]
async fn relative_path_reads_root_copy_not_cwd_copy() {
    // The test cwd (the crate dir) also contains a Cargo.toml.
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join("Cargo.toml"), "root copy").unwrap();
    let roots = vec![Root::rw(tmp.path())];
    let out = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "Cargo.toml" }),
        )
        .await
        .unwrap();
    assert_eq!(out, "root copy");
}

#[tokio::test]
async fn invalid_utf8_is_decoded_lossily() {
    let tmp = tempfile::TempDir::new().unwrap();
    std::fs::write(tmp.path().join("bin.txt"), b"ok\xff\xfeend").unwrap();
    let roots = vec![Root::rw(tmp.path())];
    let out = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "bin.txt" }),
        )
        .await
        .unwrap();
    assert_eq!(out, "ok\u{fffd}\u{fffd}end");
}

#[cfg(unix)]
#[tokio::test]
async fn fifo_is_rejected_instead_of_hanging() {
    let tmp = tempfile::TempDir::new().unwrap();
    let fifo = tmp.path().join("pipe");
    assert!(
        std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let roots = vec![Root::rw(tmp.path())];
    let call = ReadHandler.invoke(
        ToolInvocation::for_test_with_roots("call-1", &roots),
        json!({ "path": "pipe" }),
    );
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), call)
        .await
        .expect("Read must not block on a FIFO")
        .unwrap_err();
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[tokio::test]
async fn reads_a_file_inside_a_later_root() {
    let first = tempfile::TempDir::new().unwrap();
    let second = tempfile::TempDir::new().unwrap();
    let path = second.path().join("doc.txt");
    std::fs::write(&path, "from second root").unwrap();
    let roots = vec![Root::rw(first.path()), Root::rw(second.path())];

    let out = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": path.to_str().unwrap() }),
        )
        .await
        .unwrap();

    assert_eq!(out, "from second root");
}

#[tokio::test]
async fn reads_a_file_inside_a_read_only_root() {
    let rw = tempfile::TempDir::new().unwrap();
    let ro = tempfile::TempDir::new().unwrap();
    let path = ro.path().join("doc.txt");
    std::fs::write(&path, "from ro root").unwrap();
    let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];

    let out = ReadHandler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": path.to_str().unwrap() }),
        )
        .await
        .expect("an ro root is readable");

    assert_eq!(out, "from ro root");
}

mod paging {
    use super::*;

    const TEN_LINES: &str = "l1\nl2\nl3\nl4\nl5\nl6\nl7\nl8\nl9\nl10\n";

    fn numbered_lines(count: u32, prefix: &str) -> String {
        (1..=count).fold(String::new(), |mut out, i| {
            let _ = writeln!(out, "{prefix}{i}");
            out
        })
    }

    struct Fixture {
        _tmp: tempfile::TempDir,
        roots: Vec<Root>,
    }

    fn fixture(contents: &str) -> Fixture {
        let tmp = tempfile::TempDir::new().unwrap();
        std::fs::write(tmp.path().join("f.txt"), contents).unwrap();
        let roots = vec![Root::rw(tmp.path())];
        Fixture { _tmp: tmp, roots }
    }

    async fn read(
        fx: &Fixture,
        output_cap: Option<usize>,
        args: Value,
    ) -> Result<String, ToolError> {
        let mut args = args;
        args["path"] = json!("f.txt");
        let inv = ToolInvocation {
            output_cap,
            ..ToolInvocation::for_test_with_roots("call-1", &fx.roots)
        };
        ReadHandler.invoke(inv, args).await
    }

    /// Follow continuation markers from line 1, returning the pages.
    async fn read_all_pages(fx: &Fixture, output_cap: usize, limit: Option<u64>) -> Vec<String> {
        let marker = regex::Regex::new(r"\[.*read on with offset=(\d+)\]$").unwrap();
        let mut pages = Vec::new();
        let mut offset = 1;
        loop {
            let mut args = json!({ "offset": offset });
            if let Some(limit) = limit {
                args["limit"] = json!(limit);
            }
            let out = read(fx, Some(output_cap), args).await.unwrap();
            let Some(caps) = marker.captures(&out) else {
                pages.push(out);
                return pages;
            };
            offset = caps[1].parse().unwrap();
            let marker_start = caps.get(0).unwrap().start();
            pages.push(out[..marker_start].to_string());
            assert!(pages.len() < 100, "paging did not terminate");
        }
    }

    #[tokio::test]
    async fn window_returns_requested_lines_and_names_next_offset() {
        let fx = fixture(TEN_LINES);
        let out = read(&fx, None, json!({ "offset": 3, "limit": 2 }))
            .await
            .unwrap();
        assert_eq!(
            out,
            "l3\nl4\n[showing lines 3-4; the file continues, read on with offset=5]"
        );
    }

    #[rstest::rstest]
    #[case::limit_ends_at_eof(json!({ "offset": 9, "limit": 2 }), "l9\nl10\n")]
    #[case::limit_past_eof(json!({ "offset": 9, "limit": 50 }), "l9\nl10\n")]
    #[case::offset_only(json!({ "offset": 10 }), "l10\n")]
    #[tokio::test]
    async fn window_reaching_eof_has_no_marker(#[case] args: Value, #[case] expected: &str) {
        let fx = fixture(TEN_LINES);
        assert_eq!(read(&fx, None, args).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn last_line_without_newline_is_returned() {
        let fx = fixture("a\nb");
        let out = read(&fx, None, json!({ "offset": 2 })).await.unwrap();
        assert_eq!(out, "b");
    }

    #[rstest::rstest]
    #[case::past_end(json!({ "offset": 12 }), "[offset 12 is past the end of the file, which has 10 lines]")]
    #[case::just_past_end(json!({ "offset": 11 }), "")]
    #[tokio::test]
    async fn offset_beyond_last_line(#[case] args: Value, #[case] expected: &str) {
        let fx = fixture(TEN_LINES);
        assert_eq!(read(&fx, None, args).await.unwrap(), expected);
    }

    #[rstest::rstest]
    #[case::zero_offset(json!({ "offset": 0 }), "offset")]
    #[case::zero_limit(json!({ "limit": 0 }), "limit")]
    #[case::negative_offset(json!({ "offset": -1 }), "invalid value")]
    #[tokio::test]
    async fn invalid_window_is_rejected(#[case] args: Value, #[case] needle: &str) {
        let fx = fixture(TEN_LINES);
        match read(&fx, None, args).await.unwrap_err() {
            ToolError::InvalidArgs { message, .. } => {
                assert!(message.contains(needle), "unexpected message: {message}");
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn output_cap_splits_at_line_boundaries_and_pages_rebuild_the_file() {
        let contents = numbered_lines(200, "line number ");
        let fx = fixture(&contents);
        let cap = MARKER_RESERVE_BYTES + 300;

        let pages = read_all_pages(&fx, cap, None).await;

        assert!(
            pages.len() > 5,
            "expected several pages, got {}",
            pages.len()
        );
        for page in &pages {
            assert!(page.len() <= 300, "page over budget: {} bytes", page.len());
            assert!(
                page.ends_with('\n'),
                "page must end on a line boundary: {page:?}"
            );
        }
        assert_eq!(pages.concat(), contents);
    }

    #[tokio::test]
    async fn limit_and_output_cap_together_rebuild_the_file() {
        let contents = numbered_lines(50, "");
        let fx = fixture(&contents);
        let pages = read_all_pages(&fx, MARKER_RESERVE_BYTES + 1000, Some(7)).await;
        assert_eq!(pages.len(), 8);
        assert_eq!(pages.concat(), contents);
    }

    #[tokio::test]
    async fn line_longer_than_budget_returns_its_head_and_skips_past_it() {
        let fx = fixture(&format!("{}\nnext\n", "x".repeat(50)));
        let cap = MARKER_RESERVE_BYTES + 10;

        let first = read(&fx, Some(cap), json!({})).await.unwrap();
        assert_eq!(
            first,
            "xxxxxxxxxx\n[line 1 truncated to its first 10 bytes; read on with offset=2]"
        );
        let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
        assert_eq!(second, "next\n");
    }

    #[tokio::test]
    async fn line_overflowing_only_by_its_newline_does_not_skip_the_next_line() {
        let fx = fixture("0123456789\nnext\n");
        let cap = MARKER_RESERVE_BYTES + 10;

        let first = read(&fx, Some(cap), json!({})).await.unwrap();
        assert!(
            first.starts_with("0123456789\n[line 1 truncated"),
            "got {first:?}"
        );
        let second = read(&fx, Some(cap), json!({ "offset": 2 })).await.unwrap();
        assert_eq!(second, "next\n");
    }

    #[tokio::test]
    async fn dropped_final_line_still_gets_a_marker() {
        let fx = fixture("short\na-much-longer-final-line\n");
        let out = read(&fx, Some(MARKER_RESERVE_BYTES + 10), json!({}))
            .await
            .unwrap();
        assert_eq!(
            out,
            "short\n[showing lines 1-1; the file continues, read on with offset=2]"
        );
    }

    #[tokio::test]
    async fn no_cap_and_no_window_returns_whole_file() {
        let fx = fixture(TEN_LINES);
        assert_eq!(read(&fx, None, json!({})).await.unwrap(), TEN_LINES);
    }
}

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

fn read_privacy_for(pattern: &str) -> crate::middleware::ResolvedMiddleware {
    let config: crate::middleware::MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [{
            "id": "read_fixture",
            "kind": "regex",
            "pattern": pattern,
            "action": "redact"
        }]}
    }))
    .unwrap();
    config.resolve(None)
}

fn read_redactor_for(value: &str) -> crate::events::Redactor {
    crate::events::Redactor::new(&std::collections::BTreeMap::from([(
        "SYNTHETIC_VALUE".to_owned(),
        value.to_owned(),
    )]))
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
    let dispatch = tracing::Dispatch::new(subscriber);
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

// U12 contiguous protection tests begin.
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
    let (sanitized, omitted, continuation) = if continued {
        (
            " with ordinary text".to_owned(),
            "[protected line omitted]",
            "[showing lines 3-3; the file continues, read on with offset=4]",
        )
    } else {
        (
            format!("before\npublic:{replacement}"),
            "before\n[protected line omitted]",
            "[showing lines 1-2; the file continues, read on with offset=3]",
        )
    };
    let (body, marker) = page
        .rsplit_once('\n')
        .expect("a page and a continuation marker");
    assert_eq!(marker, continuation);
    assert!(body == sanitized || body == omitted, "got {page:?}");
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
// U12 contiguous protection tests end.
// U12 protected Read repair tests begin.

async fn u12_protected_read_page(
    invocation: ToolInvocation<'_>,
    offset: u64,
    limit: u64,
) -> Result<String, ToolError> {
    ReadHandler
        .invoke(
            invocation,
            json!({ "path": "ordinary.txt", "offset": offset, "limit": limit }),
        )
        .await
}

// U12 protected Read repair candidate-only tests begin.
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
    assert!(matches!(
        body,
        "[REDACTED:REGEX]" | "[protected line omitted]"
    ));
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
// U12 protected Read repair candidate-only tests end.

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
        assert!(matches!(
            body,
            "[REDACTED:REGEX]" | "[protected line omitted]"
        ));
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
    assert!(matches!(
        body,
        "[REDACTED:REGEX]" | "***" | "[protected line omitted]"
    ));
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
// U12 protected Read repair tests end.

// U12 review-0079 credential paging tests begin.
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
// U12 review-0079 credential paging tests end.
