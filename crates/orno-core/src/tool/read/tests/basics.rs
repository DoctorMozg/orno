//! Arguments, missing files and roots.

use super::*;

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
