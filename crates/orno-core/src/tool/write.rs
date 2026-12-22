//! `Write` tool — write a file. Requires `allow_mutations`.

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{CommitIdentity, Mutation, mutate_file};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct WriteArgs {
    #[schemars(description = "File path to write.")]
    path: String,
    #[schemars(description = "Content to write.")]
    content: String,
}

#[derive(Debug, Default, Clone)]
pub struct WriteHandler;

#[async_trait]
impl ToolHandler for WriteHandler {
    fn name(&self) -> &str {
        "Write"
    }
    fn description(&self) -> &str {
        "Write content to a file at the given path, overwriting if it exists."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(WriteArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::Mutations
    }

    fn requires_jail(&self) -> bool {
        true
    }

    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        vec!["/path".into()]
    }

    #[instrument(skip(self, args), fields(tool.name = "Write", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        Self::write(&inv, args, CommitIdentity::Observed).await
    }
}

impl WriteHandler {
    #[cfg(all(test, unix))]
    async fn invoke_with_identity_mismatch(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
    ) -> Result<String, ToolError> {
        Self::write(&inv, args, CommitIdentity::Mismatch).await
    }

    async fn write(
        inv: &ToolInvocation<'_>,
        args: Value,
        identity: CommitIdentity,
    ) -> Result<String, ToolError> {
        let WriteArgs { path, content } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: "Write".to_string(),
                message: e.to_string(),
            })?;

        let bytes = content.len();
        let target = mutate_file(inv, path, Mutation::Write, identity, move |_, _| {
            Ok(content.into_bytes())
        })
        .await?;
        let target_name = target.display();
        debug!(file.path = %target_name, file.bytes = bytes, call_id = %inv.call_id, "wrote file");
        Ok(format!("Wrote {bytes} bytes to {target_name}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::ToolDenialCode;
    use crate::pipeline::Root;

    use serde_json::json;
    use tempfile::TempDir;

    #[tokio::test]
    async fn writes_new_file() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("out.txt");
        let roots = vec![Root::rw(tmp.path())];
        let handler = WriteHandler;

        let result = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap(), "content": "hello" }),
            )
            .await
            .expect("write succeeds");

        assert!(result.contains("5 bytes"));
        let written = std::fs::read_to_string(&path).expect("read back");
        assert_eq!(written, "hello");
    }

    #[tokio::test]
    async fn overwrites_existing_file() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("out.txt");
        std::fs::write(&path, "old").expect("seed file");
        let roots = vec![Root::rw(tmp.path())];

        let handler = WriteHandler;
        handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap(), "content": "new content" }),
            )
            .await
            .expect("overwrite succeeds");

        let written = std::fs::read_to_string(&path).expect("read back");
        assert_eq!(written, "new content");
    }

    #[tokio::test]
    async fn missing_path_returns_invalid_args() {
        let handler = WriteHandler;
        let err = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "content": "x" }),
            )
            .await
            .expect_err("missing path must fail");

        match err {
            ToolError::InvalidArgs { name, .. } => assert_eq!(name, "Write"),
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = WriteHandler.schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["path", "content"] {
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
        for field in ["path", "content"] {
            assert!(
                required.contains(&field),
                "`{field}` must be required: {required:?}"
            );
        }
    }

    #[tokio::test]
    async fn creates_parent_directories() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("subdir").join("nested").join("file.txt");
        let roots = vec![Root::rw(tmp.path())];
        let handler = WriteHandler;

        handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": path.to_str().unwrap(), "content": "deep" }),
            )
            .await
            .expect("write with nested parents succeeds");

        let written = std::fs::read_to_string(&path).expect("read back");
        assert_eq!(written, "deep");
    }

    #[tokio::test]
    async fn write_jail_does_not_create_dirs_outside_root() {
        // F1 regression: `create_dir_all` must NOT fire on the raw path before
        // jail_path runs. An LLM attempting to write outside the root must get
        // `Denied` WITHOUT any side-effects (no dirs created outside root).
        let root = TempDir::new().expect("create root");
        let outside = TempDir::new().expect("create outside");
        // Target is under `outside` dir, which is outside `root`
        let evil_path = outside.path().join("injected").join("evil.txt");
        let roots = vec![Root::rw(root.path())];
        let handler = WriteHandler;

        let err = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": evil_path.to_str().unwrap(), "content": "evil" }),
            )
            .await
            .expect_err("write outside root must fail");

        // Jail must fire BEFORE any mkdir
        assert!(
            matches!(err, ToolError::Denied { .. }),
            "expected Denied, got {err:?}",
        );
        // No side-effects: the injected/ dir must NOT have been created
        assert!(
            !outside.path().join("injected").exists(),
            "create_dir_all must not have run before the jail check",
        );
    }

    #[tokio::test]
    async fn write_creates_nested_dirs_inside_root() {
        // When the path is inside the root but parent dirs don't exist,
        // write must create them after the jail check succeeds.
        let root = TempDir::new().expect("create root");
        let nested = root.path().join("a").join("b").join("c").join("file.txt");
        let roots = vec![Root::rw(root.path())];
        let handler = WriteHandler;

        handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": nested.to_str().unwrap(), "content": "ok" }),
            )
            .await
            .expect("nested write inside root must succeed");

        let written = std::fs::read_to_string(&nested).expect("read back");
        assert_eq!(written, "ok");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn write_under_escaping_symlink_is_denied_and_creates_nothing() {
        let root = TempDir::new().expect("create root");
        let outside = TempDir::new().expect("create outside");
        std::os::unix::fs::symlink(outside.path(), root.path().join("link")).expect("symlink");
        let roots = vec![Root::rw(root.path())];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "link/sub/new.txt", "content": "evil" }),
            )
            .await
            .expect_err("symlink escape must be denied");

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
        assert_eq!(
            std::fs::read_dir(outside.path()).unwrap().count(),
            0,
            "nothing may be created outside the root",
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn overwrite_keeps_executable_mode() {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("run.sh");
        std::fs::write(&path, "#!/bin/sh\n").expect("seed");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let roots = vec![Root::rw(tmp.path())];

        WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "run.sh", "content": "#!/bin/sh\necho hi\n" }),
            )
            .await
            .expect("overwrite succeeds");

        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
    }

    #[tokio::test]
    async fn writes_inside_a_later_root_and_denies_outside_all_roots() {
        let first = TempDir::new().unwrap();
        let second = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let roots = vec![Root::rw(first.path()), Root::rw(second.path())];
        let inside = second.path().join("out.txt");
        let escaped = outside.path().join("out.txt");

        WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": inside.to_str().unwrap(), "content": "ok" }),
            )
            .await
            .unwrap();
        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-2", &roots),
                json!({ "path": escaped.to_str().unwrap(), "content": "no" }),
            )
            .await
            .unwrap_err();

        assert_eq!(std::fs::read_to_string(&inside).unwrap(), "ok");
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
        assert!(!escaped.exists());
    }

    #[rstest::rstest]
    #[case::overwrite_existing("doc.txt")]
    #[case::create_new("new.txt")]
    #[case::create_with_parents("sub/dir/new.txt")]
    #[tokio::test]
    async fn write_into_a_read_only_root_is_denied_and_changes_nothing(#[case] rel: &str) {
        let rw = TempDir::new().unwrap();
        let ro = TempDir::new().unwrap();
        std::fs::write(ro.path().join("doc.txt"), "original").unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];
        let target = ro.path().join(rel);

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": target.to_str().unwrap(), "content": "changed" }),
            )
            .await
            .expect_err("an ro root is not writable");

        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::ReadOnlyRoot,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(
            std::fs::read_to_string(ro.path().join("doc.txt")).unwrap(),
            "original"
        );
        let entries: Vec<_> = std::fs::read_dir(ro.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("doc.txt")]);
    }

    #[tokio::test]
    async fn write_into_the_rw_root_still_works_beside_a_read_only_root() {
        let rw = TempDir::new().unwrap();
        let ro = TempDir::new().unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];
        let target = rw.path().join("out.txt");

        WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": target.to_str().unwrap(), "content": "ok" }),
            )
            .await
            .expect("the rw root is writable");

        assert_eq!(std::fs::read_to_string(&target).unwrap(), "ok");
    }

    fn assert_read_only_root(err: &ToolError) {
        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::ReadOnlyRoot,
                    ..
                }
            ),
            "got {err:?}"
        );
    }

    fn entries(dir: &std::path::Path) -> Vec<std::ffi::OsString> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect()
    }

    #[tokio::test]
    async fn write_relative_path_into_an_ro_root_nested_in_the_first_root_is_denied() {
        let rw = TempDir::new().unwrap();
        let vendor = rw.path().join("vendor");
        std::fs::create_dir(&vendor).unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(&vendor)];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "vendor/new.txt", "content": "x" }),
            )
            .await
            .expect_err("the nested ro root decides, even for a relative path");

        assert_read_only_root(&err);
        assert!(entries(&vendor).is_empty());
    }

    #[tokio::test]
    async fn write_into_an_rw_root_nested_in_a_read_only_root_succeeds() {
        let rw = TempDir::new().unwrap();
        let ro = TempDir::new().unwrap();
        let gen_dir = ro.path().join("gen");
        std::fs::create_dir(&gen_dir).unwrap();
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path()), Root::rw(&gen_dir)];
        let target = gen_dir.join("out.txt");

        WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": target.to_str().unwrap(), "content": "ok" }),
            )
            .await
            .expect("the nested rw root is the most specific one");

        assert_eq!(std::fs::read_to_string(&target).unwrap(), "ok");
    }

    #[tokio::test]
    async fn path_guard_write_cannot_create_a_missing_rw_root_inside_an_ro_root() {
        let d = TempDir::new().unwrap();
        let vendor = d.path().join("vendor");
        std::fs::create_dir(&vendor).unwrap();
        let missing_gen = vendor.join("gen");
        let roots = vec![
            Root::rw(d.path()),
            Root::ro(&vendor),
            Root::rw(&missing_gen),
        ];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": missing_gen.join("x.txt").to_str().unwrap(), "content": "x" }),
            )
            .await
            .expect_err("a missing rw root decides nothing; the ro root around it does");

        assert_read_only_root(&err);
        assert!(!missing_gen.exists());
        assert!(entries(&vendor).is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn path_guard_write_cannot_fill_a_dangling_ro_root_through_its_target() {
        let d = TempDir::new().unwrap();
        let vendor = d.path().join("vendor");
        let gen_dir = d.path().join("gen");
        std::os::unix::fs::symlink(&gen_dir, &vendor).unwrap();
        let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": gen_dir.join("x.txt").to_str().unwrap(), "content": "x" }),
            )
            .await
            .expect_err("the link target belongs to the ro root");

        assert_read_only_root(&err);
        assert!(!gen_dir.exists());
    }

    // File boundary regression tests
    #[cfg(unix)]
    #[rstest::rstest]
    #[case::dangling_ancestor("missing", "link/child.txt")]
    #[case::cyclic("link", "link")]
    #[tokio::test]
    async fn jailed_write_denies_static_symlinks(
        #[case] link_target: &str,
        #[case] requested: &str,
    ) {
        let tmp = TempDir::new().unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(link_target, &link).unwrap();
        let roots = [Root::rw(tmp.path())];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": requested, "content": "updated" }),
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
        assert_eq!(
            std::fs::read_link(link).unwrap(),
            std::path::Path::new(link_target)
        );
        assert_eq!(entries(tmp.path()).len(), 1);
    }

    #[tokio::test]
    async fn jailed_write_rejects_regular_file_as_directory() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("ordinary.txt");
        std::fs::write(&file, "original").unwrap();
        let roots = [Root::rw(tmp.path())];

        let err = WriteHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "ordinary.txt/child.txt", "content": "updated" }),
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
        assert_eq!(std::fs::read_to_string(file).unwrap(), "original");
        assert_eq!(entries(tmp.path()).len(), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn write_unix_commit_identity_refuses_mismatch_and_commits_matching_target() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let source = root.join("source.txt");
        let outside = tmp.path().join("sentinel.txt");
        std::fs::write(&source, "original").unwrap();
        std::fs::write(&outside, "sentinel").unwrap();
        let roots = [Root::rw(&root)];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);
        let args = json!({ "path": "source.txt", "content": "updated" });

        let err = WriteHandler
            .invoke_with_identity_mismatch(inv.clone(), args.clone())
            .await
            .unwrap_err();

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
        assert_eq!(std::fs::read_to_string(&source).unwrap(), "original");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "sentinel");
        assert_eq!(entries(&root), [std::ffi::OsString::from("source.txt")]);

        WriteHandler.invoke(inv, args).await.unwrap();
        assert_eq!(std::fs::read_to_string(&source).unwrap(), "updated");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "sentinel");
        assert_eq!(entries(&root), [std::ffi::OsString::from("source.txt")]);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn write_windows_file_mutations_commit_in_rw_and_preserve_ro_sentinel() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("root");
        let ro = root.join("vendor");
        std::fs::create_dir_all(&ro).unwrap();
        let sentinel = ro.join("sentinel.txt");
        let outside = tmp.path().join("outside.txt");
        std::fs::write(&sentinel, "original").unwrap();
        std::fs::write(&outside, "outside sentinel").unwrap();
        let roots = [Root::rw(&root), Root::ro(&ro)];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);

        let err = WriteHandler
            .invoke(
                inv.clone(),
                json!({ "path": "vendor/sentinel.txt", "content": "updated" }),
            )
            .await
            .unwrap_err();
        assert_read_only_root(&err);
        let err = WriteHandler
            .invoke(
                inv.clone(),
                json!({ "path": outside.to_str().unwrap(), "content": "updated" }),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::OutsideRoots,
                    ..
                }
            ),
            "got {err:?}"
        );
        WriteHandler
            .invoke(
                inv.clone(),
                json!({ "path": "generated/nested.txt", "content": "first write" }),
            )
            .await
            .unwrap();
        let generated = root.join("generated/nested.txt");
        assert_eq!(std::fs::read_to_string(&generated).unwrap(), "first write");

        WriteHandler
            .invoke(
                inv,
                json!({ "path": "generated/nested.txt", "content": "updated" }),
            )
            .await
            .unwrap();

        assert_eq!(std::fs::read_to_string(generated).unwrap(), "updated");
        assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "original");
        assert_eq!(
            std::fs::read_to_string(outside).unwrap(),
            "outside sentinel"
        );
        assert_eq!(entries(&ro), [std::ffi::OsString::from("sentinel.txt")]);
    }
    // End file boundary regression tests

    // U12 nested grant tests begin.
    #[tokio::test]
    async fn write_creates_declared_nested_grant_on_first_call() {
        let workspace = TempDir::new().unwrap();
        let nested = workspace.path().join("generated");
        let target = nested.join("out.txt");
        let roots = [Root::rw(workspace.path()), Root::rw(&nested)];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);

        assert!(!nested.exists());
        WriteHandler
            .invoke(
                inv.clone(),
                json!({ "path": "generated/out.txt", "content": "first" }),
            )
            .await
            .expect("the existing outer grant covers creating the nested directory");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "first");

        WriteHandler
            .invoke(
                inv,
                json!({ "path": "generated/out.txt", "content": "second" }),
            )
            .await
            .expect("the existing nested grant covers the subsequent write");
        assert_eq!(std::fs::read_to_string(target).unwrap(), "second");
    }
    // U12 nested grant tests end.
}
