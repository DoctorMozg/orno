//! `Edit` tool — replace a unique substring in a file.
//! Requires `allow_mutations`.

use std::io::Read as _;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{CommitIdentity, MAX_FILE_BYTES, Mutation, mutate_file};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::{RecoverableKind, ToolError};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    #[schemars(description = "File path to edit.")]
    path: String,
    #[schemars(description = "Unique substring to replace.")]
    old_string: String,
    #[schemars(description = "Replacement text.")]
    new_string: String,
}

#[derive(Debug, Default, Clone)]
pub struct EditHandler;

#[async_trait]
impl ToolHandler for EditHandler {
    fn name(&self) -> &str {
        "Edit"
    }
    fn description(&self) -> &str {
        "Replace old_string with new_string in the file at path. Fails if old_string is not unique or not found."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(EditArgs)).expect("static schema")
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

    #[instrument(skip(self, args), fields(tool.name = "Edit", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        Self::edit(&inv, args, CommitIdentity::Observed).await
    }
}

impl EditHandler {
    #[cfg(all(test, unix))]
    async fn invoke_with_identity_mismatch(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
    ) -> Result<String, ToolError> {
        Self::edit(&inv, args, CommitIdentity::Mismatch).await
    }

    async fn edit(
        inv: &ToolInvocation<'_>,
        args: Value,
        identity: CommitIdentity,
    ) -> Result<String, ToolError> {
        let EditArgs {
            path,
            old_string,
            new_string,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Edit".to_string(),
            message: e.to_string(),
        })?;

        let target = mutate_file(inv, path, Mutation::Edit, identity, move |file, target| {
            let file = file.expect("Edit opens the original before transforming it");
            let original = read_for_edit(file, target)?;

            let occurrences = original.matches(&old_string).count();
            if occurrences == 0 {
                return Err(ToolError::Recoverable {
                    name: "Edit".to_string(),
                    kind: RecoverableKind::NoMatch,
                    message: format!("old_string not found in {}", target.display()),
                });
            }
            if occurrences > 1 {
                return Err(ToolError::Recoverable {
                    name: "Edit".to_string(),
                    kind: RecoverableKind::NoMatch,
                    message: format!(
                        "old_string is not unique in {}: found {occurrences} occurrences",
                        target.display(),
                    ),
                });
            }

            Ok(original.replacen(&old_string, &new_string, 1).into_bytes())
        })
        .await?;

        let target_name = target.display();
        debug!(file.path = %target_name, tool.call_id = %inv.call_id, "edited file");
        Ok(format!("Edited {target_name} (replaced 1 occurrence)"))
    }
}

/// Bound the read even if the opened file grows during the edit.
fn read_for_edit(mut file: std::fs::File, path: &Path) -> Result<String, ToolError> {
    let io_failure = |e: std::io::Error| ToolError::from_io("Edit", &path.display().to_string(), e);
    let too_large = |len: u64| ToolError::Recoverable {
        name: "Edit".to_string(),
        kind: RecoverableKind::InvalidData,
        message: format!(
            "{} is {len} bytes; Edit refuses files over {MAX_FILE_BYTES} bytes",
            path.display(),
        ),
    };
    let len = file.metadata().map_err(io_failure)?.len();
    if len > MAX_FILE_BYTES {
        return Err(too_large(len));
    }
    let mut content = String::new();
    file.by_ref()
        .take(MAX_FILE_BYTES + 1)
        .read_to_string(&mut content)
        .map_err(io_failure)?;
    let read = content.len() as u64;
    if read > MAX_FILE_BYTES {
        return Err(too_large(read));
    }
    Ok(content)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::ToolDenialCode;
    use crate::pipeline::Root;

    use serde_json::json;
    use tempfile::TempDir;

    use crate::tool::fs_util::MAX_FILE_BYTES;

    #[tokio::test]
    async fn replaces_unique_occurrence() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![Root::rw(tmp.path())];

        let handler = EditHandler;
        let result = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "world",
                    "new_string": "there",
                }),
            )
            .await
            .expect("edit succeeds");

        assert!(result.contains("replaced 1 occurrence"));
        let updated = std::fs::read_to_string(&path).expect("read back");
        assert_eq!(updated, "hello there");
    }

    #[tokio::test]
    async fn returns_error_when_old_string_not_found() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![Root::rw(tmp.path())];

        let handler = EditHandler;
        let err = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "missing",
                    "new_string": "irrelevant",
                }),
            )
            .await
            .expect_err("edit must fail when old_string absent");

        match err {
            ToolError::Recoverable {
                name,
                kind,
                message,
            } => {
                assert_eq!(name, "Edit");
                assert_eq!(kind, RecoverableKind::NoMatch);
                assert!(
                    message.contains("not found"),
                    "message should mention 'not found': {message}"
                );
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn returns_error_when_old_string_ambiguous() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, "foo bar foo baz").expect("seed file");
        let roots = vec![Root::rw(tmp.path())];

        let handler = EditHandler;
        let err = handler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "foo",
                    "new_string": "qux",
                }),
            )
            .await
            .expect_err("edit must fail when old_string is ambiguous");

        match err {
            ToolError::Recoverable {
                name,
                kind,
                message,
            } => {
                assert_eq!(name, "Edit");
                assert_eq!(kind, RecoverableKind::NoMatch);
                assert!(
                    message.contains("not unique") && message.contains('2'),
                    "message should mention uniqueness and count: {message}"
                );
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[test]
    fn schema_contains_expected_fields() {
        let schema = EditHandler.schema();

        assert_eq!(
            schema["type"].as_str(),
            Some("object"),
            "schema root must be an object: {schema}"
        );

        let properties = schema["properties"]
            .as_object()
            .expect("schema must expose a properties object");
        for field in ["path", "old_string", "new_string"] {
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
        for field in ["path", "old_string", "new_string"] {
            assert!(
                required.contains(&field),
                "`{field}` must be required: {required:?}"
            );
        }
    }

    #[tokio::test]
    async fn missing_old_string_arg_returns_invalid_args() {
        let handler = EditHandler;
        let err = handler
            .invoke(
                ToolInvocation::for_test("call-1"),
                json!({ "path": "x", "new_string": "y" }),
            )
            .await
            .expect_err("missing old_string must fail");

        match err {
            ToolError::InvalidArgs { name, message } => {
                assert_eq!(name, "Edit");
                assert!(
                    message.contains("old_string"),
                    "message should name the missing field: {message}"
                );
            },
            other => panic!("expected InvalidArgs, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_keeps_executable_mode() {
        use std::os::unix::fs::PermissionsExt as _;
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("run.sh");
        std::fs::write(&path, "echo old\n").expect("seed");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let roots = vec![Root::rw(tmp.path())];

        EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "run.sh", "old_string": "old", "new_string": "new" }),
            )
            .await
            .expect("edit succeeds");

        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "echo new\n");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_rejects_fifo() {
        let tmp = TempDir::new().expect("create tempdir");
        let fifo = tmp.path().join("pipe");
        assert!(
            std::process::Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let roots = vec![Root::rw(tmp.path())];
        let call = EditHandler.invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "path": "pipe", "old_string": "a", "new_string": "b" }),
        );
        let err = tokio::time::timeout(std::time::Duration::from_secs(5), call)
            .await
            .expect("Edit must not block on a FIFO")
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn edit_rejects_file_over_cap() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("big");
        let file = std::fs::File::create(&path).expect("create big");
        file.set_len(MAX_FILE_BYTES + 1).expect("sparse extend");
        let roots = vec![Root::rw(tmp.path())];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "big", "old_string": "a", "new_string": "b" }),
            )
            .await
            .expect_err("oversized file must be refused");

        match err {
            ToolError::Recoverable {
                kind: RecoverableKind::InvalidData,
                message,
                ..
            } => assert!(
                message.contains(&MAX_FILE_BYTES.to_string()),
                "message must name the cap: {message}"
            ),
            other => panic!("expected Recoverable InvalidData, got {other:?}"),
        }
        assert_eq!(std::fs::metadata(&path).unwrap().len(), MAX_FILE_BYTES + 1);
    }

    #[tokio::test]
    async fn edit_accepts_file_at_cap() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("at-cap");
        std::fs::write(&path, "hello").expect("seed");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|f| f.set_len(MAX_FILE_BYTES))
            .expect("pad to cap");
        let roots = vec![Root::rw(tmp.path())];

        EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "at-cap", "old_string": "hello", "new_string": "howdy" }),
            )
            .await
            .expect("a file exactly at the cap is editable");

        assert_eq!(std::fs::metadata(&path).unwrap().len(), MAX_FILE_BYTES);
        let updated = std::fs::read(&path).expect("read back");
        assert!(updated.starts_with(b"howdy"), "hello was not replaced");
    }

    #[tokio::test]
    async fn edits_a_file_inside_a_later_root() {
        let first = TempDir::new().expect("create tempdir");
        let second = TempDir::new().expect("create tempdir");
        let path = second.path().join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![Root::rw(first.path()), Root::rw(second.path())];

        EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "world",
                    "new_string": "there",
                }),
            )
            .await
            .expect("edit succeeds");

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello there");
    }

    #[tokio::test]
    async fn edit_in_a_read_only_root_is_denied_and_leaves_the_file() {
        let rw = TempDir::new().expect("create tempdir");
        let ro = TempDir::new().expect("create tempdir");
        let path = ro.path().join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![Root::rw(rw.path()), Root::ro(ro.path())];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "world",
                    "new_string": "there",
                }),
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
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello world");
    }

    #[tokio::test]
    async fn edit_in_an_ro_root_nested_inside_an_rw_root_is_denied() {
        let rw = TempDir::new().expect("create tempdir");
        let nested = rw.path().join("vendor");
        std::fs::create_dir(&nested).expect("mkdir");
        let path = nested.join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![Root::rw(rw.path()), Root::ro(&nested)];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": "world",
                    "new_string": "there",
                }),
            )
            .await
            .expect_err("the nested ro root is the most specific one");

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
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello world");
    }

    // File boundary regression tests
    #[cfg(unix)]
    #[rstest::rstest]
    #[case::dangling("missing")]
    #[case::cyclic("link")]
    #[tokio::test]
    async fn jailed_edit_denies_static_symlinks(#[case] target: &str) {
        use std::path::Path as LinkPath;
        let tmp = TempDir::new().unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(target, &link).unwrap();
        let roots = [Root::rw(tmp.path())];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "link", "old_string": "original", "new_string": "updated" }),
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
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn jailed_edit_rejects_regular_file_as_directory() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("ordinary.txt");
        std::fs::write(&file, "original").unwrap();
        let roots = [Root::rw(tmp.path())];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "ordinary.txt/child.txt", "old_string": "original", "new_string": "updated" }),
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
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn jailed_edit_missing_parent_returns_recoverable_not_found() {
        let tmp = TempDir::new().unwrap();
        let roots = [Root::rw(tmp.path())];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({ "path": "missing/child.txt", "old_string": "original", "new_string": "updated" }),
            )
            .await
            .unwrap_err();

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::NotFound,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn edit_unix_commit_identity_refuses_mismatch_and_commits_matching_target() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let source = root.join("source.txt");
        let outside = tmp.path().join("sentinel.txt");
        std::fs::write(&source, "original").unwrap();
        std::fs::write(&outside, "sentinel").unwrap();
        let roots = [Root::rw(&root)];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);
        let args =
            json!({ "path": "source.txt", "old_string": "original", "new_string": "updated" });

        let err = EditHandler
            .invoke_with_identity_mismatch(inv.clone(), args.clone())
            .await
            .unwrap_err();

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
        assert_eq!(std::fs::read_to_string(&source).unwrap(), "original");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "sentinel");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);

        EditHandler.invoke(inv, args).await.unwrap();
        assert_eq!(std::fs::read_to_string(&source).unwrap(), "updated");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "sentinel");
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn edit_windows_file_mutations_commit_in_rw_and_preserve_ro_sentinel() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("root");
        let ro = root.join("vendor");
        std::fs::create_dir_all(&ro).unwrap();
        let file = root.join("ordinary.txt");
        let sentinel = ro.join("sentinel.txt");
        let outside = tmp.path().join("outside.txt");
        std::fs::write(&file, "before original after\n").unwrap();
        std::fs::write(&sentinel, "original").unwrap();
        std::fs::write(&outside, "outside original sentinel").unwrap();
        let roots = [Root::rw(&root), Root::ro(&ro)];
        let inv = ToolInvocation::for_test_with_roots("call-1", &roots);

        let err = EditHandler
            .invoke(inv.clone(), json!({ "path": "vendor/sentinel.txt", "old_string": "original", "new_string": "updated" }))
            .await
            .unwrap_err();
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
        let err = EditHandler
            .invoke(inv.clone(), json!({ "path": outside.to_str().unwrap(), "old_string": "original", "new_string": "updated" }))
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
        EditHandler
            .invoke(inv, json!({ "path": "ordinary.txt", "old_string": "original", "new_string": "updated" }))
            .await
            .unwrap();

        assert_eq!(
            std::fs::read_to_string(file).unwrap(),
            "before updated after\n"
        );
        assert_eq!(std::fs::read_to_string(sentinel).unwrap(), "original");
        assert_eq!(
            std::fs::read_to_string(outside).unwrap(),
            "outside original sentinel"
        );
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 2);
        assert_eq!(std::fs::read_dir(ro).unwrap().count(), 1);
    }
    // End file boundary regression tests
}
