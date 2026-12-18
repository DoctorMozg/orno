//! `Edit` tool — replace a unique substring in a file.
//! Requires `allow_mutations`.

use std::io::Read as _;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, atomic_write, open_nofollow, run_blocking};
use super::{ToolEffect, ToolHandler, ToolInvocation, jail_mutation_target};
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
        let EditArgs {
            path,
            old_string,
            new_string,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Edit".to_string(),
            message: e.to_string(),
        })?;

        let target = jail_mutation_target(&inv, &path).await?;
        let target_name = target.display().to_string();
        run_blocking("Edit", move || {
            let original = read_for_edit(&target)?;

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

            let updated = original.replacen(&old_string, &new_string, 1);
            atomic_write("Edit", &target, updated.as_bytes())
        })
        .await?;

        debug!(file.path = %target_name, tool.call_id = %inv.call_id, "edited file");
        Ok(format!("Edited {target_name} (replaced 1 occurrence)"))
    }
}

/// Load the file to edit, refusing a final-component symlink and anything
/// over `MAX_FILE_BYTES` so the edit never holds an unbounded file in memory.
fn read_for_edit(path: &Path) -> Result<String, ToolError> {
    let io_failure = |e: std::io::Error| ToolError::from_io("Edit", &path.display().to_string(), e);
    let mut file = open_nofollow("Edit", path)?;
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
    // The file can grow (or be a FIFO reporting size 0) after the metadata
    // check, so the read itself is bounded too.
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

    #[cfg(unix)]
    #[test]
    fn edit_refuses_symlink_swapped_after_jail() {
        // Simulates a swap between jail_file and the open: the jailed path
        // is now a symlink pointing outside the root.
        let tmp = TempDir::new().expect("create tempdir");
        let root = tmp.path().join("root");
        std::fs::create_dir(&root).expect("create root");
        let outside = tmp.path().join("outside.txt");
        std::fs::write(&outside, "outside secret").expect("seed outside");
        std::os::unix::fs::symlink(&outside, root.join("link")).expect("symlink");

        let err = read_for_edit(&root.join("link")).expect_err("symlink must not be followed");

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
        assert_eq!(
            std::fs::read_to_string(&outside).expect("read outside"),
            "outside secret"
        );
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
}
