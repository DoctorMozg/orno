//! `Edit` tool — replace text in a file, one edit or an ordered batch.
//! Requires `allow_mutations`.

use std::io::Read as _;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::{MAX_FILE_BYTES, Overwrite, atomic_write, open_nofollow, run_blocking};
use super::{ToolEffect, ToolHandler, ToolInvocation, jail_mutation_target};
use crate::error::{RecoverableKind, ToolError};

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EditArgs {
    #[schemars(
        description = "File path to edit. A relative path resolves against the first root; an absolute path must be inside a root."
    )]
    path: String,
    #[schemars(
        description = "Text to replace. Must be unique unless replace_all is true. Exclusive with edits."
    )]
    #[serde(default)]
    old_string: Option<String>,
    #[schemars(description = "Replacement text. Exclusive with edits.")]
    #[serde(default)]
    new_string: Option<String>,
    #[schemars(description = "Replace every occurrence of old_string. Defaults to false.")]
    #[serde(default)]
    replace_all: bool,
    #[schemars(
        description = "Ordered edits applied to one in-memory copy and written once. If any fails the file is untouched. Exclusive with old_string and new_string."
    )]
    #[serde(default)]
    edits: Option<Vec<EditStep>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct EditStep {
    #[schemars(description = "Text to replace. Must be unique unless replace_all is true.")]
    old_string: String,
    #[schemars(description = "Replacement text.")]
    new_string: String,
    #[schemars(description = "Replace every occurrence of old_string. Defaults to false.")]
    #[serde(default)]
    replace_all: bool,
}

/// What a batch of edits did to the in-memory text.
struct EditSummary {
    updated: String,
    replaced: usize,
    first_change_line: usize,
}

#[derive(Debug, Default, Clone)]
pub struct EditHandler;

#[async_trait]
impl ToolHandler for EditHandler {
    fn name(&self) -> &str {
        "Edit"
    }
    fn description(&self) -> &str {
        "Replace old_string with new_string in the file at path. Fails if old_string is not found, or is not unique unless replace_all is true. Pass edits (a list of old_string/new_string/replace_all) instead to apply several edits in order; all apply or none."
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

    #[instrument(skip(self, args), fields(tool.name = "Edit", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let args: EditArgs = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Edit".to_string(),
            message: e.to_string(),
        })?;
        let steps = into_steps(
            args.old_string,
            args.new_string,
            args.replace_all,
            args.edits,
        )?;
        let path = args.path;

        let target = jail_mutation_target(&inv, &path).await?;
        let target_name = target.display().to_string();
        let step_count = steps.len();
        let summary = run_blocking("Edit", move || {
            let original = read_for_edit(&target)?;
            let summary = apply_steps(&target, &original, &steps)?;
            atomic_write(
                "Edit",
                &target,
                summary.updated.as_bytes(),
                Overwrite::Allow,
            )?;
            Ok(summary)
        })
        .await?;

        debug!(file.path = %target_name, tool.call_id = %inv.call_id, edits = step_count, "edited file");
        let plural = if summary.replaced == 1 { "" } else { "s" };
        let batch = if step_count > 1 {
            format!(" across {step_count} edits")
        } else {
            String::new()
        };
        Ok(format!(
            "Edited {target_name} (replaced {} occurrence{plural}{batch}; first change at line {})",
            summary.replaced, summary.first_change_line,
        ))
    }
}

/// Normalize the single-edit and batch shapes into one list of steps.
fn into_steps(
    old_string: Option<String>,
    new_string: Option<String>,
    replace_all: bool,
    edits: Option<Vec<EditStep>>,
) -> Result<Vec<EditStep>, ToolError> {
    let missing = |field: &str| ToolError::InvalidArgs {
        name: "Edit".to_string(),
        message: format!("missing field `{field}`: pass old_string and new_string, or edits"),
    };
    match edits {
        Some(edits) => {
            if old_string.is_some() || new_string.is_some() || replace_all {
                return Err(ToolError::invalid_input(
                    "Edit",
                    "edits cannot be combined with old_string, new_string or replace_all; put them inside edits",
                ));
            }
            if edits.is_empty() {
                return Err(ToolError::invalid_input("Edit", "edits must not be empty"));
            }
            Ok(edits)
        },
        None => Ok(vec![EditStep {
            old_string: old_string.ok_or_else(|| missing("old_string"))?,
            new_string: new_string.ok_or_else(|| missing("new_string"))?,
            replace_all,
        }]),
    }
}

/// Apply `steps` in order to a copy of `original`; the first failing step
/// aborts the batch so nothing is written.
fn apply_steps(
    target: &Path,
    original: &str,
    steps: &[EditStep],
) -> Result<EditSummary, ToolError> {
    let batch = steps.len() > 1;
    let mut text = original.to_string();
    let mut replaced = 0;
    let mut first_change_line = 0;
    for (i, step) in steps.iter().enumerate() {
        let located = |message: String| {
            if batch {
                format!("edits[{i}]: {message}")
            } else {
                message
            }
        };
        if step.old_string.is_empty() {
            return Err(ToolError::invalid_input(
                "Edit",
                located("old_string must not be empty".to_string()),
            ));
        }
        if step.old_string == step.new_string {
            return Err(ToolError::invalid_input(
                "Edit",
                located(
                    "old_string and new_string are identical, so the edit would change nothing"
                        .to_string(),
                ),
            ));
        }

        let Some(first_match) = text.find(&step.old_string) else {
            return Err(no_match(located(format!(
                "old_string not found in {}{}",
                target.display(),
                no_match_hint(&text, &step.old_string),
            ))));
        };
        let occurrences = text.matches(&step.old_string).count();
        if occurrences > 1 && !step.replace_all {
            return Err(no_match(located(format!(
                "old_string is not unique in {}: found {occurrences} occurrences; add context to make it unique or set replace_all",
                target.display(),
            ))));
        }

        if i == 0 {
            first_change_line = line_of(&text, first_match);
        }
        text = if step.replace_all {
            text.replace(&step.old_string, &step.new_string)
        } else {
            text.replacen(&step.old_string, &step.new_string, 1)
        };
        replaced += if step.replace_all { occurrences } else { 1 };
    }
    Ok(EditSummary {
        updated: text,
        replaced,
        first_change_line,
    })
}

fn no_match(message: String) -> ToolError {
    ToolError::Recoverable {
        name: "Edit".to_string(),
        kind: RecoverableKind::NoMatch,
        message,
    }
}

fn line_of(text: &str, byte_index: usize) -> usize {
    text[..byte_index].matches('\n').count() + 1
}

/// Explain why `old` missed, cheapest diagnosis first: line endings, then
/// whitespace, then the line that looks closest. Empty when nothing helps.
fn no_match_hint(text: &str, old: &str) -> String {
    if text.contains("\r\n") && !old.contains('\r') && text.replace("\r\n", "\n").contains(old) {
        return ". The text matches once line endings are normalized: the file uses CRLF (\\r\\n) but old_string uses LF".to_string();
    }
    if old.contains("\r\n") && !text.contains('\r') && text.contains(&old.replace("\r\n", "\n")) {
        return ". The text matches once line endings are normalized: the file uses LF but old_string uses CRLF".to_string();
    }
    if collapse_whitespace(text).contains(&collapse_whitespace(old)) {
        return ". The text matches once whitespace is collapsed: indentation or spacing differs, so copy it exactly from the file".to_string();
    }
    let first_line = old.lines().map(str::trim).find(|l| !l.is_empty());
    if let Some(needle) = first_line
        && let Some((index, line)) = text
            .lines()
            .enumerate()
            .find(|(_, line)| line.contains(needle))
    {
        let shown: String = line.trim().chars().take(120).collect();
        return format!(". Nearest line is {}: `{shown}`", index + 1);
    }
    String::new()
}

fn collapse_whitespace(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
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

    use serde_json::json;
    use tempfile::TempDir;

    use crate::tool::fs_util::MAX_FILE_BYTES;

    #[tokio::test]
    async fn replaces_unique_occurrence() {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, "hello world").expect("seed file");
        let roots = vec![tmp.path().to_path_buf()];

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
        let roots = vec![tmp.path().to_path_buf()];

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
        let roots = vec![tmp.path().to_path_buf()];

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
        for field in ["path", "old_string", "new_string", "replace_all", "edits"] {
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
        assert_eq!(required, ["path"], "only path is always required");
        let path_doc = properties["path"]["description"]
            .as_str()
            .unwrap_or_default();
        assert!(path_doc.contains("first root"), "path docs: {path_doc}");
    }

    #[rstest::rstest]
    #[case::empty_old_string("", "x")]
    #[case::identical_strings("same", "same")]
    #[tokio::test]
    async fn pointless_edit_is_recoverable_invalid_input(
        #[case] old_string: &str,
        #[case] new_string: &str,
    ) {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, "same text").expect("seed file");
        let roots = vec![tmp.path().to_path_buf()];

        let err = EditHandler
            .invoke(
                ToolInvocation::for_test_with_roots("call-1", &roots),
                json!({
                    "path": path.to_str().unwrap(),
                    "old_string": old_string,
                    "new_string": new_string,
                }),
            )
            .await
            .expect_err("a no-op edit must be rejected");

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::InvalidInput,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "same text");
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
        let roots = vec![tmp.path().to_path_buf()];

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
        let roots = vec![tmp.path().to_path_buf()];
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
        let roots = vec![tmp.path().to_path_buf()];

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
        let roots = vec![tmp.path().to_path_buf()];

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
        let roots = vec![first.path().to_path_buf(), second.path().to_path_buf()];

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

    async fn run_edit(dir: &TempDir, args: Value) -> Result<String, ToolError> {
        let roots = vec![dir.path().to_path_buf()];
        EditHandler
            .invoke(ToolInvocation::for_test_with_roots("call-1", &roots), args)
            .await
    }

    fn seeded(content: &str) -> (TempDir, std::path::PathBuf) {
        let tmp = TempDir::new().expect("create tempdir");
        let path = tmp.path().join("doc.txt");
        std::fs::write(&path, content).expect("seed file");
        (tmp, path)
    }

    #[rstest::rstest]
    #[case::three("a a a", "replaced 3 occurrences", "b b b")]
    #[case::one("a x", "replaced 1 occurrence;", "b x")]
    #[tokio::test]
    async fn replace_all_reports_count_and_rewrites_every_match(
        #[case] content: &str,
        #[case] expected_result: &str,
        #[case] expected_content: &str,
    ) {
        let (tmp, path) = seeded(content);

        let result = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "old_string": "a", "new_string": "b", "replace_all": true }),
        )
        .await
        .expect("edit succeeds");

        assert!(result.contains(expected_result), "{result}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), expected_content);
    }

    #[tokio::test]
    async fn edits_apply_in_order_and_later_steps_see_earlier_results() {
        let (tmp, path) = seeded("one two\ntwo\n");

        let result = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "edits": [
                { "old_string": "one", "new_string": "1" },
                { "old_string": "two", "new_string": "2", "replace_all": true },
                { "old_string": "1 2", "new_string": "12" },
            ]}),
        )
        .await
        .expect("batch succeeds");

        assert_eq!(std::fs::read_to_string(&path).unwrap(), "12\n2\n");
        assert!(
            result.contains("replaced 4 occurrences across 3 edits"),
            "{result}"
        );
    }

    #[rstest::rstest]
    #[case::missing_second(json!([
        { "old_string": "alpha", "new_string": "ALPHA" },
        { "old_string": "absent", "new_string": "x" },
    ]), RecoverableKind::NoMatch, "edits[1]")]
    #[case::ambiguous_second(json!([
        { "old_string": "alpha", "new_string": "ALPHA" },
        { "old_string": "beta", "new_string": "B" },
    ]), RecoverableKind::NoMatch, "not unique")]
    #[case::noop_second(json!([
        { "old_string": "alpha", "new_string": "ALPHA" },
        { "old_string": "gamma", "new_string": "gamma" },
    ]), RecoverableKind::InvalidInput, "identical")]
    #[tokio::test]
    async fn failing_batch_leaves_file_byte_identical(
        #[case] edits: Value,
        #[case] kind: RecoverableKind,
        #[case] needle: &str,
    ) {
        let original = "alpha beta beta gamma\r\n";
        let (tmp, path) = seeded(original);

        let err = run_edit(&tmp, json!({ "path": "doc.txt", "edits": edits }))
            .await
            .expect_err("batch must fail");

        match err {
            ToolError::Recoverable {
                kind: got, message, ..
            } => {
                assert_eq!(got, kind);
                assert!(message.contains(needle), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
        assert_eq!(std::fs::read(&path).unwrap(), original.as_bytes());
    }

    #[rstest::rstest]
    #[case::edits_and_old_string(json!({ "old_string": "a", "edits": [{ "old_string": "a", "new_string": "b" }] }))]
    #[case::edits_and_new_string(json!({ "new_string": "b", "edits": [{ "old_string": "a", "new_string": "b" }] }))]
    #[case::edits_and_replace_all(json!({ "replace_all": true, "edits": [{ "old_string": "a", "new_string": "b" }] }))]
    #[case::empty_edits(json!({ "edits": [] }))]
    #[tokio::test]
    async fn conflicting_edit_shapes_are_invalid_input(#[case] extra: Value) {
        let (tmp, path) = seeded("a");
        let mut args = json!({ "path": "doc.txt" });
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());

        let err = run_edit(&tmp, args).await.expect_err("must be rejected");

        assert!(
            matches!(
                err,
                ToolError::Recoverable {
                    kind: RecoverableKind::InvalidInput,
                    ..
                }
            ),
            "got {err:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "a");
    }

    #[tokio::test]
    async fn malformed_edit_step_stays_invalid_args() {
        let (tmp, _) = seeded("a");

        let err = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "edits": [{ "old_string": "a" }] }),
        )
        .await
        .expect_err("step without new_string must fail");

        assert!(matches!(err, ToolError::InvalidArgs { .. }), "got {err:?}");
    }

    #[rstest::rstest]
    #[case::lf_against_crlf("one\r\ntwo\r\n", "one\ntwo", "CRLF")]
    #[case::crlf_against_lf("one\ntwo\n", "one\r\ntwo", "file uses LF")]
    #[case::indentation("fn a() {\n    body();\n}\n", "fn a() {\n  body();\n}", "whitespace")]
    #[tokio::test]
    async fn no_match_hint_names_the_likely_cause(
        #[case] content: &str,
        #[case] old_string: &str,
        #[case] expected: &str,
    ) {
        let (tmp, path) = seeded(content);

        let err = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "old_string": old_string, "new_string": "zzz" }),
        )
        .await
        .expect_err("must not match");

        match err {
            ToolError::Recoverable {
                kind: RecoverableKind::NoMatch,
                message,
                ..
            } => assert!(message.contains(expected), "{message}"),
            other => panic!("expected NoMatch, got {other:?}"),
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), content);
    }

    #[tokio::test]
    async fn no_match_without_any_clue_adds_no_hint() {
        let (tmp, _) = seeded("alpha\n");

        let err = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "old_string": "zzz", "new_string": "y" }),
        )
        .await
        .expect_err("must not match");

        match err {
            ToolError::Recoverable { message, .. } => {
                assert!(message.ends_with("doc.txt"), "{message}");
            },
            other => panic!("expected Recoverable, got {other:?}"),
        }
    }

    #[rstest::rstest]
    #[case::first_line("target\nrest\n", "target", 1)]
    #[case::third_line("a\nb\ntarget\n", "target", 3)]
    #[tokio::test]
    async fn result_reports_line_of_first_change(
        #[case] content: &str,
        #[case] old_string: &str,
        #[case] line: usize,
    ) {
        let (tmp, _) = seeded(content);

        let result = run_edit(
            &tmp,
            json!({ "path": "doc.txt", "old_string": old_string, "new_string": "done" }),
        )
        .await
        .expect("edit succeeds");

        assert!(
            result.contains(&format!("first change at line {line}")),
            "{result}"
        );
    }
}
