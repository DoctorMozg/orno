//! `Glob` tool — list files matching a glob. Read-only effect.

use std::collections::BinaryHeap;
use std::fmt::Write as _;
use std::path::Path;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::run_blocking;
use super::path_guard::{Access, jail_path};
use super::search_util::{
    PathMatcher, canonical_primary_root, count_ignored, display_path, push_skipped_line, walk_files,
};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;

const MAX_PATHS: usize = 2000;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct GlobArgs {
    #[schemars(
        description = "Glob matched against paths relative to `path`, e.g. `**/*.rs` or `src/*.toml`. `*` does not cross `/`."
    )]
    pattern: String,
    #[schemars(
        description = "Directory to search. Defaults to the first root. Relative paths resolve against the first root."
    )]
    path: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct GlobHandler;

#[async_trait]
impl ToolHandler for GlobHandler {
    fn name(&self) -> &str {
        "Glob"
    }
    fn description(&self) -> &str {
        "List files whose path matches a glob pattern, sorted. \
         Respects .gitignore and skips hidden files."
    }
    fn schema(&self) -> Value {
        serde_json::to_value(schemars::schema_for!(GlobArgs)).expect("static schema")
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn requires_jail(&self) -> bool {
        true
    }

    #[instrument(skip(self, args), fields(tool.name = "Glob", tool.call_id = %inv.call_id))]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let GlobArgs { pattern, path } =
            serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
                name: "Glob".to_string(),
                message: e.to_string(),
            })?;

        let matcher = PathMatcher::new("Glob", &pattern, false)?;
        let search_root =
            jail_path(inv.roots, path.as_deref().unwrap_or("."), Access::Read).await?;
        let primary_root = canonical_primary_root("Glob", inv.roots)?;
        let policy = inv.search;
        debug!(search.root = %search_root.display(), "glob started");

        run_blocking("Glob", move || {
            let listed = |file: &Path| matcher.is_match(&search_root, file);
            let mut paths = BinaryHeap::new();
            let mut total = 0;
            for file in walk_files(&search_root, policy).filter(|file| listed(file)) {
                total += 1;
                retain_path(&mut paths, display_path(&file, &primary_root));
            }
            let mut out = render(&paths.into_sorted_vec(), total);
            push_skipped_line(&mut out, count_ignored(&search_root, policy, listed));
            Ok(out)
        })
        .await
    }
}

fn retain_path(paths: &mut BinaryHeap<String>, path: String) {
    if paths.len() < MAX_PATHS {
        paths.push(path);
    } else if let Some(mut largest) = paths.peek_mut()
        && path < *largest
    {
        *largest = path;
    }
}

fn render(paths: &[String], total: usize) -> String {
    if total == 0 {
        return "No files matched.".to_string();
    }
    let mut out = paths.join("\n");
    if total > MAX_PATHS {
        let _ = write!(
            out,
            "\n[truncated: showing first {MAX_PATHS} of {total} matches; narrow `pattern` or `path`]"
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use rstest::{fixture, rstest};
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::pipeline::{Root, SearchPolicy};
    use crate::tool::search_util::fixtures::{parent_ignore_tree, roots_of, sample_tree};

    #[fixture]
    fn tree() -> TempDir {
        sample_tree()
    }

    async fn glob(roots: &[Root], args: Value) -> Result<String, ToolError> {
        GlobHandler
            .invoke(ToolInvocation::for_test_with_roots("call-1", roots), args)
            .await
    }

    #[rstest]
    #[case::recursive_skips_ignored_and_hidden(
        json!({"pattern": "**/*.rs"}),
        "a.rs\nsub/b.rs\n(1 paths skipped by ignore rules)"
    )]
    #[case::star_does_not_cross_separators(json!({"pattern": "*.rs"}), "a.rs")]
    #[case::pattern_is_relative_to_path(
        json!({"pattern": "*.rs", "path": "sub"}),
        "sub/b.rs"
    )]
    #[case::literal_directory_prefix(json!({"pattern": "sub/*"}), "sub/b.rs\nsub/c.txt")]
    #[case::no_match(json!({"pattern": "**/*.zig"}), "No files matched.")]
    #[tokio::test]
    async fn lists_matches_sorted(tree: TempDir, #[case] args: Value, #[case] expected: &str) {
        let out = glob(&roots_of(&[&tree]), args).await.unwrap();
        assert_eq!(out, expected);
    }

    #[test]
    fn retains_only_the_smallest_paths_after_each_insert() {
        let mut paths = BinaryHeap::new();
        for i in (0..20_000).rev() {
            retain_path(&mut paths, format!("nested/f{i:05}.txt"));
            assert!(paths.len() <= 2000, "retained {} paths", paths.len());
        }

        let expected: Vec<_> = (0..2000).map(|i| format!("nested/f{i:05}.txt")).collect();
        assert_eq!(paths.into_sorted_vec(), expected);
    }

    #[tokio::test]
    async fn output_is_capped_with_a_note() {
        let tmp = TempDir::new().unwrap();
        for i in 0..2005 {
            std::fs::write(tmp.path().join(format!("f{i:04}.txt")), "").unwrap();
        }

        let out = glob(&roots_of(&[&tmp]), json!({"pattern": "*.txt"}))
            .await
            .unwrap();

        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2001, "2000 paths plus the note");
        assert_eq!(lines[0], "f0000.txt");
        assert_eq!(lines[1999], "f1999.txt");
        assert!(
            lines[2000].contains("showing first 2000 of 2005"),
            "{}",
            lines[2000]
        );
    }

    #[rstest]
    #[case::empty(0)]
    #[case::exact_cap(2000)]
    #[case::above_cap(2001)]
    #[tokio::test]
    async fn nested_output_sorts_rendered_paths_at_the_cap(#[case] total: usize) {
        let tmp = TempDir::new().unwrap();
        let mut paths = Vec::new();
        if total > 0 {
            paths.extend([Path::new("a").join("z.txt"), "a-z.txt".into()]);
            paths.extend(
                (0..total - 2)
                    .rev()
                    .map(|i| Path::new("0").join(format!("f{i:04}.txt"))),
            );
            for dir in ["0", "a"] {
                std::fs::create_dir(tmp.path().join(dir)).unwrap();
            }
            for path in &paths {
                std::fs::write(tmp.path().join(path), "").unwrap();
            }
        }

        let out = glob(&roots_of(&[&tmp]), json!({"pattern": "**/*.txt"}))
            .await
            .unwrap();

        let mut rendered: Vec<_> = paths
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        rendered.sort_unstable();
        rendered.truncate(2000);
        let expected = match total {
            0 => "No files matched.".to_string(),
            2001 => format!(
                "{}\n[truncated: showing first 2000 of 2001 matches; narrow `pattern` or `path`]",
                rendered.join("\n")
            ),
            _ => rendered.join("\n"),
        };
        assert_eq!(out, expected);
    }

    #[rstest]
    #[case::bad_glob(json!({"pattern": "[z-a"}))]
    #[case::missing_pattern(json!({}))]
    #[case::hidden_is_not_a_model_argument(json!({"pattern": "*", "hidden": true}))]
    #[case::respect_ignore_is_not_a_model_argument(
        json!({"pattern": "*", "respect_ignore": false})
    )]
    #[tokio::test]
    async fn malformed_arguments_are_invalid_args(tree: TempDir, #[case] args: Value) {
        let err = glob(&roots_of(&[&tree]), args).await.unwrap_err();
        assert!(
            matches!(err, ToolError::InvalidArgs { ref name, .. } if name == "Glob"),
            "got {err:?}"
        );
    }

    #[rstest]
    #[case::parent_dir("..")]
    #[case::absolute_outside("/etc")]
    #[tokio::test]
    async fn escaping_paths_are_denied(tree: TempDir, #[case] path: &str) {
        let err = glob(&roots_of(&[&tree]), json!({"pattern": "*", "path": path}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlinks_are_not_listed_or_followed() {
        let tree = sample_tree();
        let outside = TempDir::new().unwrap();
        std::fs::write(outside.path().join("secret.txt"), "").unwrap();
        std::os::unix::fs::symlink(outside.path(), tree.path().join("linkdir")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret.txt"), tree.path().join("l.txt"))
            .unwrap();

        let out = glob(&roots_of(&[&tree]), json!({"pattern": "**/*.txt"}))
            .await
            .unwrap();

        assert_eq!(out, "sub/c.txt");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn symlinked_dir_pointing_outside_is_denied_as_a_path() {
        let tree = sample_tree();
        let outside = TempDir::new().unwrap();
        std::os::unix::fs::symlink(outside.path(), tree.path().join("link")).unwrap();

        let err = glob(&roots_of(&[&tree]), json!({"pattern": "*", "path": "link"}))
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn empty_roots_is_denied() {
        let err = glob(&[], json!({"pattern": "*"})).await.unwrap_err();
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[tokio::test]
    async fn second_root_is_listable_by_absolute_path_and_shown_absolute() {
        let first = sample_tree();
        let second = TempDir::new().unwrap();
        std::fs::write(second.path().join("extra.rs"), "").unwrap();

        let out = glob(
            &roots_of(&[&first, &second]),
            json!({"pattern": "*.rs", "path": second.path().to_str().unwrap()}),
        )
        .await
        .unwrap();

        let shown = second.path().canonicalize().unwrap().join("extra.rs");
        assert_eq!(out, shown.display().to_string());
    }

    #[tokio::test]
    async fn read_only_root_is_listable_by_absolute_path() {
        let rw = sample_tree();
        let ro = TempDir::new().unwrap();
        std::fs::write(ro.path().join("lib.rs"), "").unwrap();
        let roots = [Root::rw(rw.path()), Root::ro(ro.path())];

        let out = glob(
            &roots,
            json!({"pattern": "*.rs", "path": ro.path().to_str().unwrap()}),
        )
        .await
        .expect("an ro root is listable");

        let shown = ro.path().canonicalize().unwrap().join("lib.rs");
        assert_eq!(out, shown.display().to_string());
    }

    async fn glob_with_policy(
        roots: &[Root],
        search: SearchPolicy,
        args: Value,
    ) -> Result<String, ToolError> {
        let mut inv = ToolInvocation::for_test_with_roots("call-1", roots);
        inv.search = search;
        GlobHandler.invoke(inv, args).await
    }

    fn policy(hidden: bool, respect_ignore: bool) -> SearchPolicy {
        SearchPolicy {
            hidden,
            respect_ignore,
        }
    }

    #[rstest]
    #[case::default_finds_parent_ignored_skips_hidden_and_in_tree_ignored(
        policy(false, true),
        &["plain.rs", "(3 paths skipped by ignore rules)"]
    )]
    #[case::hidden_on_counts_the_hidden_ignored_file_too(
        policy(true, true),
        &[".hidden/h.rs", "plain.rs", "(4 paths skipped by ignore rules)"]
    )]
    #[case::ignore_off_no_skipped_line(
        policy(false, false),
        &["build/out1.rs", "build/out2.rs", "ignored.rs", "plain.rs"]
    )]
    #[case::hidden_on_ignore_off_finds_everything(
        policy(true, false),
        &[
            ".hidden/h.rs",
            ".secret/s.rs",
            "build/out1.rs",
            "build/out2.rs",
            "ignored.rs",
            "plain.rs",
        ]
    )]
    #[tokio::test]
    async fn search_policy_controls_hidden_and_ignored_files(
        #[values(".gitignore", ".ignore")] parent_ignore_file: &str,
        #[case] search: SearchPolicy,
        #[case] expected: &[&str],
    ) {
        let tree = parent_ignore_tree(parent_ignore_file);

        let out = glob_with_policy(&tree.roots(), search, json!({"pattern": "**/*.rs"}))
            .await
            .unwrap();

        assert_eq!(out.lines().collect::<Vec<_>>(), expected, "{out}");
    }

    // Exact strings: the footer is the last line, with no trailing newline after it.
    #[rstest]
    #[case::footer_follows_the_last_match(
        json!({"pattern": "**/*.rs"}),
        "plain.rs\n(3 paths skipped by ignore rules)"
    )]
    #[case::count_only_paths_passing_the_pattern(
        json!({"pattern": "build/*"}),
        "No files matched.\n(2 paths skipped by ignore rules)"
    )]
    #[case::no_line_when_no_ignored_path_passes_the_pattern(
        json!({"pattern": "**/*.txt"}),
        "No files matched."
    )]
    #[case::no_line_when_matches_exist_but_nothing_matching_was_skipped(
        json!({"pattern": "plain.rs"}),
        "plain.rs"
    )]
    #[tokio::test]
    async fn skipped_count_line_counts_ignored_files_the_pattern_would_list(
        #[case] args: Value,
        #[case] expected: &str,
    ) {
        let tree = parent_ignore_tree(".gitignore");

        let out = glob_with_policy(&tree.roots(), SearchPolicy::default(), args)
            .await
            .unwrap();

        assert_eq!(out, expected);
    }

    #[rstest]
    #[case::ignore_off(policy(true, false))]
    #[case::ignore_on(policy(true, true))]
    #[tokio::test]
    async fn git_directory_is_never_listed_even_with_hidden_on(#[case] search: SearchPolicy) {
        let tmp = TempDir::new().unwrap();
        for rel in [".git/config", ".git/HEAD", ".hidden/h.rs", "a.rs"] {
            let path = tmp.path().join(rel);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "needle\n").unwrap();
        }

        let out = glob_with_policy(&roots_of(&[&tmp]), search, json!({"pattern": "**/*"}))
            .await
            .unwrap();

        assert_eq!(out, ".hidden/h.rs\na.rs");
    }

    #[test]
    fn handler_metadata_matches_the_contract() {
        assert_eq!(GlobHandler.name(), "Glob");
        assert_eq!(GlobHandler.effect(), ToolEffect::ReadOnly);
        assert!(GlobHandler.requires_jail());
        let schema = GlobHandler.schema();
        assert_eq!(schema["required"], json!(["pattern"]));
        assert!(schema["properties"]["path"].is_object());
    }
}
