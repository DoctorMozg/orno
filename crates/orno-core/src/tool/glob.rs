//! `Glob` tool — list files matching a glob. Read-only effect.

use std::fmt::Write as _;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, instrument};

use super::fs_util::run_blocking;
use super::path_guard::jail_path;
use super::search_util::{
    PathMatcher, WalkOptions, canonical_primary_root, display_path, walk_paths,
};
use super::{ToolEffect, ToolHandler, ToolInvocation};
use crate::error::ToolError;

const MAX_PATHS: u32 = 2000;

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
    #[schemars(description = "Also list directories, with a trailing `/`. Default false.")]
    include_dirs: Option<bool>,
    #[schemars(
        description = "Search hidden files and directories (except `.git`). Default false."
    )]
    include_hidden: Option<bool>,
    #[schemars(description = "Do not honor .gitignore and .ignore files. Default false.")]
    no_ignore: Option<bool>,
    #[schemars(description = "Maximum paths to return. Default 2000, at most 2000.")]
    max_results: Option<u32>,
}

#[derive(Debug, Default, Clone)]
pub struct GlobHandler;

#[async_trait]
impl ToolHandler for GlobHandler {
    fn name(&self) -> &str {
        "Glob"
    }
    fn description(&self) -> &str {
        "List files whose path matches a glob pattern, sorted. Respects .gitignore and \
         skips hidden files unless `no_ignore` or `include_hidden` is set; `include_dirs` adds directories."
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
        let GlobArgs {
            pattern,
            path,
            include_dirs,
            include_hidden,
            no_ignore,
            max_results,
        } = serde_json::from_value(args).map_err(|e| ToolError::InvalidArgs {
            name: "Glob".to_string(),
            message: e.to_string(),
        })?;

        let matcher = PathMatcher::new("Glob", &pattern, false)?;
        let limit = effective_limit(max_results)?;
        let options = WalkOptions {
            include_hidden: include_hidden.unwrap_or(false),
            no_ignore: no_ignore.unwrap_or(false),
        };
        let include_dirs = include_dirs.unwrap_or(false);
        let search_root = jail_path(inv.roots, path.as_deref().unwrap_or(".")).await?;
        let primary_root = canonical_primary_root("Glob", inv.roots)?;
        debug!(search.root = %search_root.display(), "glob started");

        run_blocking("Glob", move || {
            let mut paths: Vec<String> = walk_paths(&search_root, options, include_dirs)
                .filter(|entry| matcher.is_match(&search_root, entry))
                .map(|entry| {
                    let mut shown = display_path(&entry, &primary_root);
                    if entry.is_dir() {
                        shown.push('/');
                    }
                    shown
                })
                .collect();
            paths.sort_unstable();
            Ok(render(paths, limit))
        })
        .await
    }
}

fn effective_limit(requested: Option<u32>) -> Result<usize, ToolError> {
    match requested {
        Some(n @ 1..=MAX_PATHS) => Ok(n as usize),
        Some(n) => Err(ToolError::invalid_input(
            "Glob",
            format!("`max_results` must be between 1 and {MAX_PATHS}, got {n}"),
        )),
        None => Ok(MAX_PATHS as usize),
    }
}

fn render(mut paths: Vec<String>, limit: usize) -> String {
    if paths.is_empty() {
        return "No files matched.".to_string();
    }
    let total = paths.len();
    paths.truncate(limit);
    let mut out = paths.join("\n");
    if total > limit {
        let _ = write!(
            out,
            "\n[truncated: showing first {limit} of {total} matches; narrow `pattern` or `path`]"
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rstest::{fixture, rstest};
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::error::RecoverableKind;
    use crate::tool::search_util::fixtures::{hidden_and_ignored_tree, roots_of, sample_tree};

    #[fixture]
    fn tree() -> TempDir {
        sample_tree()
    }

    async fn glob(roots: &[PathBuf], args: Value) -> Result<String, ToolError> {
        GlobHandler
            .invoke(ToolInvocation::for_test_with_roots("call-1", roots), args)
            .await
    }

    #[rstest]
    #[case::recursive_skips_ignored_and_hidden(json!({"pattern": "**/*.rs"}), "a.rs\nsub/b.rs")]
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

    #[rstest]
    #[case::one_level_with_directories(json!({"pattern": "*", "include_dirs": true}), "a.rs\nbin.dat\nsub/")]
    #[case::files_only_by_default(json!({"pattern": "*"}), "a.rs\nbin.dat")]
    #[case::directory_by_name(json!({"pattern": "s*", "include_dirs": true}), "sub/")]
    #[case::recursive_includes_nested_dirs(
        json!({"pattern": "**/*", "include_dirs": true}),
        "a.rs\nbin.dat\nsub/\nsub/b.rs\nsub/c.txt"
    )]
    #[tokio::test]
    async fn include_dirs_lists_directories_with_a_slash(
        tree: TempDir,
        #[case] args: Value,
        #[case] expected: &str,
    ) {
        let out = glob(&roots_of(&[&tree]), args).await.unwrap();
        assert_eq!(out, expected);
    }

    #[rstest]
    #[case::default_skips_both(json!({"pattern": "**/*.yml"}), "No files matched.")]
    #[case::include_hidden_finds_the_workflow(
        json!({"pattern": "**/*.yml", "include_hidden": true}),
        ".github/workflows/ci.yml"
    )]
    #[case::no_ignore_finds_target(
        json!({"pattern": "target/**/*.txt", "no_ignore": true}),
        "target/debug/out.txt"
    )]
    #[case::ignored_dir_stays_hidden_without_no_ignore(
        json!({"pattern": "target/**/*.txt", "include_hidden": true}),
        "No files matched."
    )]
    #[tokio::test]
    async fn hidden_and_ignored_files_are_opt_in(#[case] args: Value, #[case] expected: &str) {
        let tree = hidden_and_ignored_tree();
        let out = glob(&roots_of(&[&tree]), args).await.unwrap();
        assert_eq!(out, expected);
    }

    #[tokio::test]
    async fn max_results_truncates_with_a_note() {
        let tmp = TempDir::new().unwrap();
        for i in 0..5 {
            std::fs::write(tmp.path().join(format!("f{i}.txt")), "").unwrap();
        }

        let out = glob(
            &roots_of(&[&tmp]),
            json!({"pattern": "*.txt", "max_results": 2}),
        )
        .await
        .unwrap();

        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(&lines[..2], ["f0.txt", "f1.txt"]);
        assert!(lines[2].contains("showing first 2 of 5"), "{out}");
        assert_eq!(lines.len(), 3);
    }

    #[rstest]
    #[case::zero(0)]
    #[case::over_cap(2001)]
    #[tokio::test]
    async fn out_of_range_max_results_is_invalid_input(tree: TempDir, #[case] value: u32) {
        let err = glob(
            &roots_of(&[&tree]),
            json!({"pattern": "*", "max_results": value}),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                ToolError::Recoverable { ref name, kind: RecoverableKind::InvalidInput, .. }
                    if name == "Glob"
            ),
            "got {err:?}"
        );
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
    #[tokio::test]
    async fn invalid_pattern_is_recoverable_invalid_input(tree: TempDir) {
        let err = glob(&roots_of(&[&tree]), json!({"pattern": "[z-a"}))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ToolError::Recoverable { ref name, kind: RecoverableKind::InvalidInput, .. }
                    if name == "Glob"
            ),
            "got {err:?}"
        );
    }

    #[rstest]
    #[tokio::test]
    async fn missing_pattern_is_invalid_args(tree: TempDir) {
        let err = glob(&roots_of(&[&tree]), json!({})).await.unwrap_err();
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

    #[test]
    fn handler_metadata_matches_the_contract() {
        assert_eq!(GlobHandler.name(), "Glob");
        assert_eq!(GlobHandler.effect(), ToolEffect::ReadOnly);
        assert!(GlobHandler.requires_jail());
        let schema = GlobHandler.schema();
        assert_eq!(schema["required"], json!(["pattern"]));
        for field in [
            "path",
            "include_dirs",
            "include_hidden",
            "no_ignore",
            "max_results",
        ] {
            assert!(schema["properties"][field].is_object(), "missing {field}");
        }
    }
}
