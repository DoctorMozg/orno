use rstest::{fixture, rstest};
use serde_json::json;
use tempfile::TempDir;

use super::*;
use crate::error::RecoverableKind;
use crate::middleware::MiddlewareConfig;
use crate::pipeline::{Root, SearchPolicy};
use crate::tool::search_util::fixtures::{
    parent_ignore_tree, roots_of, sample_tree, skipped_footer_tree,
};

#[fixture]
fn tree() -> TempDir {
    sample_tree()
}

async fn grep(roots: &[Root], args: Value) -> Result<String, ToolError> {
    GrepHandler
        .invoke(ToolInvocation::for_test_with_roots("call-1", roots), args)
        .await
}

#[tokio::test]
async fn private_search_omits_unrepresentable_hits() {
    let root = TempDir::new().unwrap();
    std::fs::write(root.path().join("valid.txt"), "needle safe sibling\n").unwrap();
    std::fs::write(
        root.path().join("invalid.txt"),
        b"needle half\xffidentifier\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt as _;
        let path = std::ffi::OsStr::from_bytes(b"invalid\xfffilename");
        std::fs::write(
            root.path().join(path),
            "needle content under invalid path\n",
        )
        .unwrap();
    }
    let roots = [Root::rw(root.path())];
    let policy: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
    let policy = policy.resolve(None);
    let args = json!({"pattern": "needle"});

    let legacy = grep(&roots, args.clone()).await.unwrap();
    assert!(legacy.contains("half\u{fffd}identifier"));

    let mut inv = ToolInvocation::for_test_with_roots("private-match", &roots);
    inv.middleware = Some(&policy);
    let protected = GrepHandler.invoke(inv, args).await.unwrap();
    assert!(protected.contains("valid.txt:1:needle safe sibling"));
    assert!(protected.contains("[Grep match omitted: unsupported text encoding]"));
    assert!(!protected.contains("half"));
    assert!(!protected.contains("identifier"));
    assert!(!protected.contains("invalid"));
}

#[tokio::test]
async fn missing_primary_root_uses_safe_metadata_under_privacy() {
    let home = TempDir::new().unwrap();
    let other = TempDir::new().unwrap();
    let private = "missing-root@example.test";
    let roots = [Root::rw(home.path().join(private)), Root::rw(other.path())];
    let policy: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
    let policy = policy.resolve(None);
    for middleware in [None, Some(&policy)] {
        let mut inv = ToolInvocation::for_test_with_roots("root-check", &roots);
        inv.middleware = middleware;
        let args = json!({"path": other.path(), "pattern": "needle"});
        let error = GrepHandler.invoke(inv, args).await.unwrap_err();
        let ToolError::Recoverable { kind, message, .. } = error else {
            panic!("expected recoverable error: {error:?}");
        };
        assert_eq!(kind, RecoverableKind::NotFound);
        assert_eq!(message.contains(private), middleware.is_none());
    }
}

#[rstest]
#[case::case_sensitive_skips_ignored_hidden_binary(
    json!({"pattern": "needle"}),
    "a.rs:2:let needle = 1;\n(1 paths skipped by ignore rules)\n"
)]
#[case::case_insensitive(
    json!({"pattern": "needle", "case_insensitive": true}),
    "a.rs:2:let needle = 1;\nsub/b.rs:1:Needle here\n(1 paths skipped by ignore rules)\n"
)]
#[case::extension_glob_matches_any_depth(
    json!({"pattern": "(?i)needle|nothing", "glob": "*.txt"}),
    "sub/c.txt:1:nothing\n"
)]
#[case::path_glob(
    json!({"pattern": "(?i)needle", "glob": "sub/*.rs"}),
    "sub/b.rs:1:Needle here\n"
)]
#[case::subdirectory_paths_stay_root_relative(
    json!({"pattern": "(?i)needle", "path": "sub"}),
    "sub/b.rs:1:Needle here\n"
)]
#[case::single_file(
    json!({"pattern": "main", "path": "a.rs"}),
    "a.rs:1:fn main() {}\n"
)]
#[case::no_match(
    json!({"pattern": "zzz-absent"}),
    "No matches found.\n(1 paths skipped by ignore rules)"
)]
#[tokio::test]
async fn searches_the_tree(tree: TempDir, #[case] args: Value, #[case] expected: &str) {
    let out = grep(&roots_of(&[&tree]), args).await.unwrap();
    assert_eq!(out, expected);
}

#[rstest]
#[case::under_limit(10, 10, false)]
#[case::over_limit(3, 10, true)]
#[tokio::test]
async fn limit_truncates_with_a_note(
    #[case] max_results: u32,
    #[case] lines_in_file: usize,
    #[case] truncated: bool,
) {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(lines_in_file)).unwrap();

    let out = grep(
        &roots_of(&[&tmp]),
        json!({"pattern": "hit", "max_results": max_results}),
    )
    .await
    .unwrap();

    let hits = out.lines().filter(|l| l.starts_with("many.txt:")).count();
    assert_eq!(hits, (max_results as usize).min(lines_in_file));
    assert_eq!(out.contains("[truncated:"), truncated, "{out}");
}

#[tokio::test]
async fn truncated_search_keeps_an_exact_small_footer() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("a.rs"), "hit\nhit\n").unwrap();
    std::fs::write(tmp.path().join(".gitignore"), "z/ignored.rs\n").unwrap();
    let later = tmp.path().join("z");
    std::fs::create_dir(&later).unwrap();
    std::fs::write(later.join("ignored.rs"), "hit\n").unwrap();

    let out = grep(
        &roots_of(&[&tmp]),
        json!({"pattern": "hit", "max_results": 1}),
    )
    .await
    .unwrap();

    assert_eq!(
        out,
        "a.rs:1:hit\n[truncated: showing first 1 matches; narrow `pattern`, `path` or `glob`]\n(1 paths skipped by ignore rules)\n"
    );
}

#[tokio::test]
async fn requested_limit_is_clamped_to_the_hard_cap() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(2100)).unwrap();

    let out = grep(
        &roots_of(&[&tmp]),
        json!({"pattern": "hit", "max_results": 50_000}),
    )
    .await
    .unwrap();

    assert_eq!(
        out.lines().filter(|l| l.starts_with("many.txt:")).count(),
        2000
    );
    assert!(out.contains("[truncated: showing first 2000"), "{out}");
}

#[tokio::test]
async fn default_limit_is_200() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("many.txt"), "hit\n".repeat(250)).unwrap();

    let out = grep(&roots_of(&[&tmp]), json!({"pattern": "hit"}))
        .await
        .unwrap();

    assert_eq!(
        out.lines().filter(|l| l.starts_with("many.txt:")).count(),
        200
    );
    assert!(out.contains("[truncated: showing first 200"), "{out}");
}

#[tokio::test]
async fn very_long_lines_are_clipped() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("min.js"), format!("{}\n", "x".repeat(5000))).unwrap();

    let out = grep(&roots_of(&[&tmp]), json!({"pattern": "x"}))
        .await
        .unwrap();

    assert!(out.len() < 700, "line not clipped: {} bytes", out.len());
    assert!(out.contains("[line truncated]"));
}

#[tokio::test]
async fn crlf_is_stripped_and_invalid_utf8_decoded_lossily() {
    let tmp = TempDir::new().unwrap();
    std::fs::write(tmp.path().join("w.txt"), b"win line\r\nok\xffend\n").unwrap();

    let out = grep(&roots_of(&[&tmp]), json!({"pattern": "win|ok"}))
        .await
        .unwrap();

    assert_eq!(out, "w.txt:1:win line\nw.txt:2:ok\u{fffd}end\n");
}

#[rstest]
#[case::ignore_on(true)]
#[case::ignore_off(false)]
#[tokio::test]
async fn private_grep_checks_paths_and_clips_on_a_utf8_boundary(#[case] respect_ignore: bool) {
    let tree = TempDir::new().unwrap();
    std::fs::write(tree.path().join(".gitignore"), "fixture-private.rs\n").unwrap();
    let prefix = "x".repeat(MAX_LINE_BYTES - 1);
    std::fs::write(tree.path().join("café.rs"), format!("{prefix}é\n")).unwrap();
    std::fs::write(tree.path().join("fixture-private.rs"), "é\n").unwrap();
    let roots = roots_of(&[&tree]);
    let middleware: MiddlewareConfig = serde_json::from_value(json!({
        "pii": {"recognizers": [{
            "id": "test_path",
            "kind": "regex",
            "pattern": "fixture-private",
            "action": "redact"
        }]}
    }))
    .unwrap();
    let middleware = middleware.resolve(None);
    let mut inv = ToolInvocation::for_test_with_roots("protected-grep", &roots);
    inv.search = policy(false, respect_ignore);
    inv.middleware = Some(&middleware);
    let out = GrepHandler
        .invoke(inv, json!({"pattern": "é", "glob": "*.rs"}))
        .await
        .unwrap();
    let tail = if respect_ignore {
        "(1 paths skipped by ignore rules)\n"
    } else {
        "[REDACTED:REGEX].rs:1:é\n"
    };
    assert_eq!(
        out,
        format!("café.rs:1:{prefix}... [line truncated]\n{tail}")
    );
}

#[tokio::test]
async fn binary_marker_after_the_first_buffer_stops_the_scan() {
    let tmp = TempDir::new().unwrap();
    let mut body = "needle\n".repeat(2000).into_bytes();
    body.extend_from_slice(b"\0tail\n");
    std::fs::write(tmp.path().join("late.bin"), body).unwrap();

    let out = grep(&roots_of(&[&tmp]), json!({"pattern": "tail"}))
        .await
        .unwrap();

    assert_eq!(out, "No matches found.");
}

#[rstest]
#[case::bad_regex(json!({"pattern": "("}), "invalid regex")]
#[case::empty_pattern(json!({"pattern": ""}), "must not be empty")]
#[case::zero_limit(json!({"pattern": "a", "max_results": 0}), "at least 1")]
#[case::bad_glob(json!({"pattern": "a", "glob": "[z-a"}), "invalid glob")]
#[case::missing_pattern(json!({}), "pattern")]
#[case::unknown_field(json!({"pattern": "a", "nope": 1}), "nope")]
#[case::hidden_is_not_a_model_argument(json!({"pattern": "a", "hidden": true}), "hidden")]
#[case::respect_ignore_is_not_a_model_argument(
    json!({"pattern": "a", "respect_ignore": false}),
    "respect_ignore"
)]
#[tokio::test]
async fn malformed_arguments_are_invalid_args(
    tree: TempDir,
    #[case] args: Value,
    #[case] needle: &str,
) {
    let err = grep(&roots_of(&[&tree]), args).await.unwrap_err();
    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "Grep");
            assert!(message.contains(needle), "{message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[rstest]
#[case::parent_dir("..")]
#[case::nested_parent_dir("sub/../..")]
#[case::absolute_outside("/etc")]
#[tokio::test]
async fn escaping_paths_are_denied(tree: TempDir, #[case] path: &str) {
    let err = grep(&roots_of(&[&tree]), json!({"pattern": "x", "path": path}))
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_dir_pointing_outside_is_denied_as_a_path() {
    let tree = sample_tree();
    let outside = TempDir::new().unwrap();
    std::fs::write(outside.path().join("secret.txt"), "needle\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), tree.path().join("link")).unwrap();

    let err = grep(
        &roots_of(&[&tree]),
        json!({"pattern": "needle", "path": "link"}),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn walk_does_not_follow_symlinks_out_of_the_root() {
    let tree = sample_tree();
    let outside = TempDir::new().unwrap();
    std::fs::write(outside.path().join("secret.txt"), "needle\n").unwrap();
    std::os::unix::fs::symlink(outside.path(), tree.path().join("linkdir")).unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("secret.txt"),
        tree.path().join("linkfile.txt"),
    )
    .unwrap();

    let out = grep(&roots_of(&[&tree]), json!({"pattern": "needle"}))
        .await
        .unwrap();

    assert_eq!(
        out,
        "a.rs:2:let needle = 1;\n(1 paths skipped by ignore rules)\n"
    );
}

#[tokio::test]
async fn empty_roots_is_denied() {
    let err = grep(&[], json!({"pattern": "x"})).await.unwrap_err();
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[tokio::test]
async fn second_root_is_searchable_by_absolute_path_and_shown_absolute() {
    let first = sample_tree();
    let second = TempDir::new().unwrap();
    std::fs::write(second.path().join("extra.rs"), "needle two\n").unwrap();
    let roots = roots_of(&[&first, &second]);

    let out = grep(
        &roots,
        json!({"pattern": "needle", "path": second.path().to_str().unwrap()}),
    )
    .await
    .unwrap();

    let shown = second.path().canonicalize().unwrap().join("extra.rs");
    assert_eq!(out, format!("{}:1:needle two\n", shown.display()));
}

#[tokio::test]
async fn default_search_dir_is_the_first_root_only() {
    let first = sample_tree();
    let second = TempDir::new().unwrap();
    std::fs::write(second.path().join("extra.rs"), "needle two\n").unwrap();

    let out = grep(&roots_of(&[&first, &second]), json!({"pattern": "needle"}))
        .await
        .unwrap();

    assert_eq!(
        out,
        "a.rs:2:let needle = 1;\n(1 paths skipped by ignore rules)\n"
    );
}

#[tokio::test]
async fn path_outside_every_root_is_denied_naming_all_roots() {
    let first = sample_tree();
    let second = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();

    let err = grep(
        &roots_of(&[&first, &second]),
        json!({"pattern": "x", "path": outside.path().to_str().unwrap()}),
    )
    .await
    .unwrap_err();

    match err {
        ToolError::Denied { reason, .. } => {
            assert!(
                reason.contains(&second.path().display().to_string()),
                "{reason}"
            );
        },
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[tokio::test]
async fn read_only_root_is_searchable_by_absolute_path() {
    let rw = sample_tree();
    let ro = TempDir::new().unwrap();
    std::fs::write(ro.path().join("lib.rs"), "needle in ro\n").unwrap();
    let roots = [Root::rw(rw.path()), Root::ro(ro.path())];

    let out = grep(
        &roots,
        json!({"pattern": "needle", "path": ro.path().to_str().unwrap()}),
    )
    .await
    .expect("an ro root is searchable");

    let shown = ro.path().canonicalize().unwrap().join("lib.rs");
    assert_eq!(out, format!("{}:1:needle in ro\n", shown.display()));
}

async fn grep_with_policy(
    roots: &[Root],
    search: SearchPolicy,
    args: Value,
) -> Result<String, ToolError> {
    let mut inv = ToolInvocation::for_test_with_roots("call-1", roots);
    inv.search = search;
    GrepHandler.invoke(inv, args).await
}

fn policy(hidden: bool, respect_ignore: bool) -> SearchPolicy {
    SearchPolicy {
        hidden,
        respect_ignore,
    }
}

const EVERY_HIT: &[&str] = &[
    ".hidden/h.rs:1:needle hidden",
    ".secret/s.rs:1:needle secret",
    "build/out1.rs:1:needle build one",
    "build/out2.rs:1:needle build two",
    "ignored.rs:1:needle ignored",
    "plain.rs:1:needle plain",
];

#[rstest]
#[case::default_finds_parent_ignored_skips_hidden_and_in_tree_ignored(
    policy(false, true),
    &["plain.rs:1:needle plain", "(3 paths skipped by ignore rules)"]
)]
#[case::hidden_on_counts_the_hidden_ignored_file_too(
    policy(true, true),
    &[
        ".hidden/h.rs:1:needle hidden",
        "plain.rs:1:needle plain",
        "(4 paths skipped by ignore rules)",
    ]
)]
#[case::ignore_off_no_skipped_line(
    policy(false, false),
    &[
        "build/out1.rs:1:needle build one",
        "build/out2.rs:1:needle build two",
        "ignored.rs:1:needle ignored",
        "plain.rs:1:needle plain",
    ]
)]
#[case::hidden_on_ignore_off_finds_everything(policy(true, false), EVERY_HIT)]
#[tokio::test]
async fn search_policy_controls_hidden_and_ignored_files(
    #[values(".gitignore", ".ignore")] parent_ignore_file: &str,
    #[case] search: SearchPolicy,
    #[case] expected: &[&str],
) {
    let tree = parent_ignore_tree(parent_ignore_file);

    let out = grep_with_policy(&tree.roots(), search, json!({"pattern": "needle"}))
        .await
        .unwrap();

    assert_eq!(out.lines().collect::<Vec<_>>(), expected, "{out}");
}

#[rstest]
#[case::default_policy(
    SearchPolicy::default(),
    &["plain.rs:1:needle plain", "(3 paths skipped by ignore rules)"]
)]
#[case::hidden_on_ignore_off_has_no_skipped_line(policy(true, false), EVERY_HIT)]
#[tokio::test]
async fn private_search_applies_the_search_policy_and_skipped_line(
    #[case] search: SearchPolicy,
    #[case] expected: &[&str],
) {
    let tree = parent_ignore_tree(".gitignore");
    let roots = tree.roots();
    let middleware: MiddlewareConfig = serde_json::from_value(json!({"pii":{}})).unwrap();
    let middleware = middleware.resolve(None);
    let mut inv = ToolInvocation::for_test_with_roots("private-policy", &roots);
    inv.middleware = Some(&middleware);
    inv.search = search;

    let out = GrepHandler
        .invoke(inv, json!({"pattern": "needle"}))
        .await
        .unwrap();

    assert_eq!(out.lines().collect::<Vec<_>>(), expected, "{out}");
}

#[rstest]
#[case::capped(true, "kept.rs:1:needle\n(ignored-path count incomplete)\n")]
#[case::exact(false, "kept.rs:1:needle\n")]
#[tokio::test]
async fn zero_skipped_matches_report_only_an_incomplete_count(
    #[case] capped: bool,
    #[case] expected: &str,
) {
    let tree = skipped_footer_tree(capped);
    let out = grep(
        &roots_of(&[&tree]),
        json!({"pattern": "needle", "glob": "*.rs"}),
    )
    .await
    .unwrap();
    assert_eq!(out, expected);
}

#[tokio::test]
async fn grep_orders_by_path_components_before_applying_the_limit() {
    let tree = TempDir::new().unwrap();
    std::fs::create_dir(tree.path().join("a")).unwrap();
    for file in ["a-b.rs", "a/z.rs"] {
        std::fs::write(tree.path().join(file), "needle\n").unwrap();
    }
    let out = grep(
        &roots_of(&[&tree]),
        json!({"pattern": "needle", "glob": "*.rs", "max_results": 1}),
    )
    .await
    .unwrap();
    let nested = Path::new("a").join("z.rs");
    assert_eq!(
        out,
        format!(
            "{}:1:needle\n[truncated: showing first 1 matches; narrow `pattern`, `path` or `glob`]\n",
            nested.display()
        )
    );
}

// Exact strings: the footer ends with a newline only when the text before it did.
#[rstest]
#[case::footer_follows_the_last_hit(
    json!({"pattern": "needle"}),
    "plain.rs:1:needle plain\n(3 paths skipped by ignore rules)\n"
)]
#[case::content_is_not_part_of_the_count(
    json!({"pattern": "zzz-absent"}),
    "No matches found.\n(3 paths skipped by ignore rules)"
)]
#[case::count_only_paths_passing_the_glob(
    json!({"pattern": "needle", "glob": "build/*"}),
    "No matches found.\n(2 paths skipped by ignore rules)"
)]
#[case::no_line_when_no_ignored_path_passes_the_glob(
    json!({"pattern": "needle", "glob": "*.txt"}),
    "No matches found."
)]
#[case::no_line_when_nothing_matching_was_skipped(
    json!({"pattern": "needle", "glob": "plain.rs"}),
    "plain.rs:1:needle plain\n"
)]
#[tokio::test]
async fn skipped_count_line_counts_ignored_files_the_path_filter_would_search(
    #[case] args: Value,
    #[case] expected: &str,
) {
    let tree = parent_ignore_tree(".gitignore");

    let out = grep_with_policy(&tree.roots(), SearchPolicy::default(), args)
        .await
        .unwrap();

    assert_eq!(out, expected);
}

#[tokio::test]
async fn skipped_count_line_comes_after_the_truncation_note() {
    let tree = parent_ignore_tree(".gitignore");
    std::fs::write(tree.root.join("plain.rs"), "needle one\nneedle two\n").unwrap();

    let out = grep_with_policy(
        &tree.roots(),
        SearchPolicy::default(),
        json!({"pattern": "needle", "max_results": 1}),
    )
    .await
    .unwrap();

    assert_eq!(
        out,
        "plain.rs:1:needle one\n\
             [truncated: showing first 1 matches; narrow `pattern`, `path` or `glob`]\n\
             (3 paths skipped by ignore rules)\n"
    );
}

#[rstest]
#[case::ignore_off(policy(true, false))]
#[case::ignore_on(policy(true, true))]
#[tokio::test]
async fn git_directory_is_never_searched_even_with_hidden_on(#[case] search: SearchPolicy) {
    let tmp = TempDir::new().unwrap();
    for (rel, body) in [
        (".git/config", "needle in git config\n"),
        (".git/HEAD", "needle in head\n"),
        (".hidden/h.rs", "needle hidden\n"),
        ("a.rs", "let needle = 1;\n"),
    ] {
        let path = tmp.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }

    let out = grep_with_policy(&roots_of(&[&tmp]), search, json!({"pattern": "needle"}))
        .await
        .unwrap();

    assert_eq!(
        out,
        ".hidden/h.rs:1:needle hidden\na.rs:1:let needle = 1;\n"
    );
}

#[test]
fn handler_metadata_matches_the_contract() {
    assert_eq!(GrepHandler.name(), "Grep");
    assert_eq!(GrepHandler.effect(), ToolEffect::ReadOnly);
    assert!(GrepHandler.requires_jail());
    let schema = GrepHandler.schema();
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["required"], json!(["pattern"]));
    for field in ["pattern", "path", "glob", "case_insensitive", "max_results"] {
        assert!(schema["properties"][field].is_object(), "missing {field}");
    }
}
