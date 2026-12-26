use std::path::{Path, PathBuf};

use tempfile::TempDir;

use super::walk::search_files_capped;
use super::{
    IGNORED_ENTRY_LIMIT, PathMatcher, SKIPPED_COUNT_CAP, Skipped, display_path, fixtures,
    measurement, push_skipped_line, search_files,
};
use crate::pipeline::{Root, SearchPolicy};

fn tree_of(files: &[&str]) -> TempDir {
    let tmp = TempDir::new().expect("create tempdir");
    for rel in files {
        let path = tmp.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
        std::fs::write(path, "needle\n").expect("seed file");
    }
    std::fs::write(tmp.path().join(".gitignore"), "ignored/\n").expect("seed .gitignore");
    tmp
}

fn policy(hidden: bool, respect_ignore: bool) -> SearchPolicy {
    SearchPolicy {
        hidden,
        respect_ignore,
    }
}

fn relative_walk(dir: &Path, opts: SearchPolicy) -> Vec<String> {
    let (mut selected, _) = search_files(dir, opts, None);
    selected.sort_unstable();
    selected
        .into_iter()
        .map(|file| display_path(&file, dir))
        .collect()
}

const SIX_IGNORED: &[&str] = &[
    "ignored/f0.rs",
    "ignored/f1.rs",
    "ignored/f2.rs",
    "ignored/f3.rs",
    "ignored/f4.rs",
    "ignored/f5.txt",
];

#[test]
fn skipped_count_cap_is_ten_thousand() {
    assert_eq!(SKIPPED_COUNT_CAP, 10_000);
}

#[test]
fn count_stops_at_the_cap_when_more_paths_are_ignored() {
    let tree = tree_of(SIX_IGNORED);

    let skipped = search_files_capped(tree.path(), policy(false, true), None, 3).1;

    assert_eq!(
        skipped,
        Skipped {
            paths: 3,
            capped: true
        }
    );
}

#[test]
fn count_below_the_cap_is_exact_and_not_capped() {
    let mut files = SIX_IGNORED.to_vec();
    files.push("kept.rs");
    let tree = tree_of(&files);

    let skipped = search_files_capped(tree.path(), policy(false, true), None, 10).1;

    assert_eq!(
        skipped,
        Skipped {
            paths: 6,
            capped: false
        }
    );
}

#[test]
fn count_only_includes_paths_passing_the_filter() {
    let mut files = SIX_IGNORED.to_vec();
    files.push("kept.rs");
    let tree = tree_of(&files);
    let only_txt = PathMatcher::new("Glob", "**/*.txt", false).unwrap();

    let skipped = search_files_capped(tree.path(), policy(false, true), Some(&only_txt), 10).1;

    assert_eq!(
        skipped,
        Skipped {
            paths: 1,
            capped: false
        }
    );
}

#[test]
fn count_is_zero_when_ignore_rules_are_off() {
    let tree = tree_of(SIX_IGNORED);

    let skipped = search_files(tree.path(), policy(false, false), None).1;

    assert_eq!(skipped, Skipped::default());
}

#[test]
fn default_counter_reports_an_exact_small_count() {
    let tree = tree_of(SIX_IGNORED);

    let skipped = search_files(tree.path(), policy(false, true), None).1;

    assert_eq!(
        skipped,
        Skipped {
            paths: 6,
            capped: false
        }
    );
}

/// Ignored paths interleave with kept ones and nest: four are ignored for
/// `hidden: false` (`b.log`, `ignored/d.rs`, `ignored/sub/f.rs`, `z.log`), five with
/// `.secret/s.rs` once hidden files are walked.
fn interleaved_tree() -> TempDir {
    let tmp = TempDir::new().expect("create tempdir");
    for rel in [
        "a.rs",
        "b.log",
        "c.rs",
        "ignored/d.rs",
        "e.rs",
        "ignored/sub/f.rs",
        "z.log",
        ".secret/s.rs",
    ] {
        let path = tmp.path().join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).expect("mkdir");
        std::fs::write(path, "needle\n").expect("seed file");
    }
    std::fs::write(tmp.path().join(".gitignore"), "ignored/\n*.log\n.secret/\n")
        .expect("seed .gitignore");
    tmp
}

// `capped` is true iff the count reached the cap, so N == cap reads `N+`.
#[rstest::rstest]
#[case::exact_count_below_a_large_cap(policy(false, true), 100, 4, false)]
#[case::cap_hit_mid_walk_after_kept_files(policy(false, true), 2, 2, true)]
#[case::count_equal_to_the_cap_is_capped(policy(false, true), 4, 4, true)]
#[case::one_below_the_count_is_capped(policy(false, true), 3, 3, true)]
#[case::hidden_on_counts_the_hidden_ignored_file(policy(true, true), 100, 5, false)]
#[case::hidden_on_count_equal_to_the_cap_is_capped(policy(true, true), 5, 5, true)]
fn capped_count_over_interleaved_and_nested_ignores(
    #[case] opts: SearchPolicy,
    #[case] cap: usize,
    #[case] paths: usize,
    #[case] capped: bool,
) {
    let tree = interleaved_tree();

    let skipped = search_files_capped(tree.path(), opts, None, cap).1;

    assert_eq!(skipped, Skipped { paths, capped });
}

#[test]
fn skipped_line_at_the_cap_reads_cap_plus() {
    let mut out = "a.rs".to_string();

    push_skipped_line(
        &mut out,
        Skipped {
            paths: SKIPPED_COUNT_CAP,
            capped: true,
        },
    );

    assert_eq!(out, "a.rs\n(10000+ paths skipped by ignore rules)");
}

#[test]
fn skipped_line_below_the_cap_has_no_plus() {
    let mut out = "a.rs".to_string();

    push_skipped_line(
        &mut out,
        Skipped {
            paths: 5,
            capped: false,
        },
    );

    assert_eq!(out, "a.rs\n(5 paths skipped by ignore rules)");
}

#[test]
fn nothing_skipped_adds_no_line() {
    let mut out = "a.rs".to_string();

    push_skipped_line(&mut out, Skipped::default());

    assert_eq!(out, "a.rs");
}

#[test]
fn walk_skips_the_git_directory_even_when_hidden_files_are_shown() {
    let tree = tree_of(&[".git/config", ".git/HEAD", ".hidden/h.rs", "a.rs"]);

    for opts in [policy(true, false), policy(true, true)] {
        let files = relative_walk(tree.path(), opts);
        assert_eq!(files, [".gitignore", ".hidden/h.rs", "a.rs"], "{opts:?}");
    }
}

#[test]
fn respects_ignore_source_precedence_and_nested_whitelists() {
    let tree = tree_of(&[
        "exact.rs",
        "local.rs",
        "outer.rs",
        "child/outer.rs",
        "child/local.rs",
        "child/include.rs",
        "child/drop.rs",
        ".visible/keep.rs",
        ".visible/outer.rs",
        ".ignored/invisible.rs",
        ".git/info/exclude",
    ]);
    let root = tree.path();
    for (file, rules) in [
        (".git/info/exclude", "*.rs\n"),
        (
            ".gitignore",
            "!exact.rs\nouter.rs\n!local.rs\n!.visible/\n!.visible/keep.rs\n",
        ),
        (".ignore", "local.rs\n.ignored/\n"),
        ("child/.gitignore", "!outer.rs\n!local.rs\n!include.rs\n"),
    ] {
        std::fs::write(root.join(file), rules).unwrap();
    }

    let (mut kept, skipped) = search_files(root, policy(false, true), None);
    kept.sort_unstable();
    let rendered: Vec<_> = kept.iter().map(|path| display_path(path, root)).collect();
    let expected = [
        ".visible/keep.rs",
        "child/include.rs",
        "child/outer.rs",
        "exact.rs",
    ]
    .map(|path| {
        Path::new(path)
            .components()
            .collect::<PathBuf>()
            .display()
            .to_string()
    });
    assert_eq!(rendered, expected);
    assert_eq!(
        skipped,
        Skipped {
            paths: 4,
            capped: false
        }
    );
}

#[test]
fn literal_prefix_prunes_disjoint_ignored_subtrees() {
    let tree = fixtures::skipped_footer_tree(true);
    std::fs::create_dir(tree.path().join("src")).unwrap();
    std::fs::write(tree.path().join("src/code.rs"), "needle\n").unwrap();
    let matcher = PathMatcher::new("Glob", "src/**/*.rs", false).unwrap();

    let (kept, skipped) = search_files(tree.path(), policy(false, true), Some(&matcher));

    assert_eq!(kept, [tree.path().join("src/code.rs")]);
    assert_eq!(skipped, Skipped::default());
}

#[cfg(target_os = "linux")]
#[test]
fn stopping_an_ordered_search_with_ignore_off_leaves_later_directories_unopened() {
    use std::mem::MaybeUninit;

    use rustix::{fs::inotify, io::Errno};

    let tree = tree_of(&["a.rs", "z/later.rs"]);
    let later = tree.path().join("z");
    let watch =
        inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC).unwrap();
    inotify::add_watch(&watch, &later, inotify::WatchFlags::OPEN).unwrap();
    let mut buffer = [MaybeUninit::uninit(); 128];
    let mut events = inotify::Reader::new(watch, &mut buffer);
    let mut visited = Vec::new();
    let skipped = super::visit_ordered_files(tree.path(), policy(false, false), None, |file| {
        visited.push(file);
        false
    });
    assert_eq!(visited, [tree.path().join("a.rs")]);
    assert_eq!(skipped, Skipped::default());
    assert!(matches!(events.next(), Err(Errno::AGAIN)));

    let _opened = std::fs::read_dir(&later).unwrap();
    assert!(
        events
            .next()
            .unwrap()
            .events()
            .contains(inotify::ReadFlags::OPEN)
    );
}

#[cfg(debug_assertions)]
#[test]
fn stopped_ordered_search_bounds_footer_only_directory_entries() {
    let tree = tree_of(&["a.rs"]);
    let later = tree.path().join("z");
    std::fs::create_dir(&later).unwrap();
    for file in 0..100_002 {
        std::fs::write(later.join(format!("{file}.txt")), "").unwrap();
    }

    let mut visited = Vec::new();
    super::NORMAL_READ_DIR_ENTRIES.set(0);
    let skipped = super::visit_ordered_files(tree.path(), SearchPolicy::default(), None, |file| {
        visited.push(file);
        false
    });
    let enumerated = super::NORMAL_READ_DIR_ENTRIES.get() - 3;

    assert_eq!(visited, [tree.path().join("a.rs")]);
    assert_eq!(enumerated, 99_999, "one step opened the directory");
    assert_eq!(
        skipped,
        Skipped {
            paths: 0,
            capped: true
        }
    );
}

#[cfg(debug_assertions)]
#[test]
fn stopped_ordered_search_stops_reading_the_directory_when_the_count_caps() {
    let tree = tree_of(&["a.rs", "z/one.rs", "z/two.rs", "z/three.rs", "z/four.rs"]);
    std::fs::write(tree.path().join(".gitignore"), "z/*.rs\n").unwrap();
    let search = super::walk::Search {
        root: tree.path(),
        matcher: None,
        policy: SearchPolicy::default(),
    };

    super::NORMAL_READ_DIR_ENTRIES.set(0);
    let skipped = search.walk(true, 2, |_| false);
    let enumerated = super::NORMAL_READ_DIR_ENTRIES.get() - 3;

    assert_eq!(
        skipped,
        Skipped {
            paths: 2,
            capped: true
        }
    );
    assert_eq!(enumerated, 2, "entries in the footer-only directory");
}

#[test]
fn probe_budget_is_shared_across_ignored_directories() {
    let tree = tree_of(&[]);
    std::fs::write(tree.path().join(".gitignore"), "left/\nright/\n").unwrap();
    for dir in ["left", "right"] {
        std::fs::create_dir(tree.path().join(dir)).unwrap();
        for file in 0..=IGNORED_ENTRY_LIMIT / 2 {
            std::fs::write(tree.path().join(dir).join(format!("{file}.txt")), "").unwrap();
        }
    }
    let matcher = PathMatcher::new("Glob", "**/*.txt", false).unwrap();

    let (kept, skipped) = search_files(tree.path(), policy(false, true), Some(&matcher));

    assert!(kept.is_empty());
    assert_eq!(
        skipped,
        Skipped {
            paths: IGNORED_ENTRY_LIMIT,
            capped: true
        }
    );
}

const MEASURE_VISIBLE_FILES: usize = 1_000;
const MEASURE_IGNORED_FILES: usize = 101_024;
const MEASURE_FIXTURE_SEED: &str = "u13-search-v1";

fn search_measurement_fixture() -> (TempDir, blake3::Hash) {
    let tmp = TempDir::new().expect("create measurement directory");
    let mut hasher = blake3::Hasher::new();
    hasher.update(MEASURE_FIXTURE_SEED.as_bytes());
    let mut write = |rel: &str, body: &[u8]| {
        std::fs::write(tmp.path().join(rel), body).expect("write measurement file");
        hasher.update(rel.as_bytes());
        hasher.update(b"\0");
        hasher.update(body);
        hasher.update(b"\0");
    };
    std::fs::create_dir(tmp.path().join("z-ignored")).expect("create ignored directory");
    write(".gitignore", b"z-ignored/\n");
    for index in (0..MEASURE_VISIBLE_FILES).rev() {
        write(&format!("a-{index:04}.rs"), b"needle\n");
    }
    for index in 0..MEASURE_IGNORED_FILES - 1 {
        write(&format!("z-ignored/{index:06}.log"), b"needle\n");
    }
    write("z-ignored/zz-sentinel.rs", b"needle\n");
    (tmp, hasher.finalize())
}

async fn measure_search_walk() -> (blake3::Hash, String, u128) {
    use crate::tool::{GlobHandler, ToolHandler, ToolInvocation};

    let (tree, hash) = search_measurement_fixture();
    let roots = [Root::rw(tree.path())];
    let args = serde_json::json!({"pattern": "**/*.rs"});
    let started = std::time::Instant::now();
    let out = GlobHandler
        .invoke(
            ToolInvocation::for_test_with_roots("measure-glob", &roots),
            args,
        )
        .await
        .expect("Glob measurement");
    let elapsed_ns = started.elapsed().as_nanos();
    (hash, out, elapsed_ns)
}

async fn search_measurement_grep_control() {
    use crate::tool::{GrepHandler, ToolHandler, ToolInvocation};

    let tmp = TempDir::new().expect("create Grep control directory");
    for (name, body) in [
        ("keep.rs", "quiet\nneedle\n"),
        ("quiet.rs", "quiet\n"),
        ("filtered.txt", "needle\n"),
    ] {
        std::fs::write(tmp.path().join(name), body).expect("write Grep control file");
    }
    let roots = [Root::rw(tmp.path())];
    let out = GrepHandler
        .invoke(
            ToolInvocation::for_test_with_roots("measure-grep-control", &roots),
            serde_json::json!({"pattern": "needle", "glob": "*.rs"}),
        )
        .await
        .expect("Grep path and content control");
    assert_eq!(out, "keep.rs:2:needle\n");
}

fn search_measurement_visible_paths(out: &str) -> std::str::Lines<'_> {
    let mut lines = out.lines();
    for index in 0..MEASURE_VISIBLE_FILES {
        assert_eq!(lines.next(), Some(format!("a-{index:04}.rs").as_str()));
    }
    lines
}

#[tokio::test]
#[ignore = "release measurement: run with --ignored --exact --nocapture --test-threads=1"]
#[expect(
    clippy::print_stdout,
    reason = "the measurement line is the test output"
)]
async fn search_walk_measurement() {
    use std::sync::atomic::Ordering::Relaxed;

    measurement::ACTIVE.store(true, Relaxed);
    let (hash, out, elapsed_ns) = measure_search_walk().await;
    measurement::ACTIVE.store(false, Relaxed);
    let walks = measurement::WALKS.load(Relaxed);
    let normal = measurement::NORMAL_FILES.load(Relaxed);
    let probe_files = measurement::PROBE_FILES.load(Relaxed);
    let ignored_read_dir_entries = measurement::IGNORED_READ_DIR_ENTRIES.load(Relaxed);
    let mut lines = search_measurement_visible_paths(&out);
    let skipped_paths = match lines.next() {
        Some("(ignored-path count incomplete)") => 0,
        Some("(1+ paths skipped by ignore rules)") => 1,
        footer => panic!("unexpected measurement footer: {footer:?}"),
    };

    assert_eq!(lines.next(), None);
    assert_eq!(walks, 1);
    assert_eq!(normal, MEASURE_VISIBLE_FILES);
    assert_eq!(ignored_read_dir_entries, IGNORED_ENTRY_LIMIT);
    assert_eq!(probe_files, ignored_read_dir_entries);
    search_measurement_grep_control().await;

    println!(
        "\nsearch_walk_measurement: seed={MEASURE_FIXTURE_SEED} fixture_blake3={} \
             elapsed_ns={elapsed_ns} walks={walks} normal_files={normal} \
             comparison_kept_files=0 unfiltered_files_visited=0 \
             unfiltered_files_processed=0 unfiltered_lookahead=0 \
             ignored_probe_files={probe_files} ignored_read_dir_entries={ignored_read_dir_entries} \
             ignored_read_dir_entries_applicable=true matched_files={MEASURE_VISIBLE_FILES} \
             skipped_paths={skipped_paths} skipped_capped=true",
        hash.to_hex()
    );
}
