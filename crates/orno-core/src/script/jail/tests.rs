use super::bounded::MAX_FILE_BYTES;
use super::*;

fn jail() -> (tempfile::TempDir, PipelineDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("p.js"), "").expect("write");
    let (jail, _) = PipelineDir::of_file(&dir.path().join("p.js")).expect("jail");
    (dir, jail)
}

#[test]
fn file_inside_the_directory_is_read() {
    let (dir, jail) = jail();
    std::fs::create_dir(dir.path().join("sub")).expect("mkdir");
    std::fs::write(dir.path().join("sub/a.txt"), "hello").expect("write");
    assert_eq!(jail.read_text("sub/a.txt").expect("read"), "hello");
    assert_eq!(jail.read_text("./sub/../sub/a.txt").expect("read"), "hello");
}

#[test]
fn parent_escape_and_absolute_paths_are_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let outside = dir.path().join("outside.txt");
    std::fs::write(&outside, "s").expect("write");
    let inside = dir.path().join("pipeline");
    std::fs::create_dir(&inside).expect("mkdir");
    std::fs::write(inside.join("p.js"), "").expect("write");
    let (jail, _) = PipelineDir::of_file(&inside.join("p.js")).expect("jail");

    let escape = jail.read_text("../outside.txt").expect_err("escape");
    assert!(
        escape.contains("outside the pipeline directory"),
        "{escape}"
    );
    let absolute = jail
        .read_text(outside.to_str().expect("UTF-8 path"))
        .expect_err("absolute");
    assert!(absolute.contains("relative"), "{absolute}");
}

#[cfg(unix)]
#[test]
fn symlink_out_of_the_directory_is_refused() {
    let (dir, jail) = jail();
    let outside = tempfile::tempdir().expect("outside dir");
    std::fs::write(outside.path().join("secret.txt"), "s").expect("write");
    std::os::unix::fs::symlink(outside.path().join("secret.txt"), dir.path().join("link"))
        .expect("symlink");
    let err = jail.read_text("link").expect_err("symlink escape");
    assert!(err.contains("outside"), "{err}");
}

#[test]
fn directory_and_oversize_file_are_refused() {
    let (dir, jail) = jail();
    std::fs::create_dir(dir.path().join("d")).expect("mkdir");
    let refusal = jail.read_text("d").expect_err("dir");
    // Windows refuses to open a directory at all.
    let reason = if cfg!(windows) {
        "os error 5"
    } else {
        "regular file"
    };
    assert!(refusal.contains(reason), "{refusal}");
    let big = std::fs::File::create(dir.path().join("big")).expect("create");
    big.set_len(MAX_FILE_BYTES + 1).expect("set_len");
    assert!(jail.read_text("big").expect_err("big").contains("limit"));
}

#[cfg(unix)]
#[test]
fn anchor_handles_edge_paths_symlink_loops_and_identity_mismatches() {
    use std::ffi::OsStr;
    use std::path::Path;

    use super::anchor::{
        extract_parent_and_name, inspect_expected_root, open_verified_root, resolve_entry_link,
        verify_parent_identity,
    };

    assert!(extract_parent_and_name(Path::new("/")).is_err());
    let (parent, name) = extract_parent_and_name(Path::new("pipeline.js")).expect("bare");
    assert_eq!(parent, Path::new("."));
    assert_eq!(name, OsStr::new("pipeline.js"));

    let dir = tempfile::tempdir().expect("tempdir");
    let real = dir.path().join("real.js");
    std::fs::write(&real, "export default 1;").expect("write");
    let link = dir.path().join("link.js");
    std::os::unix::fs::symlink("real.js", &link).expect("symlink");
    assert_eq!(resolve_entry_link(&link).expect("resolve"), real);

    let loop_a = dir.path().join("loop_a");
    let loop_b = dir.path().join("loop_b");
    std::os::unix::fs::symlink(&loop_b, &loop_a).expect("loop a");
    std::os::unix::fs::symlink(&loop_a, &loop_b).expect("loop b");
    assert!(resolve_entry_link(&loop_a).is_err());

    assert!(inspect_expected_root(&real).is_err());

    let other_dir = tempfile::tempdir().expect("other dir");
    let (_, other_stat) = inspect_expected_root(other_dir.path()).expect("other root");
    assert!(verify_parent_identity(dir.path(), &other_stat).is_err());

    let (root_path, root_stat) = inspect_expected_root(dir.path()).expect("root");
    assert!(
        open_verified_root(&root_path, OsStr::new("real.js"), &other_stat, &other_stat).is_err()
    );
    assert!(
        open_verified_root(&root_path, OsStr::new("real.js"), &root_stat, &other_stat).is_err()
    );
}
