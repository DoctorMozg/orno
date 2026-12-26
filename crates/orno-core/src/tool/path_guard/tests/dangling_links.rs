//! Read-only roots that are missing or behind broken links.

use super::*;

#[test]
fn path_guard_missing_extra_root_does_not_block_other_writes() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let roots = vec![Root::rw(d.path()), Root::ro(d.path().join("vendor"))];

    let resolved = resolve_in_roots(
        &roots,
        d.path().join("src.txt").to_str().unwrap(),
        Access::Write,
    )
    .expect("a missing ro root only covers its own path");

    assert_eq!(resolved, d.path().canonicalize().unwrap().join("src.txt"));
}

#[cfg(unix)]
#[test]
fn path_guard_dangling_ro_root_does_not_block_other_writes() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let vendor = d.path().join("vendor");
    std::os::unix::fs::symlink(d.path().join("missing"), &vendor).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];

    let elsewhere = resolve_in_roots(
        &roots,
        d.path().join("src.txt").to_str().unwrap(),
        Access::Write,
    );
    let through_link = resolve_in_roots(
        &roots,
        vendor.join("x.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_eq!(
        elsewhere.expect("a dangling ro root only covers its own path"),
        d.path().canonicalize().unwrap().join("src.txt")
    );
    assert!(through_link.is_err(), "{through_link:?}");
}

#[cfg(unix)]
#[test]
fn path_guard_dangling_ro_root_still_covers_its_own_path() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let vendor = d.path().join("vendor");
    std::os::unix::fs::symlink(d.path().join("missing"), &vendor).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];
    let d_canon = d.path().canonicalize().unwrap();

    let under_link = check_writable(&roots, &d_canon.join("vendor/x.txt"));
    let elsewhere = check_writable(&roots, &d_canon.join("src.txt"));

    assert!(
        matches!(
            under_link,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            })
        ),
        "{under_link:?}"
    );
    elsewhere.expect("writes outside the dangling root are allowed");
}

#[cfg(unix)]
#[test]
fn path_guard_dangling_ro_root_target_is_read_only() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let vendor = d.path().join("vendor");
    std::os::unix::fs::symlink(d.path().join("gen"), &vendor).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];

    let into_target = resolve_in_roots(
        &roots,
        d.path().join("gen/x.txt").to_str().unwrap(),
        Access::Write,
    );
    let elsewhere = resolve_in_roots(
        &roots,
        d.path().join("src.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(into_target, ToolDenialCode::ReadOnlyRoot);
    assert_eq!(
        elsewhere.expect("other writes are unaffected"),
        d.path().canonicalize().unwrap().join("src.txt")
    );
}

#[cfg(unix)]
#[test]
fn path_guard_dangling_ancestor_link_target_of_ro_root_is_read_only() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    std::os::unix::fs::symlink(d.path().join("b"), d.path().join("a")).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(d.path().join("a/vendor"))];

    let got = resolve_in_roots(
        &roots,
        d.path().join("b/vendor/x.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(got, ToolDenialCode::ReadOnlyRoot);
}

#[cfg(unix)]
#[test]
fn path_guard_relative_dangling_link_target_of_ro_root_is_read_only() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    fs::create_dir(d.path().join("third_party")).expect("mkdir");
    let vendor = d.path().join("third_party/vendor");
    std::os::unix::fs::symlink("../gen", &vendor).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];

    let got = resolve_in_roots(
        &roots,
        d.path().join("gen/x.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(got, ToolDenialCode::ReadOnlyRoot);
}

#[cfg(unix)]
#[test]
fn path_guard_ro_root_behind_a_link_loop_blocks_every_write() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    std::os::unix::fs::symlink(d.path().join("loop_b"), d.path().join("loop_a")).expect("symlink");
    std::os::unix::fs::symlink(d.path().join("loop_a"), d.path().join("loop_b")).expect("symlink");
    let roots = vec![Root::rw(d.path()), Root::ro(d.path().join("loop_a"))];

    let reason = assert_denied(
        resolve_in_roots(
            &roots,
            d.path().join("src.txt").to_str().unwrap(),
            Access::Write,
        ),
        ToolDenialCode::ReadOnlyRoot,
    );

    assert!(reason.contains("cannot be located"), "{reason}");
}
