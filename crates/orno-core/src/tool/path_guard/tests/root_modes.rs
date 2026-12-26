//! Read-only and writable roots.

use super::*;

/// `rw/` and `ro/` side by side, `rw/nested_ro/` an `ro` root inside the
/// `rw` one, `ro/nested_rw/` an `rw` root inside the `ro` one, and `outside/`.
fn mixed_roots() -> (tempfile::TempDir, Vec<Root>) {
    let base = tempfile::TempDir::new().expect("create base");
    for dir in ["rw/nested_ro", "ro/nested_rw", "outside"] {
        fs::create_dir_all(base.path().join(dir)).expect("mkdir");
    }
    fs::write(base.path().join("ro/existing.txt"), b"x").expect("seed");
    fs::write(base.path().join("rw/nested_ro/f.txt"), b"x").expect("seed");
    fs::write(base.path().join("ro/nested_rw/g.txt"), b"x").expect("seed");
    let roots = vec![
        Root::rw(base.path().join("rw")),
        Root::ro(base.path().join("ro")),
        Root::ro(base.path().join("rw/nested_ro")),
        Root::rw(base.path().join("ro/nested_rw")),
    ];
    (base, roots)
}

#[rstest::rstest]
#[case::write_existing_file_in_ro_root(
    "ro/existing.txt",
    Access::Write,
    Err(ToolDenialCode::ReadOnlyRoot)
)]
#[case::write_new_file_in_ro_root("ro/new.txt", Access::Write, Err(ToolDenialCode::ReadOnlyRoot))]
#[case::write_new_subdir_file_in_ro_root(
    "ro/sub/new.txt",
    Access::Write,
    Err(ToolDenialCode::ReadOnlyRoot)
)]
#[case::read_in_ro_root("ro/existing.txt", Access::Read, Ok(()))]
#[case::write_rw_root_beside_ro_root("rw/new.txt", Access::Write, Ok(()))]
#[case::write_ro_root_nested_in_rw_root_is_denied(
    "rw/nested_ro/f.txt",
    Access::Write,
    Err(ToolDenialCode::ReadOnlyRoot)
)]
#[case::write_new_path_in_ro_root_nested_in_rw_root(
    "rw/nested_ro/new/x.txt",
    Access::Write,
    Err(ToolDenialCode::ReadOnlyRoot)
)]
#[case::read_ro_root_nested_in_rw_root("rw/nested_ro/f.txt", Access::Read, Ok(()))]
#[case::write_rw_root_nested_in_ro_root("ro/nested_rw/g.txt", Access::Write, Ok(()))]
#[case::write_new_file_in_rw_root_nested_in_ro_root(
    "ro/nested_rw/new.txt",
    Access::Write,
    Ok(())
)]
#[case::write_ro_sibling_sharing_a_prefix_with_nested_rw_root(
    "ro/nested_rw.txt",
    Access::Write,
    Err(ToolDenialCode::ReadOnlyRoot)
)]
#[case::write_rw_sibling_sharing_a_prefix_with_nested_ro_root(
    "rw/nested_ro2/x.txt",
    Access::Write,
    Ok(())
)]
#[case::write_outside_all_roots("outside/x.txt", Access::Write, Err(ToolDenialCode::OutsideRoots))]
#[case::read_outside_all_roots("outside/x.txt", Access::Read, Err(ToolDenialCode::OutsideRoots))]
fn path_guard_root_modes_gate_writes_not_reads(
    #[case] rel: &str,
    #[case] access: Access,
    #[case] expected: Result<(), ToolDenialCode>,
) {
    let (base, roots) = mixed_roots();
    let requested = base.path().join(rel);

    let got = resolve_in_roots(&roots, requested.to_str().unwrap(), access);

    match (got, expected) {
        (Ok(resolved), Ok(())) => assert_eq!(
            resolved,
            base.path().canonicalize().unwrap().join(rel),
            "{rel}"
        ),
        (Err(ToolError::Denied { code, reason }), Err(want)) => {
            assert_eq!(code, want, "{rel}: {reason}");
        },
        (got, want) => panic!("{rel}: expected {want:?}, got {got:?}"),
    }
}

#[test]
fn path_guard_relative_write_lands_in_the_rw_first_root() {
    let (base, roots) = mixed_roots();

    let resolved = resolve_in_roots(&roots, "made.txt", Access::Write).expect("writable");

    assert_eq!(
        resolved,
        base.path().canonicalize().unwrap().join("rw/made.txt")
    );
}

#[tokio::test]
async fn path_guard_jail_helpers_honor_the_requested_access() {
    let (base, roots) = mixed_roots();
    let ro_file = base.path().join("ro/existing.txt");
    let ro_dir = base.path().join("ro");

    let write = jail_file(&roots, ro_file.to_str().unwrap(), Access::Write).await;
    let read = jail_file(&roots, ro_file.to_str().unwrap(), Access::Read).await;
    let dir = jail_path(&roots, ro_dir.to_str().unwrap(), Access::Read).await;

    assert!(
        matches!(
            write,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            })
        ),
        "{write:?}"
    );
    assert_eq!(read.expect("readable"), ro_file.canonicalize().unwrap());
    assert_eq!(dir.expect("readable"), ro_dir.canonicalize().unwrap());
}

#[test]
fn path_guard_relative_write_into_a_nested_ro_root_is_denied() {
    let (_base, roots) = mixed_roots();
    let nested_ro = roots[2].path().display().to_string();

    let reason = assert_denied(
        resolve_in_roots(&roots, "nested_ro/new.txt", Access::Write),
        ToolDenialCode::ReadOnlyRoot,
    );

    assert!(reason.contains(&nested_ro), "{reason}");
}

#[test]
fn path_guard_relative_read_into_a_nested_ro_root_is_allowed() {
    let (base, roots) = mixed_roots();

    let resolved = resolve_in_roots(&roots, "nested_ro/f.txt", Access::Read).expect("readable");

    assert_eq!(
        resolved,
        base.path()
            .canonicalize()
            .unwrap()
            .join("rw/nested_ro/f.txt")
    );
}

#[cfg(unix)]
#[test]
fn path_guard_symlink_into_a_nested_ro_root_stays_read_only() {
    let (base, roots) = mixed_roots();
    let link = base.path().join("rw/link_to_nested_ro");
    std::os::unix::fs::symlink(base.path().join("rw/nested_ro"), &link).expect("symlink");

    let got = resolve_in_roots(&roots, link.join("f.txt").to_str().unwrap(), Access::Write);

    assert_denied(got, ToolDenialCode::ReadOnlyRoot);
}

// `ro` must win whichever of the two entries comes first.
#[rstest::rstest]
#[case::rw_listed_first([RootMode::Rw, RootMode::Ro])]
#[case::ro_listed_first([RootMode::Ro, RootMode::Rw])]
fn path_guard_directory_listed_both_ro_and_rw_is_read_only(#[case] modes: [RootMode; 2]) {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let roots: Vec<Root> = modes
        .iter()
        .map(|mode| match mode {
            RootMode::Rw => Root::rw(d.path()),
            RootMode::Ro => Root::ro(d.path()),
        })
        .collect();

    let got = resolve_in_roots(
        &roots,
        d.path().join("x.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(got, ToolDenialCode::ReadOnlyRoot);
}

#[test]
fn path_guard_write_cannot_create_a_missing_nested_ro_root() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    let vendor = d.path().join("vendor");
    let roots = vec![Root::rw(d.path()), Root::ro(&vendor)];

    let got = resolve_in_roots(
        &roots,
        vendor.join("x.txt").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(got, ToolDenialCode::ReadOnlyRoot);
    assert!(!vendor.exists());
}

#[test]
fn path_guard_relative_write_into_an_rw_root_nested_in_a_nested_ro_root_is_allowed() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    fs::create_dir_all(d.path().join("vendor/gen")).expect("mkdir");
    let roots = vec![
        Root::rw(d.path()),
        Root::ro(d.path().join("vendor")),
        Root::rw(d.path().join("vendor/gen")),
    ];

    let resolved = resolve_in_roots(&roots, "vendor/gen/x.txt", Access::Write)
        .expect("the deepest root is rw");

    assert_eq!(
        resolved,
        d.path().canonicalize().unwrap().join("vendor/gen/x.txt")
    );
}

// An `ro` root with `..`, whether or not its missing part exists, refuses every access.
#[rstest::rstest]
#[case::missing_part(&[][..])]
#[case::existing(&["x", "vendor"][..])]
fn path_guard_ro_root_with_dotdot_refuses_every_access(#[case] existing: &[&str]) {
    let d = tempfile::TempDir::new().expect("create tempdir");
    for dir in existing {
        fs::create_dir(d.path().join(dir)).expect("mkdir");
    }
    let roots = vec![Root::rw(d.path()), Root::ro(d.path().join("x/../vendor"))];

    for target in [d.path().join("vendor/a.txt"), d.path().join("src.txt")] {
        for access in [Access::Read, Access::Write] {
            let reason = assert_denied(
                resolve_in_roots(&roots, target.to_str().unwrap(), access),
                ToolDenialCode::InvalidPath,
            );
            assert!(reason.contains("contains `..`"), "{reason}");
        }
    }
}

/// `w/{vendor/src,build}` with roots `[rw w, ro w/vendor, rw w/build/../vendor/src]`.
fn dotdot_rw_over_ro() -> (tempfile::TempDir, Vec<Root>) {
    let d = tempfile::TempDir::new().expect("create tempdir");
    for dir in ["vendor/src", "build"] {
        fs::create_dir_all(d.path().join(dir)).expect("mkdir");
    }
    fs::write(d.path().join("vendor/src/lib.rs"), b"orig").expect("seed");
    let roots = vec![
        Root::rw(d.path()),
        Root::ro(d.path().join("vendor")),
        Root::rw(d.path().join("build/../vendor/src")),
    ];
    (d, roots)
}

#[test]
fn path_guard_dotdot_rw_root_cannot_reopen_an_ro_root() {
    let (d, roots) = dotdot_rw_over_ro();

    let got = resolve_in_roots(
        &roots,
        d.path().join("vendor/src/new.rs").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(got, ToolDenialCode::InvalidPath);
}

#[rstest::rstest]
#[case::write(true)]
#[case::edit(false)]
#[tokio::test]
async fn path_guard_dotdot_rw_root_refuses_write_and_edit_into_an_ro_root(#[case] write: bool) {
    use crate::tool::{EditHandler, ToolHandler, WriteHandler};
    let (d, roots) = dotdot_rw_over_ro();
    let target = d.path().join("vendor/src/lib.rs");
    let path = target.display().to_string();
    let inv = crate::tool::ToolInvocation::for_test_with_roots("call-1", &roots);

    let got = if write {
        WriteHandler
            .invoke(inv, serde_json::json!({ "path": path, "content": "evil" }))
            .await
    } else {
        EditHandler
            .invoke(
                inv,
                serde_json::json!({ "path": path, "old_string": "orig", "new_string": "evil" }),
            )
            .await
    };

    assert!(
        matches!(
            got,
            Err(ToolError::Denied {
                code: ToolDenialCode::InvalidPath,
                ..
            })
        ),
        "{got:?}"
    );
    assert_eq!(fs::read(&target).unwrap(), b"orig");
}

#[cfg(unix)]
#[test]
fn path_guard_rw_root_linked_into_an_ro_root_it_is_not_declared_under_is_read_only() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    fs::create_dir_all(d.path().join("vendor/sub")).expect("mkdir");
    let link = d.path().join("link");
    std::os::unix::fs::symlink(d.path().join("vendor/sub"), &link).expect("symlink");
    let roots = vec![
        Root::rw(d.path()),
        Root::ro(d.path().join("vendor")),
        Root::rw(&link),
    ];

    for target in [link.join("x.rs"), d.path().join("vendor/sub/x.rs")] {
        let got = resolve_in_roots(&roots, target.to_str().unwrap(), Access::Write);
        assert_denied(got, ToolDenialCode::ReadOnlyRoot);
    }
}

#[cfg(unix)]
#[test]
fn path_guard_rw_root_declared_inside_an_ro_root_stays_writable_through_a_link() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    fs::create_dir_all(d.path().join("vendor/real_gen")).expect("mkdir");
    let generated = d.path().join("vendor/gen");
    std::os::unix::fs::symlink(d.path().join("vendor/real_gen"), &generated).expect("symlink");
    let roots = vec![
        Root::rw(d.path()),
        Root::ro(d.path().join("vendor")),
        Root::rw(&generated),
    ];

    let resolved = resolve_in_roots(
        &roots,
        generated.join("x.rs").to_str().unwrap(),
        Access::Write,
    )
    .expect("an rw root configured inside the ro root decides");

    assert_eq!(
        resolved,
        d.path()
            .canonicalize()
            .unwrap()
            .join("vendor/real_gen/x.rs")
    );
}

#[cfg(unix)]
#[test]
fn path_guard_relocated_nested_rw_root_is_skipped_for_writes() {
    let d = tempfile::TempDir::new().expect("create tempdir");
    for dir in ["a/b", "outside"] {
        fs::create_dir_all(d.path().join(dir)).expect("mkdir");
    }
    let generated = d.path().join("a/b/gen");
    std::os::unix::fs::symlink(d.path().join("outside"), &generated).expect("symlink");
    let roots = vec![Root::rw(d.path().join("a")), Root::rw(&generated)];

    let write = resolve_in_roots(
        &roots,
        generated.join("x.rs").to_str().unwrap(),
        Access::Write,
    );
    let inside = resolve_in_roots(
        &roots,
        d.path().join("a/b/y.rs").to_str().unwrap(),
        Access::Write,
    );

    assert_denied(write, ToolDenialCode::OutsideRoots);
    assert!(
        inside.is_ok(),
        "the enclosing root stays writable: {inside:?}"
    );
}
