//! Paths inside and outside a single root.

use super::*;

#[test]
fn accepts_path_inside_root() {
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let inner = tmp.path().join("file.txt");
    fs::write(&inner, b"x").expect("seed file");

    let resolved = resolve_in_root(tmp.path(), inner.to_str().unwrap()).expect("jail accepts");
    assert_eq!(
        resolved,
        tmp.path().canonicalize().unwrap().join("file.txt")
    );
}

#[test]
fn accepts_not_yet_existing_path_inside_root() {
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let target = tmp.path().join("new.txt");

    let resolved = resolve_in_root(tmp.path(), target.to_str().unwrap())
        .expect("jail accepts not-yet-existing target");
    assert_eq!(resolved, tmp.path().canonicalize().unwrap().join("new.txt"));
}

#[test]
fn rejects_dotdot_components() {
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let escape = format!("{}/../etc/passwd", tmp.path().display());

    let err = resolve_in_root(tmp.path(), &escape).expect_err("must reject `..`");
    match err {
        ToolError::Denied { reason, .. } => assert!(reason.contains("..")),
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[test]
fn rejects_path_outside_root() {
    let root = tempfile::TempDir::new().expect("create root");
    let other = tempfile::TempDir::new().expect("create other");
    let outside = other.path().join("file.txt");
    fs::write(&outside, b"x").expect("seed file");

    let err =
        resolve_in_root(root.path(), outside.to_str().unwrap()).expect_err("must reject outside");
    match err {
        ToolError::Denied { reason, .. } => {
            assert!(reason.contains("outside"), "unexpected reason: {reason}");
        },
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[test]
fn rejects_empty_path_with_no_file_name_component() {
    // An empty path string has no `file_name` component, so a `Write`
    // target would have nowhere to land. Must surface as `Denied` with
    // the file-name reason rather than panic on the missing parent.
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let err = resolve_in_root(tmp.path(), "").expect_err("empty path must be rejected");
    match err {
        ToolError::Denied { reason, .. } => {
            assert!(
                reason.contains("file-name"),
                "reason must name the missing file-name component, got {reason:?}",
            );
        },
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[test]
fn rejects_root_path_outside_temp_root() {
    // `/` exists and canonicalizes to itself, so it goes through the
    // existing-path branch and surfaces as an "outside" denial. The
    // assertion is that the function refuses it rather than letting a
    // request escape to the filesystem root.
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let err = resolve_in_root(tmp.path(), "/").expect_err("root path must be rejected");
    assert!(
        matches!(err, ToolError::Denied { .. }),
        "expected Denied, got {err:?}",
    );
}

#[cfg(unix)]
#[test]
fn rejects_symlink_escape() {
    let root = tempfile::TempDir::new().expect("create root");
    let other = tempfile::TempDir::new().expect("create other");
    let target = other.path().join("real.txt");
    fs::write(&target, b"x").expect("seed file");

    let link = root.path().join("link.txt");
    std::os::unix::fs::symlink(&target, &link).expect("create symlink");

    let err = resolve_in_root(root.path(), link.to_str().unwrap())
        .expect_err("symlink escape must be rejected");
    match err {
        ToolError::Denied { reason, .. } => {
            assert!(reason.contains("outside"), "unexpected reason: {reason}");
        },
        other => panic!("expected Denied, got {other:?}"),
    }
}

#[test]
fn accepts_nonexisting_multi_level_path_inside_root() {
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    // subdir/nested/ does not exist — the old code would fail here
    let target = tmp.path().join("subdir").join("nested").join("file.txt");
    let resolved = resolve_in_root(tmp.path(), target.to_str().unwrap())
        .expect("multi-level non-existing path inside root must be accepted");
    assert!(resolved.starts_with(tmp.path().canonicalize().unwrap()));
}

#[test]
fn rejects_absolute_path_outside_root_when_nonexistent() {
    let root = tempfile::TempDir::new().expect("create root");
    let other = tempfile::TempDir::new().expect("create other");
    // Target is in `other` dir and does not exist — must be rejected
    let outside = other.path().join("secret").join("file.txt");
    let err = resolve_in_root(root.path(), outside.to_str().unwrap())
        .expect_err("absolute non-existing path outside root must be rejected");
    assert!(
        matches!(err, ToolError::Denied { .. }),
        "expected Denied, got {err:?}"
    );
}

#[test]
fn accepts_relative_path_resolving_to_curdot_inside_root() {
    // ./subdir/file.txt — the `.` component must be normalized away
    // when the relative path is joined against the canonical root.
    let tmp = tempfile::TempDir::new().expect("create tempdir");
    let inner = tmp.path().join("subdir").join("file.txt");
    // Seed the file so the assertion has something to round-trip
    // against, but the jail goes through the non-existing branch
    // because the relative path is resolved against the test's cwd.
    fs::create_dir_all(inner.parent().unwrap()).expect("create subdir");
    fs::write(&inner, b"x").expect("seed file");
    let rel = "./subdir/file.txt".to_string();
    let resolved =
        resolve_in_root(tmp.path(), &rel).expect("relative path with ./ prefix must be accepted");
    assert!(resolved.starts_with(tmp.path().canonicalize().unwrap()));
}

#[cfg(unix)]
#[test]
fn rejects_new_file_under_symlinked_dir_pointing_outside() {
    let root = tempfile::TempDir::new().expect("create root");
    let other = tempfile::TempDir::new().expect("create other");
    std::os::unix::fs::symlink(other.path(), root.path().join("link")).expect("symlink");

    let err = resolve_in_root(root.path(), "link/sub/new.txt")
        .expect_err("write below an escaping symlink must be denied");
    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[cfg(unix)]
#[test]
fn accepts_new_file_under_symlinked_dir_pointing_inside() {
    let root = tempfile::TempDir::new().expect("create root");
    fs::create_dir(root.path().join("real")).expect("mkdir");
    std::os::unix::fs::symlink(root.path().join("real"), root.path().join("link"))
        .expect("symlink");

    let resolved = resolve_in_root(root.path(), "link/new.txt").expect("inside symlink ok");
    assert_eq!(
        resolved,
        root.path().canonicalize().unwrap().join("real/new.txt")
    );
}

#[test]
fn relative_existing_path_resolves_against_root_not_cwd() {
    // The test process cwd is the crate dir, which has a Cargo.toml;
    // the root has one too, and the root's must win.
    let root = tempfile::TempDir::new().expect("create root");
    fs::write(root.path().join("Cargo.toml"), b"root copy").expect("seed");

    let resolved = resolve_in_root(root.path(), "Cargo.toml").expect("resolves in root");
    assert_eq!(
        resolved,
        root.path().canonicalize().unwrap().join("Cargo.toml")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn jail_file_denies_fifo_and_directory_writes() {
    let root = tempfile::TempDir::new().expect("create root");
    let fifo = root.path().join("pipe");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo available");
    assert!(status.success());
    fs::create_dir(root.path().join("dir")).expect("mkdir");

    for (name, access) in [("pipe", Access::Read), ("dir", Access::Write)] {
        let err = jail_file(&[Root::rw(root.path())], name, access)
            .await
            .expect_err("non-regular file must be rejected");
        match err {
            ToolError::Denied { reason, .. } => assert!(reason.contains("regular"), "{reason}"),
            other => panic!("expected Denied, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn jail_file_reports_a_directory_read_as_recoverable() {
    let root = tempfile::TempDir::new().expect("create root");
    fs::create_dir(root.path().join("dir")).expect("mkdir");

    for requested in [root.path().to_str().unwrap(), "dir"] {
        let err = jail_file(&[Root::rw(root.path())], requested, Access::Read)
            .await
            .expect_err("a directory must be rejected");
        match err {
            ToolError::Recoverable { kind, message, .. } => {
                assert_eq!(kind, RecoverableKind::InvalidData);
                assert!(message.contains("is a directory"), "{message}");
            },
            other => panic!("expected Recoverable for {requested}, got {other:?}"),
        }
    }
}
