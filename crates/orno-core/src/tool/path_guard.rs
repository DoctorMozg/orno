//! Filesystem root-jail for the `Read` / `Write` / `Edit` / `Grep` / `Glob`
//! builtin tools and the `Bash` `cwd`.
//!
//! The jail sits inside the handler, distinct from the effect-based
//! policy gate in `LoopAgent::check_policy_and_invoke`. A path-traversal
//! attempt is a runtime safety violation, not a policy mismatch the
//! model can retry around, so it returns `ToolError::Denied`.
//!
//! Resolution is symlink-safe even for targets that do not exist yet:
//! the deepest existing ancestor is canonicalized and must sit inside the
//! canonical root, then the not-yet-existing tail is re-appended. Literal
//! `..` components are rejected up front, so the tail cannot climb out.

use std::path::{Component, Path, PathBuf};

use crate::error::ToolError;
use crate::events::ToolDenialCode;
use crate::pipeline::{Root, RootMode};

use super::fs_util::run_blocking;

fn denied(code: ToolDenialCode, reason: String) -> ToolError {
    ToolError::Denied { code, reason }
}

fn io_err(source: std::io::Error) -> ToolError {
    ToolError::Invocation {
        name: "path_guard".to_string(),
        source: Box::new(source),
    }
}

/// Drop `.` components without touching the filesystem. `..` is NOT
/// handled here; callers reject it first.
fn normalize_path(path: &Path) -> PathBuf {
    path.components()
        .filter(|c| *c != Component::CurDir)
        .collect()
}

fn reject_malformed(requested: &str) -> Result<(), ToolError> {
    if Path::new(requested)
        .components()
        .any(|c| c == Component::ParentDir)
    {
        return Err(denied(
            ToolDenialCode::OutsideRoots,
            format!("path contains `..` components: {requested}"),
        ));
    }
    if requested.is_empty() {
        return Err(denied(
            ToolDenialCode::InvalidPath,
            "path has no file-name component: empty path".to_string(),
        ));
    }
    Ok(())
}

/// Resolve `requested` against `root` and verify the result stays inside
/// it. Returns the canonical absolute path; `ToolError::Denied` on
/// rejection. Relative inputs are joined to the canonical root (never the
/// process cwd). The target and intermediate directories need not exist.
pub(super) fn resolve_in_root(root: &Path, requested: &str) -> Result<PathBuf, ToolError> {
    reject_malformed(requested)?;
    let req_path = Path::new(requested);

    let canon_root = root.canonicalize().map_err(io_err)?;
    let joined = normalize_path(&canon_root.join(req_path));

    // `symlink_metadata` so a dangling symlink counts as existing and
    // fails canonicalization instead of being treated as a free slot.
    let existing = joined
        .ancestors()
        .find(|a| a.symlink_metadata().is_ok())
        .ok_or_else(|| {
            denied(
                ToolDenialCode::InvalidPath,
                format!("no existing ancestor for path: {requested}"),
            )
        })?;
    let canon_existing = existing.canonicalize().map_err(io_err)?;

    if !canon_existing.starts_with(&canon_root) {
        return Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{}` is outside the allowed root `{}`",
                canon_existing.display(),
                canon_root.display(),
            ),
        ));
    }

    let tail = joined
        .strip_prefix(existing)
        .expect("ancestor is a prefix of the path it came from");
    if tail.as_os_str().is_empty() {
        return Ok(canon_existing);
    }
    if joined.file_name().is_none() {
        return Err(denied(
            ToolDenialCode::InvalidPath,
            format!("path has no file-name component: {requested}"),
        ));
    }
    Ok(canon_existing.join(tail))
}

/// What a jailed tool does with a path. Reads may land in any root; writes
/// need an `rw` one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
}

/// Resolve `requested` against the declared `roots`. A relative path is
/// joined to `roots[0]`; an absolute path may land inside any root. A
/// [`Access::Write`] succeeds when some `rw` root holds the path, even if
/// an `ro` root holds it too. Empty `roots` is a denial, never an
/// unrestricted pass.
pub(super) fn resolve_in_roots(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    let Some(first) = roots.first() else {
        return Err(denied(
            ToolDenialCode::NoRoots,
            "no jail boundary is configured: `roots` is empty".to_string(),
        ));
    };
    reject_malformed(requested)?;
    let candidates = if Path::new(requested).is_absolute() {
        roots
    } else {
        std::slice::from_ref(first)
    };

    let mut first_failure = None;
    let mut read_only_hit = None;
    for root in candidates {
        match resolve_in_root(root.path(), requested) {
            Ok(resolved) if access == Access::Read || root.mode() == RootMode::Rw => {
                return Ok(resolved);
            },
            Ok(resolved) => {
                read_only_hit.get_or_insert((root, resolved));
            },
            Err(e) => {
                first_failure.get_or_insert(e);
            },
        }
    }
    if let Some((root, resolved)) = read_only_hit {
        return Err(denied(
            ToolDenialCode::ReadOnlyRoot,
            format!(
                "path `{}` is inside the read-only root `{}`; writes need an `rw` root",
                resolved.display(),
                root.path().display(),
            ),
        ));
    }
    let failure = first_failure.expect("a candidate root either resolved or failed");
    if candidates.len() == 1 {
        return Err(failure);
    }
    // Every root refused the path. Name them all so the model sees the
    // full allowed set instead of only `roots[0]`.
    match failure {
        ToolError::Denied { .. } => Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{requested}` is outside the allowed roots [{}]",
                roots
                    .iter()
                    .map(|r| r.path().display().to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
        )),
        other => Err(other),
    }
}

/// Reject an existing target that is not a regular file (FIFO, device,
/// directory). Opening a FIFO blocks forever, so this must run before any
/// open. A missing target is fine.
fn ensure_regular_file(path: &Path) -> Result<(), ToolError> {
    match std::fs::metadata(path) {
        Ok(meta) if !meta.is_file() => Err(denied(
            ToolDenialCode::InvalidPath,
            format!("path `{}` is not a regular file", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err(e)),
    }
}

/// Resolve a directory-or-file path inside `roots` off the async runtime.
pub(super) async fn jail_path(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    let (roots, requested) = (roots.to_vec(), requested.to_string());
    run_blocking("path_guard", move || {
        resolve_in_roots(&roots, &requested, access)
    })
    .await
}

/// Like [`jail_path`], additionally rejecting non-regular existing targets.
pub(super) async fn jail_file(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    let (roots, requested) = (roots.to_vec(), requested.to_string());
    run_blocking("path_guard", move || {
        let resolved = resolve_in_roots(&roots, &requested, access)?;
        ensure_regular_file(&resolved)?;
        Ok(resolved)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn accepts_path_inside_root() {
        let tmp = tempfile::TempDir::new().expect("create tempdir");
        let inner = tmp.path().join("file.txt");
        fs::write(&inner, b"x").expect("seed file");

        let resolved = resolve_in_root(tmp.path(), inner.to_str().unwrap()).expect("jail accepts");
        assert!(resolved.starts_with(tmp.path().canonicalize().unwrap()));
    }

    #[test]
    fn accepts_not_yet_existing_path_inside_root() {
        let tmp = tempfile::TempDir::new().expect("create tempdir");
        let target = tmp.path().join("new.txt");

        let resolved = resolve_in_root(tmp.path(), target.to_str().unwrap())
            .expect("jail accepts not-yet-existing target");
        assert!(resolved.starts_with(tmp.path().canonicalize().unwrap()));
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

        let err = resolve_in_root(root.path(), outside.to_str().unwrap())
            .expect_err("must reject outside");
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
        if std::os::unix::fs::symlink(&target, &link).is_err() {
            // Skip on platforms where the test cannot create a symlink
            // (Windows without dev-mode, restricted CI sandboxes).
            return;
        }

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
        let resolved = resolve_in_root(tmp.path(), &rel)
            .expect("relative path with ./ prefix must be accepted");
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
    async fn jail_file_rejects_fifo_and_directory() {
        let root = tempfile::TempDir::new().expect("create root");
        let fifo = root.path().join("pipe");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo available");
        assert!(status.success());
        fs::create_dir(root.path().join("dir")).expect("mkdir");

        for name in ["pipe", "dir"] {
            let err = jail_file(&[Root::rw(root.path())], name, Access::Read)
                .await
                .expect_err("non-regular file must be rejected");
            match err {
                ToolError::Denied { reason, .. } => assert!(reason.contains("regular"), "{reason}"),
                other => panic!("expected Denied, got {other:?}"),
            }
        }
    }

    fn dirs(n: usize) -> Vec<tempfile::TempDir> {
        (0..n)
            .map(|_| tempfile::TempDir::new().expect("create root"))
            .collect()
    }

    fn paths(dirs: &[tempfile::TempDir]) -> Vec<Root> {
        dirs.iter().map(|d| Root::rw(d.path())).collect()
    }

    #[test]
    fn absolute_path_in_a_later_root_is_accepted() {
        let roots = dirs(2);
        let target = roots[1].path().join("f.txt");
        fs::write(&target, b"x").expect("seed");

        let resolved =
            resolve_in_roots(&paths(&roots), target.to_str().unwrap(), Access::Read).expect("ok");

        assert_eq!(resolved, target.canonicalize().unwrap());
    }

    #[test]
    fn relative_path_resolves_against_the_first_root_only() {
        let roots = dirs(2);
        fs::write(roots[1].path().join("only-second.txt"), b"x").expect("seed");

        let resolved =
            resolve_in_roots(&paths(&roots), "only-second.txt", Access::Read).expect("ok");

        assert_eq!(
            resolved,
            roots[0]
                .path()
                .canonicalize()
                .unwrap()
                .join("only-second.txt"),
            "relative paths never fall through to roots[1]"
        );
    }

    #[test]
    fn absolute_path_outside_every_root_is_denied_listing_the_roots() {
        let roots = dirs(2);
        let outside = tempfile::TempDir::new().expect("create outside");

        let err = resolve_in_roots(
            &paths(&roots),
            outside.path().to_str().unwrap(),
            Access::Read,
        )
        .expect_err("must reject");

        match err {
            ToolError::Denied { reason, .. } => {
                for root in &roots {
                    assert!(
                        reason.contains(&root.path().display().to_string()),
                        "{reason}"
                    );
                }
            },
            other => panic!("expected Denied, got {other:?}"),
        }
    }

    #[test]
    fn dotdot_is_denied_even_when_the_prefix_is_a_later_root() {
        let roots = dirs(2);
        let sneaky = format!("{}/../x", roots[1].path().display());

        let err =
            resolve_in_roots(&paths(&roots), &sneaky, Access::Read).expect_err("must reject `..`");

        assert!(matches!(err, ToolError::Denied { ref reason, .. } if reason.contains("..")));
    }

    #[cfg(unix)]
    #[test]
    fn symlink_in_a_later_root_cannot_reach_outside_all_roots() {
        let roots = dirs(2);
        let outside = tempfile::TempDir::new().expect("create outside");
        fs::write(outside.path().join("s.txt"), b"x").expect("seed");
        let link = roots[1].path().join("link");
        std::os::unix::fs::symlink(outside.path(), &link).expect("symlink");

        let err = resolve_in_roots(
            &paths(&roots),
            link.join("s.txt").to_str().unwrap(),
            Access::Read,
        )
        .expect_err("symlink escape must be denied");

        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    #[test]
    fn empty_roots_deny_everything() {
        let err = resolve_in_roots(&[], "a.txt", Access::Read).expect_err("no roots, no access");
        assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
    }

    /// `rw/` and `ro/` side by side, `rw/nested_ro/` an `ro` root inside the
    /// `rw` one, and `outside/` under no root.
    fn mixed_roots() -> (tempfile::TempDir, Vec<Root>) {
        let base = tempfile::TempDir::new().expect("create base");
        for dir in ["rw/nested_ro", "ro", "outside"] {
            fs::create_dir_all(base.path().join(dir)).expect("mkdir");
        }
        fs::write(base.path().join("ro/existing.txt"), b"x").expect("seed");
        fs::write(base.path().join("rw/nested_ro/f.txt"), b"x").expect("seed");
        let roots = vec![
            Root::rw(base.path().join("rw")),
            Root::ro(base.path().join("ro")),
            Root::ro(base.path().join("rw/nested_ro")),
        ];
        (base, roots)
    }

    #[rstest::rstest]
    #[case::write_existing_file_in_ro_root(
        "ro/existing.txt",
        Access::Write,
        Err(ToolDenialCode::ReadOnlyRoot)
    )]
    #[case::write_new_file_in_ro_root(
        "ro/new.txt",
        Access::Write,
        Err(ToolDenialCode::ReadOnlyRoot)
    )]
    #[case::write_new_subdir_file_in_ro_root(
        "ro/sub/new.txt",
        Access::Write,
        Err(ToolDenialCode::ReadOnlyRoot)
    )]
    #[case::read_in_ro_root("ro/existing.txt", Access::Read, Ok(()))]
    #[case::write_rw_root_beside_ro_root("rw/new.txt", Access::Write, Ok(()))]
    #[case::write_ro_root_nested_in_rw_root("rw/nested_ro/f.txt", Access::Write, Ok(()))]
    #[case::write_outside_all_roots(
        "outside/x.txt",
        Access::Write,
        Err(ToolDenialCode::OutsideRoots)
    )]
    #[case::read_outside_all_roots(
        "outside/x.txt",
        Access::Read,
        Err(ToolDenialCode::OutsideRoots)
    )]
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
}
