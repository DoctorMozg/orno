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

use tracing::debug;

use crate::error::{RecoverableKind, ToolError};
use crate::events::ToolDenialCode;
use crate::pipeline::{Root, RootMode};
use crate::sandbox::root_write_modes;

use super::fs_util::{path_denial, run_blocking};

pub(super) fn denied(code: ToolDenialCode, reason: String) -> ToolError {
    ToolError::Denied { code, reason }
}

fn io_err(source: std::io::Error) -> ToolError {
    ToolError::Invocation {
        name: "path_guard".to_string(),
        source: Box::new(source),
    }
}

fn path_error(path: &Path, source: std::io::Error) -> ToolError {
    path_denial(path, &source).unwrap_or_else(|| io_err(source))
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

    let canon_root = root.canonicalize().map_err(|e| path_error(root, e))?;
    let joined = normalize_path(&canon_root.join(req_path));

    // A dangling link is an existing entry and must never be treated as a free slot.
    let mut existing = None;
    for ancestor in joined.ancestors() {
        match ancestor.symlink_metadata() {
            Ok(_) => {
                existing = Some(ancestor);
                break;
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
            Err(e) => return Err(path_error(ancestor, e)),
        }
    }
    let existing = existing.ok_or_else(|| {
        denied(
            ToolDenialCode::InvalidPath,
            format!("no existing ancestor for path: {requested}"),
        )
    })?;
    let canon_existing = existing
        .canonicalize()
        .map_err(|e| path_error(existing, e))?;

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

/// What a jailed tool does with a path. Reads may land in any root; a write
/// needs the most specific root holding the path to be `rw`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Access {
    Read,
    Write,
}

fn display_roots(roots: &[Root]) -> String {
    roots
        .iter()
        .map(|r| r.path().display().to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Same hop bound as Linux `MAXSYMLINKS`.
const MAX_LINK_HOPS: usize = 40;

/// Every place a missing `ro` root can appear: its own path and, through each
/// dangling link on the way, the link's target. `None` when one is unknowable.
fn ro_root_locations(path: &Path) -> Option<Vec<PathBuf>> {
    let mut abs = normalize_path(&std::path::absolute(path).ok()?);
    let mut locations = Vec::new();
    for _ in 0..=MAX_LINK_HOPS {
        // Unlike `resolve_in_root`, step past a dangling link to its parent, so
        // the root still covers its own lexical path.
        let (ancestor, canon_ancestor) = abs
            .ancestors()
            .find_map(|a| a.canonicalize().ok().map(|canon| (a, canon)))?;
        let tail = abs
            .strip_prefix(ancestor)
            .expect("ancestor is a prefix of the path it came from");
        // The tail does not exist, so the OS cannot resolve `..` in it, and a
        // lexical reduction would misplace a `..` that follows a symlink.
        if tail.components().any(|c| c == Component::ParentDir) {
            return None;
        }
        locations.push(canon_ancestor.join(tail));
        match follow_dangling_link(ancestor, &canon_ancestor, tail) {
            Ok(Some(next)) => abs = next,
            Ok(None) => return Some(locations),
            Err(e) => {
                tracing::debug!(
                    root.path = %path.display(),
                    error = %e,
                    "cannot read a dangling link on the way to a read-only root",
                );
                return None;
            },
        }
    }
    tracing::debug!(
        root.path = %path.display(),
        max_hops = MAX_LINK_HOPS,
        "read-only root sits behind too many dangling links",
    );
    None
}

/// The path `ancestor/tail` would take if the dangling link at its first missing
/// component were followed; `Ok(None)` when that component is no link.
fn follow_dangling_link(
    ancestor: &Path,
    canon_ancestor: &Path,
    tail: &Path,
) -> std::io::Result<Option<PathBuf>> {
    let mut rest = tail.components();
    let Some(first) = rest.next() else {
        return Ok(None);
    };
    let link = ancestor.join(first);
    let is_link = link
        .symlink_metadata()
        .is_ok_and(|meta| meta.file_type().is_symlink());
    if !is_link {
        return Ok(None);
    }
    let target = std::fs::read_link(&link)?;
    tracing::debug!(
        link.path = %link.display(),
        link.target = %target.display(),
        "read-only root also covers a dangling link's target",
    );
    // A relative target resolves against the directory holding the link.
    Ok(Some(normalize_path(
        &canon_ancestor.join(target).join(rest.as_path()),
    )))
}

/// Where `root` sits for a write check; empty for an `rw` root that cannot be
/// resolved, which is skipped (it must not decide for paths inside an `ro` root).
fn write_root_locations(root: &Root) -> Result<Vec<PathBuf>, ToolError> {
    match root.mode() {
        RootMode::Rw => match root.path().canonicalize() {
            Ok(location) => Ok(vec![location]),
            Err(e) => {
                tracing::debug!(
                    root.path = %root.path().display(),
                    error = %e,
                    "skipping an rw root that cannot be resolved",
                );
                Ok(Vec::new())
            },
        },
        RootMode::Ro => ro_root_locations(root.path()).ok_or_else(|| {
            denied(
                ToolDenialCode::ReadOnlyRoot,
                format!(
                    "the read-only root `{}` cannot be located, so no write can be checked against it",
                    root.path().display(),
                ),
            )
        }),
    }
}

/// A missing or relocated `rw` root is skipped; an unlocatable `ro` root denies every write.
pub(super) fn check_writable(roots: &[Root], resolved: &Path) -> Result<PathBuf, ToolError> {
    let locations = roots
        .iter()
        .map(write_root_locations)
        .collect::<Result<Vec<_>, _>>()?;
    let modes = root_write_modes(roots, &locations);
    let mut deciding: Option<(&Root, RootMode, &Path)> = None;
    for ((root, root_locations), mode) in roots.iter().zip(&locations).zip(modes) {
        let Some(mode) = mode else {
            continue;
        };
        let deepest = root_locations
            .iter()
            .filter(|location| resolved.starts_with(location))
            .max_by_key(|location| location.components().count());
        let Some(location) = deepest else {
            continue;
        };
        let wins = deciding.is_none_or(|(_, best_mode, best)| {
            let depth = location.components().count();
            let best_depth = best.components().count();
            depth > best_depth || (depth == best_depth && best_mode == RootMode::Rw)
        });
        if wins {
            deciding = Some((root, mode, location));
        }
    }
    match deciding {
        Some((_, RootMode::Rw, location)) => Ok(location.to_path_buf()),
        Some((root, _, _)) => {
            tracing::debug!(
                file.path = %resolved.display(),
                root.path = %root.path().display(),
                root.mode = ?root.mode(),
                "write denied by the deepest read-only root"
            );
            let reason = if root.mode() == RootMode::Rw {
                format!(
                    "path `{}` is inside a read-only root, which the `rw` root `{}` now resolves into without being declared under it",
                    resolved.display(),
                    root.path().display(),
                )
            } else {
                format!(
                    "path `{}` is inside the read-only root `{}`; writes need an `rw` root",
                    resolved.display(),
                    root.path().display(),
                )
            };
            Err(denied(ToolDenialCode::ReadOnlyRoot, reason))
        },
        None => Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{}` is outside the allowed roots [{}]",
                resolved.display(),
                display_roots(roots),
            ),
        )),
    }
}

/// A `..` in a root would make its lexical depth and nesting lie about where it lands,
/// so a code-built `rw` root could out-rank an `ro` one; refuse it before any resolution.
fn reject_dotdot_roots(roots: &[Root]) -> Result<(), ToolError> {
    match roots
        .iter()
        .find(|root| root.path().components().any(|c| c == Component::ParentDir))
    {
        Some(root) => Err(denied(
            ToolDenialCode::InvalidPath,
            format!(
                "root `{}` contains `..`; roots must name their directory directly",
                root.path().display(),
            ),
        )),
        None => Ok(()),
    }
}

/// Resolve `requested` against the declared `roots`. A relative path is
/// joined to `roots[0]`; an absolute path may land inside any root. A
/// [`Access::Write`] needs the deepest root holding the resolved path to be
/// `rw`, with `ro` winning a tie; a relative path takes its mode from that
/// deepest root too, not from `roots[0]`. Empty `roots` is a denial, never
/// an unrestricted pass.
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
    reject_dotdot_roots(roots)?;
    reject_malformed(requested)?;
    let candidates = if Path::new(requested).is_absolute() {
        roots
    } else {
        std::slice::from_ref(first)
    };

    let mut first_failure = None;
    for root in candidates {
        match resolve_in_root(root.path(), requested) {
            Ok(resolved) => {
                if access == Access::Write {
                    check_writable(roots, &resolved)?;
                }
                return Ok(resolved);
            },
            Err(e) => {
                first_failure.get_or_insert(e);
            },
        }
    }
    let failure = first_failure.expect("a candidate root either resolved or failed");
    if candidates.len() == 1 {
        return Err(failure);
    }
    // Every root refused the path. Name them all so the model sees the
    // full allowed set instead of only `roots[0]`.
    match failure {
        ToolError::Denied {
            code: ToolDenialCode::OutsideRoots,
            ..
        } => Err(denied(
            ToolDenialCode::OutsideRoots,
            format!(
                "path `{requested}` is outside the allowed roots [{}]",
                display_roots(roots),
            ),
        )),
        other => Err(other),
    }
}

/// Reject a non-regular target before any open, since opening a FIFO blocks forever.
/// A directory given to `Read` is the model's mistake, so it stays recoverable.
pub(super) fn ensure_regular_file(
    path: &Path,
    access: Access,
    protected: bool,
) -> Result<(), ToolError> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() && access == Access::Read => {
            let trace_path = (!protected).then(|| path.display());
            debug!(
                file.path = trace_path.map(tracing::field::display),
                "read target is a directory"
            );
            Err(ToolError::Recoverable {
                name: "Read".to_string(),
                kind: RecoverableKind::InvalidData,
                message: format!("`{}` is a directory, not a file", path.display()),
            })
        },
        Ok(meta) if meta.is_symlink() => Err(denied(
            ToolDenialCode::Symlink,
            format!("refusing to follow a symlink at `{}`", path.display()),
        )),
        Ok(meta) if !meta.is_file() => Err(denied(
            ToolDenialCode::InvalidPath,
            format!("path `{}` is not a regular file", path.display()),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(path_error(path, e)),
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
#[cfg(test)]
pub(super) async fn jail_file(
    roots: &[Root],
    requested: &str,
    access: Access,
) -> Result<PathBuf, ToolError> {
    jail_file_with_trace(roots, requested, access, false).await
}

pub(super) async fn jail_file_with_trace(
    roots: &[Root],
    requested: &str,
    access: Access,
    protected: bool,
) -> Result<PathBuf, ToolError> {
    let (roots, requested) = (roots.to_vec(), requested.to_string());
    run_blocking("path_guard", move || {
        let resolved = resolve_in_roots(&roots, &requested, access)?;
        ensure_regular_file(&resolved, access, protected)?;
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

    fn assert_denied(got: Result<PathBuf, ToolError>, want: ToolDenialCode) -> String {
        match got {
            Err(ToolError::Denied { code, reason }) if code == want => reason,
            other => panic!("expected {want:?}, got {other:?}"),
        }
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
        std::os::unix::fs::symlink(d.path().join("loop_b"), d.path().join("loop_a"))
            .expect("symlink");
        std::os::unix::fs::symlink(d.path().join("loop_a"), d.path().join("loop_b"))
            .expect("symlink");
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
        let inv = super::super::ToolInvocation::for_test_with_roots("call-1", &roots);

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
}
