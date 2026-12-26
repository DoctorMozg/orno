//! Sandbox rules and, on Linux, real bubblewrap runs. The bwrap tests
//! require `bwrap` and fail without it; a skipped sandbox test would pass
//! while nothing is confined.

#[cfg(all(feature = "sandbox", target_os = "linux"))]
mod linux;
mod paths;
mod prepare;
mod root_binds;

use std::path::PathBuf;

use rstest::rstest;
use tempfile::TempDir;

use crate::vocab::{Root, RootMode};

use super::*;

fn spec(ro: &[&Path], rw: &[&Path], network: bool) -> SandboxSpec {
    SandboxSpec {
        ro: ro.iter().map(|p| p.to_path_buf()).collect(),
        rw: rw.iter().map(|p| p.to_path_buf()).collect(),
        network,
    }
}

fn tmp() -> TempDir {
    tempfile::tempdir().expect("tempdir")
}

/// `w` itself for `""`, else `w/<rel>`.
fn at(w: &Path, rel: &str) -> PathBuf {
    if rel.is_empty() {
        w.to_path_buf()
    } else {
        w.join(rel)
    }
}

#[cfg(unix)]
#[test]
fn with_root_binds_rejects_dotdot_and_moved_bound_workspace() {
    let dir = tmp();
    let root = dir.path().canonicalize().expect("canonical");
    let target = root.join("real");
    let link = root.join("ws");
    std::fs::create_dir(&target).expect("mkdir");
    std::os::unix::fs::symlink(&target, &link).expect("symlink");

    // A root containing `..` is refused before resolving.
    let dotdot = Root::rw(root.join("a/../b"));
    assert!(
        spec(&[], &[], false)
            .with_root_binds(&[dotdot], None)
            .is_err()
    );

    // A bound workspace listed in `ro` under its declared path that now points elsewhere is refused.
    let moved_spec = spec(&[link.as_path()], &[], false);
    let moved_root = Root::rw(link.clone());
    let err = moved_spec
        .with_root_binds(&[moved_root], Some(link.as_path()))
        .expect_err("moved bound workspace must fail");
    assert!(err.to_string().contains("now resolves to"), "{err}");

    // A writable root that encloses an explicit mount is derived as read-only rather than widening rw.
    let child = target.join("sub");
    std::fs::create_dir(&child).expect("mkdir sub");
    let derived = spec(&[child.as_path()], &[], false)
        .with_root_binds(&[Root::rw(target.clone())], None)
        .expect("derives ro");
    assert!(derived.ro.contains(&target));
    assert!(!derived.rw.contains(&target));
}
