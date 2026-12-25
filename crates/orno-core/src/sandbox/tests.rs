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
