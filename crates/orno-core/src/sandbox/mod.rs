//! Filesystem and network confinement for commands and the `Bash` tool.
//!
//! A [`SandboxSpec`] declares what a child may touch. A [`SandboxBackend`] enforces
//! that policy, with Linux Bubblewrap as the built-in backend. [`prepare`]
//! refuses configured sandboxes without the `sandbox` feature.

mod binds;
mod bwrap;
mod prepare;
mod roots;

use std::fmt::Debug;
use std::path::{Component, Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::process::Command;

pub(crate) use binds::root_write_modes;
pub use bwrap::Bwrap;
use prepare::require_feature;
pub use prepare::{SandboxSite, prepare};
pub(crate) use prepare::{canonical_or_absolute, require_prepared};
pub(crate) use roots::{command_root_violations, overlaps_ro_root};

use crate::error::SandboxError;

/// Builds a command that enforces a sandbox's filesystem and network policy.
pub trait SandboxBackend: Send + Sync + Debug {
    /// Prepare a child invocation. The caller applies its environment and spawns it.
    /// Return a sandbox error if the requested confinement cannot be provided.
    fn wrap(
        &self,
        sandbox: &SandboxSpec,
        cwd: &Path,
        program: &str,
        args: &[String],
    ) -> Result<Command, SandboxError>;
}

/// What a sandboxed child can reach. The system directories (`/usr`, `/etc`,
/// `/bin`, `/lib*`) are always mounted read-only; everything else on the host
/// is invisible unless listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SandboxSpec {
    /// Paths mounted read-only. A relative path resolves against the working
    /// directory, like `policy.roots`.
    #[serde(default)]
    pub ro: Vec<PathBuf>,
    /// Paths mounted writable. Defaults to none. Resolved like `ro`.
    #[serde(default)]
    pub rw: Vec<PathBuf>,
    /// Whether the child shares the host network. `false` leaves it with a
    /// loopback-only network namespace.
    pub network: bool,
}

impl SandboxSpec {
    /// Shape problems found without touching the file system, for pipeline
    /// validation. `at` names the field in each message.
    pub fn check(&self, at: &str, errors: &mut Vec<String>) {
        for (field, paths) in [("ro", &self.ro), ("rw", &self.rw)] {
            for path in paths {
                if let Some(reason) = shape_problem(path) {
                    errors.push(format!("{at}.{field}: `{}` {reason}", path.display()));
                }
            }
        }
    }

    /// True when every `rw` path is absolute and lexically inside one of
    /// `roots`. A relative path is not judged: it only becomes a location
    /// once resolved against the pipeline directory.
    #[must_use]
    pub fn rw_within(&self, roots: &[PathBuf]) -> bool {
        self.rw
            .iter()
            .all(|path| path.is_absolute() && roots.iter().any(|root| path.starts_with(root)))
    }

    /// Make every path absolute and canonical, resolving relative ones
    /// against `base`.
    ///
    /// Errors: `SandboxError::InvalidPath` for a `..` component, a missing
    /// path or one that cannot be read.
    pub fn resolve(&mut self, base: &Path) -> Result<(), SandboxError> {
        for (field, paths) in [("ro", &mut self.ro), ("rw", &mut self.rw)] {
            for path in paths.iter_mut() {
                *path = resolve_path(path, base, field)?;
            }
        }
        Ok(())
    }
}

const DOTDOT_REASON: &str = "contains `..`, which would escape the declared location";

fn has_dotdot(path: &Path) -> bool {
    path.components().any(|c| c == Component::ParentDir)
}

fn invalid_root(path: &Path, reason: &str) -> SandboxError {
    SandboxError::InvalidPath {
        path: path.display().to_string(),
        field: "roots",
        reason: reason.to_string(),
    }
}

fn invalid_rw(path: &Path, reason: &str) -> SandboxError {
    SandboxError::InvalidPath {
        path: path.display().to_string(),
        field: "rw",
        reason: reason.to_string(),
    }
}

fn shape_problem(path: &Path) -> Option<&'static str> {
    if path.as_os_str().is_empty() {
        return Some("is empty");
    }
    if path.to_string_lossy().contains('\0') {
        return Some("contains a NUL byte");
    }
    if has_dotdot(path) {
        return Some(DOTDOT_REASON);
    }
    if path.parent().is_none() && path.is_absolute() {
        return Some("is the file system root; list the directories the command needs");
    }
    None
}

fn resolve_path(path: &Path, base: &Path, field: &'static str) -> Result<PathBuf, SandboxError> {
    let invalid = |reason: String| SandboxError::InvalidPath {
        path: path.display().to_string(),
        field,
        reason,
    };
    if let Some(reason) = shape_problem(path) {
        return Err(invalid(reason.to_string()));
    }
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    // Canonicalizing also proves existence, and a mount that is a symlink
    // would otherwise expose its target under a different name.
    joined
        .canonicalize()
        .map_err(|e| invalid(format!("cannot be resolved ({e})")))
}

fn ro_overlap(declared: &Path, resolved: &Path, ro_root: &Path) -> SandboxError {
    invalid_rw(
        declared,
        &format!(
            "resolves to `{}`, which overlaps the `ro` root `{}`",
            resolved.display(),
            ro_root.display()
        ),
    )
}

// Keep the operation in the same synchronous call as the test observer.
macro_rules! probe_fs {
    ($probe:expr, at $path:expr, $operation:expr $(,)?) => {{
        #[cfg(test)]
        let result = $crate::sandbox::probe_test::observe($probe, $path, || $operation);
        #[cfg(not(test))]
        let result = $operation;
        result
    }};
    ($probe:expr, in $sandbox:expr, $operation:expr $(,)?) => {{
        #[cfg(test)]
        let result =
            $crate::sandbox::probe_test::observe_for_sandbox($probe, $sandbox, || $operation);
        #[cfg(not(test))]
        let result = $operation;
        result
    }};
}

pub(crate) use probe_fs;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod probe_test;
