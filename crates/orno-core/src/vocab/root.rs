//! Shared filesystem root confinement types used by pipeline specs, sandbox, and tools.

use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Whether an agent may write under a root or only read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RootMode {
    /// Read-only.
    Ro,
    /// Read-write.
    Rw,
}

/// One filesystem root of an agent. JSON takes a path (read-write) or
/// `{ path, mode }`; an `rw` root prints as a plain path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(from = "RootRepr", into = "RootRepr")]
pub struct Root {
    path: PathBuf,
    mode: RootMode,
}

impl Root {
    /// A read-write root.
    #[must_use]
    pub fn rw(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            mode: RootMode::Rw,
        }
    }

    /// A read-only root.
    #[must_use]
    pub fn ro(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            mode: RootMode::Ro,
        }
    }

    /// The root directory.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the root is writable.
    #[must_use]
    pub fn mode(&self) -> RootMode {
        self.mode
    }
}

// The wire form: a bare path keeps plans written before root modes existed valid.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
enum RootRepr {
    Path(PathBuf),
    Entry(RootEntry),
}

/// A root with an explicit mode.
#[derive(Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct RootEntry {
    path: PathBuf,
    mode: RootMode,
}

impl From<RootRepr> for Root {
    fn from(repr: RootRepr) -> Self {
        match repr {
            RootRepr::Path(path) => Self::rw(path),
            RootRepr::Entry(RootEntry { path, mode }) => Self { path, mode },
        }
    }
}

impl From<Root> for RootRepr {
    fn from(root: Root) -> Self {
        match root.mode {
            RootMode::Rw => Self::Path(root.path),
            RootMode::Ro => Self::Entry(RootEntry {
                path: root.path,
                mode: root.mode,
            }),
        }
    }
}
