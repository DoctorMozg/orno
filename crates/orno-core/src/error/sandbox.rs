//! Sandbox preparation and wrapping errors.

use thiserror::Error;

/// Why a sandbox cannot be set up or applied. The first three variants stop
/// a run before it starts; the rest surface when a call is wrapped, except
/// `FeatureDisabled`, which can do either.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SandboxError {
    /// Sandboxing is bubblewrap, which only runs on Linux.
    #[error("a sandbox is configured but sandboxing needs Linux (this platform is `{os}`)")]
    UnsupportedPlatform { os: &'static str },

    /// No usable `bwrap` binary where it was looked for.
    #[error("a sandbox is configured but `bwrap` was not found ({searched}); install bubblewrap")]
    BwrapNotFound { searched: String },

    /// A sandbox path that cannot be resolved to an existing absolute path.
    #[error("sandbox path `{path}` ({field}): {reason}")]
    InvalidPath {
        path: String,
        field: &'static str,
        reason: String,
    },

    /// A `rw` path that resolves outside every root of the agent, so the
    /// shell would write where the file tools may not.
    #[error("sandbox `rw` path `{path}` resolves to `{resolved}`, outside the agent's `roots`")]
    RwOutsideRoots { path: String, resolved: String },

    /// The directory the command would start in is not mounted.
    #[error("working directory `{cwd}` is not inside any sandbox `ro` or `rw` path")]
    WorkdirNotMounted { cwd: String },

    /// The working directory could not be read from the host.
    #[error("cannot resolve working directory `{cwd}`")]
    Workdir {
        cwd: String,
        #[source]
        source: std::io::Error,
    },

    /// A sandboxed call reached an executor that was built without `bwrap`.
    #[error("a sandbox is configured but this executor has no `bwrap`")]
    NotPrepared,

    /// A sandbox is configured in a build compiled without bubblewrap support.
    #[error("a sandbox is configured but this orno-core build lacks the `sandbox` cargo feature")]
    FeatureDisabled,
}
