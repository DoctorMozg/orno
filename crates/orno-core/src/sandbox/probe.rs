//! Zero-cost filesystem probe points for blocking-thread and race tests.
//!
//! Under `cfg(not(test))`, every probe function inlines directly to the
//! underlying operation and [`SandboxProbe`] is zero-sized.

use std::path::Path;

use super::SandboxSpec;

/// Distinguishes probes when several filesystem operations visit one path.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Probe {
    RebaseCurrentDir,
    RebaseOldRoot,
    RebaseWorkspace,
    RebaseMount,
    BashRoot,
    BashRwMount,
    BashRootMetadata,
    BashLinkParent,
    BashCwdFallback,
    BashPrivateCwdFallback,
    ShellCwdFallback,
    BwrapCwd,
    #[cfg(feature = "sandbox")]
    BwrapSystemMetadata,
    #[cfg(feature = "sandbox")]
    BwrapSystemReadLink,
    #[cfg(feature = "sandbox")]
    BwrapNetworkDir,
    CommandOverlapMount,
    CommandOverlapRoot,
}

/// Owned probe context for blocking closures that outlive a borrowed [`SandboxSpec`].
/// Zero-sized outside tests.
pub(crate) struct SandboxProbe(#[cfg(test)] Option<SandboxSpec>);

impl SandboxProbe {
    #[inline]
    pub(crate) fn from_spec(spec: Option<&SandboxSpec>) -> Self {
        #[cfg(test)]
        {
            Self(spec.cloned())
        }
        #[cfg(not(test))]
        {
            let _ = spec;
            Self()
        }
    }

    #[inline]
    pub(crate) fn observe<T>(self, probe: Probe, operation: impl FnOnce() -> T) -> T {
        #[cfg(test)]
        {
            super::probe_test::observe_for_sandbox(probe, self.0.as_ref(), operation)
        }
        #[cfg(not(test))]
        {
            let _ = (self, probe);
            operation()
        }
    }
}

/// Run a filesystem operation at `path`, notifying any registered test observer first.
#[inline]
pub(crate) fn observe_at<T>(probe: Probe, path: &Path, operation: impl FnOnce() -> T) -> T {
    #[cfg(test)]
    {
        super::probe_test::observe(probe, path, operation)
    }
    #[cfg(not(test))]
    {
        let _ = (probe, path);
        operation()
    }
}

/// Run a filesystem operation scoped to `sandbox`, notifying any registered test observer first.
#[inline]
pub(crate) fn observe_in<T>(
    probe: Probe,
    sandbox: Option<&SandboxSpec>,
    operation: impl FnOnce() -> T,
) -> T {
    #[cfg(test)]
    {
        super::probe_test::observe_for_sandbox(probe, sandbox, operation)
    }
    #[cfg(not(test))]
    {
        let _ = (probe, sandbox);
        operation()
    }
}
