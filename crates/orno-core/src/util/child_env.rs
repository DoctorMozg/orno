//! Shared environment policy for child processes.

use tokio::process::Command;

const SAFE_ENV_VARS: &[&str] = &["PATH", "HOME", "USER", "TMPDIR", "LANG", "LC_ALL", "TERM"];

/// Drop inherited credentials and Git overrides. A sandbox supplies its own temp directory.
pub(crate) fn scrub(cmd: &mut Command, sandboxed: bool) {
    cmd.env_clear();
    inherit(cmd, SAFE_ENV_VARS.iter().copied());
    if sandboxed {
        cmd.env("TMPDIR", "/tmp");
    }
}

/// Copy explicitly permitted variables from the host.
pub(crate) fn inherit<'a>(cmd: &mut Command, names: impl IntoIterator<Item = &'a str>) {
    for name in names {
        if let Ok(value) = std::env::var(name) {
            cmd.env(name, value);
        }
    }
}
