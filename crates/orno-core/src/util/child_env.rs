//! Shared environment policy for child processes.

use std::ffi::OsString;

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

/// [`scrub`] for a program run many times: it leaves `PATH` alone.
///
/// On Unix, std forks to start a bare program name once a command clears its environment or
/// sets `PATH`, and that copies the page tables of a large host on every call.
pub(crate) fn scrub_in_place(cmd: &mut Command) {
    // Changing `PATH` also changes where std looks for a program on Windows, which never forks.
    if cfg!(unix) {
        drop_unlisted(cmd, std::env::vars_os());
    } else {
        scrub(cmd, false);
    }
}

/// Like [`inherit`], a value that is not UTF-8 is not passed on.
fn drop_unlisted(cmd: &mut Command, host: impl IntoIterator<Item = (OsString, OsString)>) {
    for (name, value) in host {
        let listed = name
            .to_str()
            .is_some_and(|name| SAFE_ENV_VARS.contains(&name));
        if !listed || value.to_str().is_none() {
            cmd.env_remove(name);
        }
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

#[cfg(all(test, unix))]
mod tests;
