//! Process-group helpers for supervised children.
//!
//! Killing only a leader leaves its grandchildren running (reparented to
//! init), so every supervised child runs as a group leader and is torn
//! down by signaling the whole group. The leader must stay unreaped until
//! then: reaping frees its pid, and a group kill after that could hit
//! whoever reuses the number.

use std::time::Duration;

use rustix::process::Pid;
use tracing::{debug, warn};

/// Upper bound on one wait for `SIGCHLD`, in case a delivery is missed.
const EXIT_POLL_FALLBACK: Duration = Duration::from_millis(100);

/// SIGKILL every process in group `pgid`. ESRCH (group already empty) is
/// not an error.
pub(crate) fn kill_process_group(pgid: Pid) {
    if let Err(err) = rustix::process::kill_process_group(pgid, rustix::process::Signal::KILL)
        && err != rustix::io::Errno::SRCH
    {
        warn!(process.pgid = pgid.as_raw_nonzero().get(), error = %err, "killing process group failed");
    } else {
        debug!(
            process.pgid = pgid.as_raw_nonzero().get(),
            "sent SIGKILL to process group"
        );
    }
}

/// Whether child `pid` has exited, leaving it unreaped (`waitid` with
/// `WNOWAIT`). `None` when that cannot be told without reaping.
#[cfg(not(target_os = "openbsd"))]
pub(crate) fn exited_unreaped(pid: Pid) -> Option<bool> {
    use rustix::process::{WaitId, WaitIdOptions, waitid};
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    match waitid(WaitId::Pid(pid), options) {
        Ok(status) => Some(status.is_some()),
        Err(err) => {
            debug!(process.pid = pid.as_raw_nonzero().get(), error = %err, "waitid failed");
            None
        },
    }
}

/// OpenBSD has no `waitid`.
#[cfg(target_os = "openbsd")]
pub(crate) fn exited_unreaped(_pid: Pid) -> Option<bool> {
    None
}

/// Wait until child `pid` exits, leaving it unreaped. `false` when that
/// cannot be observed without reaping; the caller then reaps first.
pub(crate) async fn wait_exited_unreaped(pid: Pid) -> bool {
    use tokio::signal::unix::{SignalKind, signal};
    // Registered before the first check, so an exit after it still wakes us.
    let mut sigchld = signal(SignalKind::child())
        .inspect_err(|e| debug!(error = %e, "no SIGCHLD stream; polling for exit"))
        .ok();
    loop {
        match exited_unreaped(pid) {
            Some(true) => return true,
            Some(false) => {},
            None => return false,
        }
        match sigchld.as_mut() {
            Some(stream) => drop(tokio::time::timeout(EXIT_POLL_FALLBACK, stream.recv()).await),
            None => tokio::time::sleep(EXIT_POLL_FALLBACK).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn ps_stat(pid: u32) -> String {
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[tokio::test]
    async fn exit_is_observed_without_reaping() {
        let mut child = tokio::process::Command::new("sh")
            .args(["-c", "sleep 0.2"])
            .spawn()
            .expect("spawn sh");
        let raw = child.id().expect("running child has a pid");
        let pid = Pid::from_raw(i32::try_from(raw).expect("pid fits i32")).expect("nonzero pid");
        assert_eq!(exited_unreaped(pid), Some(false), "still running");

        let observed = tokio::time::timeout(Duration::from_secs(5), wait_exited_unreaped(pid))
            .await
            .expect("exit observed in time");

        assert!(observed);
        assert!(ps_stat(raw).starts_with('Z'), "leader reaped too early");
        assert!(child.wait().await.expect("reap").success());
        assert!(ps_stat(raw).is_empty());
    }
}
