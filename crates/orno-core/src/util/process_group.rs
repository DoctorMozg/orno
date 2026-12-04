//! Process-group SIGKILL shared by [`ChildGuard`](super::child_guard) and
//! the stdio MCP client.
//!
//! Killing only a leader leaves its grandchildren running (reparented to
//! init), so every supervised child runs as a group leader and is torn
//! down by signaling the whole group.

#[cfg(unix)]
use rustix::process::Pid;
#[cfg(unix)]
use tracing::{debug, warn};

/// SIGKILL every process in group `pgid`. ESRCH (group already empty) is
/// not an error.
#[cfg(unix)]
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

/// SIGKILLs a process group on [`kill_now`](Self::kill_now) or drop,
/// whichever comes first. Synchronous, so it works without a runtime.
#[derive(Debug)]
pub(crate) struct GroupKill {
    #[cfg(unix)]
    pgid: Option<Pid>,
}

impl GroupKill {
    /// Guard the group led by `leader`; `None` (no child, or HTTP) guards nothing.
    #[cfg(unix)]
    pub(crate) fn from_pid(leader: Option<u32>) -> Self {
        let pgid = leader
            .and_then(|raw| i32::try_from(raw).ok())
            .and_then(Pid::from_raw);
        Self { pgid }
    }

    /// Guard the group led by `leader`; a no-op off Unix, which has no process groups.
    #[cfg(not(unix))]
    pub(crate) fn from_pid(_leader: Option<u32>) -> Self {
        Self {}
    }

    /// Kill the group now. Later calls, and the drop, do nothing.
    #[cfg(unix)]
    pub(crate) fn kill_now(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            kill_process_group(pgid);
        }
    }

    /// No process groups off Unix; process-wrap's `KillOnDrop` covers the leader.
    #[cfg(not(unix))]
    #[expect(
        clippy::unused_self,
        reason = "no process groups off Unix; kill_on_drop covers the leader"
    )]
    pub(crate) fn kill_now(&mut self) {}
}

impl Drop for GroupKill {
    fn drop(&mut self) {
        self.kill_now();
    }
}
