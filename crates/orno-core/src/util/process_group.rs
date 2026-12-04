//! Process-group SIGKILL for [`ChildGuard`](super::child_guard).
//!
//! Killing only a leader leaves its grandchildren running (reparented to
//! init), so every supervised child runs as a group leader and is torn
//! down by signaling the whole group.

use rustix::process::Pid;
use tracing::{debug, warn};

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
