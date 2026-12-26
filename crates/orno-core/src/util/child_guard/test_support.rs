use std::path::Path;
use std::time::Duration;

/// Wait for a file holding a pid to appear and parse it.
pub(crate) async fn read_pid_file(path: &Path) -> u32 {
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(path)
            && let Ok(pid) = text.trim().parse()
        {
            return pid;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("pid file {} never appeared", path.display());
}

/// True once `pid` is gone or only a zombie awaiting reaping (a
/// container's pid 1 may never reap it).
pub(crate) async fn wait_until_gone(pid: u32) -> bool {
    for _ in 0..60 {
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        let stat = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}
