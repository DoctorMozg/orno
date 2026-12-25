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
