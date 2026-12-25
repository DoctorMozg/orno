//! What a sandboxed command can see, write and reach.

use super::*;

async fn sh(sandbox: &SandboxSpec, script: &str, args: &[&Path]) -> Value {
    let mut cmdline = vec!["sh", "-c", script, "sh"];
    let paths: Vec<String> = args.iter().map(|p| p.display().to_string()).collect();
    cmdline.extend(paths.iter().map(String::as_str));
    run(
        Some(sandbox.clone()),
        Some(bwrap()),
        &cmdline,
        BTreeMap::new(),
        None,
    )
    .await
    .expect("the command runs")
}

#[tokio::test]
async fn write_inside_rw_succeeds_and_lands_on_the_host() {
    let rw = tmp();
    let sandbox = spec(&[&here()], &[rw.path()], false);
    let target = rw.path().join("out.txt");

    let out = sh(&sandbox, "echo kept > \"$1\"", &[&target]).await;

    assert_eq!(out["exit_code"], json!(0), "{out}");
    assert_eq!(std::fs::read_to_string(&target).expect("written"), "kept\n");
}

#[tokio::test]
async fn write_outside_rw_fails() {
    let rw = tmp();
    let unmounted = tmp();
    let sandbox = spec(&[&here()], &[rw.path()], false);

    // One path is not mounted at all; the other sits on a read-only mount.
    let hidden = unmounted.path().join("hidden.txt");
    let read_only = here().join("written-by-sandbox-test.txt");
    let out = sh(&sandbox, "echo x > \"$1\"", &[&hidden]).await;
    let out_ro = sh(&sandbox, "echo x > \"$1\"", &[&read_only]).await;

    assert_ne!(out["exit_code"], json!(0), "{out}");
    assert_ne!(out_ro["exit_code"], json!(0), "{out_ro}");
    assert!(!hidden.exists() && !read_only.exists());
}

#[tokio::test]
async fn host_files_outside_the_mounts_are_invisible() {
    let rw = tmp();
    let secret = tmp();
    std::fs::write(secret.path().join("token"), "hunter2").expect("write");
    let sandbox = spec(&[&here()], &[rw.path()], false);

    let out = sh(&sandbox, "cat \"$1\"", &[&secret.path().join("token")]).await;

    assert_ne!(out["exit_code"], json!(0), "{out}");
    assert!(
        !out["stdout"]
            .as_str()
            .unwrap_or_default()
            .contains("hunter2")
    );
}

/// `bash` opens the connection itself, so no client tool is needed.
const CONNECT: &str = "exec 3<>/dev/tcp/127.0.0.1/$1";

#[tokio::test]
async fn network_is_unreachable_unless_enabled() {
    let rw = tmp();
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    let port = listener.local_addr().expect("addr").port().to_string();
    let connect = |network: bool| {
        let sandbox = spec(&[&here()], &[rw.path()], network);
        let port = port.clone();
        async move {
            run(
                Some(sandbox),
                Some(bwrap()),
                &["bash", "-c", CONNECT, "bash", &port],
                BTreeMap::new(),
                None,
            )
            .await
            .expect("the command runs")
        }
    };

    let reachable = connect(true).await;
    let isolated = connect(false).await;

    assert_eq!(reachable["exit_code"], json!(0), "control: {reachable}");
    assert_ne!(isolated["exit_code"], json!(0), "{isolated}");
}

#[tokio::test]
async fn env_reaches_the_child_and_stays_redacted_in_output() {
    let rw = tmp();
    let sandbox = spec(&[&here()], &[rw.path()], false);
    let env = BTreeMap::from([("T".to_string(), "s3cret-value".to_string())]);

    let seen = run(
        Some(sandbox.clone()),
        Some(bwrap()),
        &["sh", "-c", "test \"$T\" = s3cret-value && echo present"],
        env.clone(),
        None,
    )
    .await
    .expect("runs");
    let echoed = run(
        Some(sandbox),
        Some(bwrap()),
        &["sh", "-c", "echo \"$T\""],
        env,
        None,
    )
    .await
    .expect("runs");

    assert_eq!(seen["stdout"].as_str().map(str::trim), Some("present"));
    let stdout = echoed["stdout"].as_str().expect("stdout");
    assert!(!stdout.contains("s3cret-value"), "secret leaked: {stdout}");
}

#[tokio::test]
async fn timeout_kills_what_the_command_left_running() {
    let rw = tmp();
    let sandbox = spec(&[&here()], &[rw.path()], false);
    let late = rw.path().join("late");

    let out = run(
        Some(sandbox),
        Some(bwrap()),
        &[
            "sh",
            "-c",
            "(sleep 2; touch \"$1\") & sleep 30",
            "sh",
            &late.display().to_string(),
        ],
        BTreeMap::new(),
        Some(Duration::from_secs(1)),
    )
    .await
    .expect("runs");
    tokio::time::sleep(Duration::from_millis(2500)).await;

    assert_eq!(out["timed_out"], json!(true), "{out}");
    assert!(!late.exists(), "a background process outlived the timeout");
}
