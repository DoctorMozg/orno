//! A run whose MCP server holds up the shutdown, and its cleanup when a test fails.

use super::*;

pub(super) const MCP: &str = r#"
import atexit, json, os, pathlib, signal, sys, time
root = pathlib.Path(sys.argv[2]).parent
atexit.register((root / "mcp-exited").touch)
pid_marker = root / "mcp-pid.tmp"
pid_marker.write_text(str(os.getpid()))
pid_marker.replace(root / "mcp-pid")
signal.signal(signal.SIGTERM, signal.SIG_IGN)
for line in sys.stdin:
    request = json.loads(line)
    if request["method"] == "initialize":
        result = {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                  "serverInfo":{"name":"fixture","version":"1"}}
    elif request["method"] == "tools/list":
        result = {"tools":[]}
    else:
        continue
    print(json.dumps({"jsonrpc":"2.0","id":request["id"],"result":result}), flush=True)
pathlib.Path(sys.argv[1]).touch()
release = pathlib.Path(sys.argv[2])
deadline = time.monotonic() + 20
while not release.exists() and time.monotonic() < deadline:
    time.sleep(0.005)
"#;

pub(super) fn isolate_git_command(command: &mut std::process::Command, repo: &Path) {
    for (key, _) in std::env::vars_os() {
        if key
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("GIT_")
        {
            command.env_remove(key);
        }
    }
    command
        .env("HOME", repo)
        .env("XDG_CONFIG_HOME", repo)
        .env("GIT_CONFIG_NOSYSTEM", "1");
}

fn git_fixture(repo: &Path) {
    for args in [
        vec!["init", "--quiet"],
        vec!["commit", "--quiet", "--allow-empty", "-m", "fixture"],
    ] {
        let mut command = std::process::Command::new("git");
        isolate_git_command(&mut command, repo);
        let output = command
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.test",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
}

pub(super) fn mcp_drain_fixture(max_total_tokens: Option<u64>) -> Fixture {
    let fixture = Fixture::from_source(
        r#"
import { extra } from "./payload.js";
import { plan } from "./plan.js";
export { plan };
export async function run(ctx) {
    await ctx.worktree.create({name: "candidate"});
    await ctx.cmd.failure();
    const result = await ctx.agent.primary("spend");
    if (extra) await ctx.cmd.failure();
    return result.text;
}
"#,
    );
    git_fixture(fixture.dir.path());
    fs::write(fixture.file("payload.js"), "export const extra = false;").unwrap();
    let mut declaration = mcp_drain_plan(&fixture);
    if let Some(limit) = max_total_tokens {
        declaration["budget"]["max_total_tokens"] = json!(limit);
    }
    write_mcp_drain_plan(&fixture, &declaration);
    fixture
}

pub(super) fn mcp_drain_plan(fixture: &Fixture) -> Value {
    json!({
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "git": {"repo": ".", "max_worktrees": 1},
        "agents": {"primary": agent("fixture", &["mcp.server.*"])},
        "commands": {"failure": {"argv": ["sh", "-c", "exit 2"]}},
        "mcp_servers": {
            "server": {"transport": "stdio", "effect": "read_only",
                       "command": ["python3", "-c", MCP, fixture.file("draining"), fixture.file("release")]},
        },
    })
}

pub(super) fn write_mcp_drain_plan(fixture: &Fixture, declaration: &Value) {
    fs::write(
        fixture.file("plan.js"),
        format!("export function plan() {{ return {declaration}; }}"),
    )
    .unwrap();
    fs::write(
        fixture.file("replies.json"),
        json!([{
            "content": "paid", "finish_reason": "stop",
            "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
        }])
        .to_string(),
    )
    .unwrap();
}

pub(super) async fn catch_fixture_panic<F: Future>(future: F) -> std::thread::Result<F::Output> {
    let mut future = std::pin::pin!(future);
    poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        },
    )
    .await
}

pub(super) fn signal_child(child: &Child, signal: Signal) -> rustix::io::Result<()> {
    let Some(id) = child.id() else {
        return Ok(());
    };
    let pid = i32::try_from(id)
        .ok()
        .and_then(Pid::from_raw)
        .ok_or(Errno::INVAL)?;
    kill_process(pid, signal)
}

pub(super) async fn reap_failed_mcp_run(child: &mut Child, fixture: &Fixture, signal_sent: bool) {
    release_fixture_peer(fixture, "release");
    let reaped = (signal_sent || signal_child(child, Signal::TERM).is_ok())
        && matches!(
            timeout(Duration::from_secs(2), child.wait()).await,
            Ok(Ok(_))
        );
    if !reaped {
        match timeout(STEP, child.kill()).await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => report_cleanup_error(&format!("reaping the CLI: {error}")),
            Err(error) => report_cleanup_error(&format!("reaping the CLI: {error}")),
        }
    }
    if let Err(error) = wait_for_fixture_peer(fixture, "mcp").await {
        report_cleanup_error(&error);
    }
}

pub(super) fn release_fixture_peer(fixture: &Fixture, gate: &str) {
    if let Err(error) = fs::write(fixture.file(gate), "") {
        report_cleanup_error(&format!("opening the {gate} fixture gate: {error}"));
    }
}

pub(super) async fn assert_fixture_peer_exited(fixture: &Fixture, peer: &str) {
    assert!(
        wait_for_fixture_peer(fixture, peer).await.unwrap(),
        "{peer} fixture peer recorded its PID"
    );
}

pub(super) async fn wait_for_fixture_peer(fixture: &Fixture, peer: &str) -> Result<bool, String> {
    let pid = match fs::read_to_string(fixture.file(&format!("{peer}-pid"))) {
        Ok(pid) => pid,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("reading the {peer} fixture PID: {error}")),
    };
    let pid = pid
        .parse::<i32>()
        .ok()
        .filter(|&pid| pid > 0)
        .and_then(Pid::from_raw)
        .ok_or_else(|| format!("invalid {peer} fixture PID: {pid:?}"))?;
    let exited = fixture.file(&format!("{peer}-exited"));
    timeout(STEP, async {
        while !Path::new(&exited).exists() && test_kill_process(pid) != Err(Errno::SRCH) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .map(|()| true)
    .map_err(|error| format!("waiting for {peer} fixture PID {pid:?} to exit: {error}"))
}

pub(super) fn report_cleanup_error(detail: &str) {
    use std::io::Write as _;

    let _report = writeln!(io::stderr().lock(), "CLI fixture cleanup: {detail}");
}
