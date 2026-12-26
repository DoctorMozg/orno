//! Integration tests for `RmcpClient` using a minimal in-process fake MCP
//! server written as an inline Python3 script. The script speaks the MCP
//! stdio protocol (newline-delimited JSON-RPC 2.0) and exposes one fake
//! tool called `echo`.
//!
//! Tests requiring a live server (real npm packages, etc.) live in
//! `mcp_real.rs` and are gated behind `#[ignore]`.
#![cfg(feature = "mcp")]
#![allow(clippy::print_stderr)] // skip-tracing in integration tests

mod client;
#[cfg(unix)]
mod grandchild;
mod host_pipes;
mod http_transport;
#[cfg(feature = "script")]
mod managed_http_close;
mod timeouts;
mod traces;

use orno_core::error::McpError;
use orno_core::mcp::{InvalidMcpTimeout, McpClient, RmcpClient};
use orno_core::pipeline::schema::{McpDefaults, McpHttpConfig, McpStdioConfig};
use rstest::rstest;
use std::process::Stdio;
use std::time::{Duration, Instant};

/// A minimal Python3 MCP server. Handles `initialize`, the
/// `notifications/initialized` notification, `tools/list`, and `tools/call`.
const FAKE_MCP_SCRIPT: &str = r#"
import sys, json, os, time, subprocess

EXTRA = os.environ.get("FAKE_EXTRA_TOOLS") == "1"

# A server helper (think `npx` -> `node`) that stays in our process group
# but holds none of the stdio pipes, so it outlives the server's own exit.
PID_FILE = os.environ.get("FAKE_MCP_GRANDCHILD_PID_FILE")
if PID_FILE:
    helper = subprocess.Popen(["sleep", "300"], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with open(PID_FILE + ".tmp", "w") as f:
        f.write(str(helper.pid))
    os.rename(PID_FILE + ".tmp", PID_FILE)

SERVER_PID_FILE = os.environ.get("FAKE_MCP_SERVER_PID_FILE")
if SERVER_PID_FILE:
    with open(SERVER_PID_FILE + ".tmp", "w") as f:
        f.write(str(os.getpid()))
    os.rename(SERVER_PID_FILE + ".tmp", SERVER_PID_FILE)

if os.environ.get("FAKE_MCP_EXIT_BEFORE_HANDSHAKE") == "1":
    sys.exit(1)

if os.environ.get("FAKE_MCP_NEVER_ANSWER") == "1":
    time.sleep(300)

DELAY = float(os.environ.get("FAKE_MCP_RESPONSE_DELAY", "0"))
CALL_LOG = os.environ.get("FAKE_MCP_CALL_LOG")

def send(msg):
    line = json.dumps(msg)
    sys.stdout.write(line + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")

    if method == "tools/call" and CALL_LOG:
        with open(CALL_LOG, "a") as f:
            f.write(msg["params"]["name"] + "\n")
            f.flush()

    if method == "initialize":
        time.sleep(DELAY)
        send({"jsonrpc":"2.0","id":mid,"result":{
            "protocolVersion":"2024-11-05",
            "capabilities":{},
            "serverInfo":{"name":"fake","version":"0.1"}
        }})
    elif method == "notifications/initialized":
        pass  # notification, no response
    elif method == "tools/list":
        tools = [{
            "name":"echo",
            "description":"Echo the message back",
            "inputSchema":{"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        }]
        if EXTRA:
            for name in ("image", "slow"):
                tools.append({"name":name,"description":name,"inputSchema":{"type":"object"}})
        time.sleep(DELAY)
        send({"jsonrpc":"2.0","id":mid,"result":{"tools":tools}})
    elif method == "tools/call" and os.environ.get("FAKE_MCP_EXIT_ON_CALL") == "1":
        sys.exit(0)
    elif method == "tools/call" and msg["params"]["name"] == "image":
        send({"jsonrpc":"2.0","id":mid,"result":{
            "content":[{"type":"image","data":"aGk=","mimeType":"image/png"}],
            "isError":False
        }})
    elif method == "tools/call" and msg["params"]["name"] == "slow":
        time.sleep(3)
        send({"jsonrpc":"2.0","id":mid,"result":{"content":[],"isError":False}})
    elif method == "tools/call":
        args = msg.get("params",{}).get("arguments",{})
        text = args.get("message","(no message)")
        send({"jsonrpc":"2.0","id":mid,"result":{
            "content":[{"type":"text","text":text}],
            "isError":False
        }})
    elif method == "notifications/cancelled" or method == "notifications/progress":
        pass
"#;

/// True when ``bin --version`` succeeds. Under CI a missing tool is a hard
/// failure, so these tests cannot pass there by silently skipping.
fn tool_available(bin: &str) -> bool {
    let found = std::process::Command::new(bin)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    assert!(
        found || std::env::var_os("CI").is_none(),
        "{bin} is required when CI is set"
    );
    found
}

fn fake_server_config() -> McpStdioConfig {
    McpStdioConfig::new(vec![
        "python3".to_string(),
        "-c".to_string(),
        FAKE_MCP_SCRIPT.to_string(),
    ])
}

fn extra_tools_config(call_timeout_secs: Option<u64>) -> McpStdioConfig {
    let mut cfg = fake_server_config();
    cfg.env
        .insert("FAKE_EXTRA_TOOLS".to_string(), "1".to_string().into());
    cfg.call_timeout_secs = call_timeout_secs;
    cfg
}

/// The limit a startup timeout reports, or `None` for any other failure.
fn startup_limit(err: &McpError) -> Option<(u64, &'static str)> {
    std::error::Error::source(err)?
        .downcast_ref::<orno_core::McpStartupTimeout>()
        .map(|timeout| (timeout.limit_secs, timeout.limit))
}
